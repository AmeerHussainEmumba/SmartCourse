// Package enrollment runs enrollments (sequence doc, flows 11, 12 and 14):
// enroll, withdraw or an instructor's removal, lesson completion, and the
// completion of a course with its certificate; plus the recheck after a
// publish that removed lessons. The public calls start the workflows and wait
// for them; the Step* methods are the steps the orchestrator calls, each one
// transaction whose result is stored (flow_results).
package enrollment

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/rolechange"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Event types and aggregates.
const (
	EventStudentEnrolled   = "enrollment.student_enrolled"
	EventStudentWithdrawn  = "enrollment.student_withdrawn"
	EventCourseCompleted   = "progress.course_completed"
	EventCertificateIssued = "progress.certificate_issued"
	AggregateEnrollment    = "enrollment"
)

// Service runs enrollments.
type Service struct {
	repo    *enrollmentrepo.Repository
	runner  eventflow.Runner // course-api: starts the flows and waits
	entries *auth.Entries    // the deciding steps re-check the user
}

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{repo: enrollmentrepo.New(db)} }

// WithRunner sets the runner the public calls start the flows with.
func (s *Service) WithRunner(r eventflow.Runner) *Service {
	s.runner = r
	return s
}

// WithEntries sets the authorization entries the deciding steps re-read.
func (s *Service) WithEntries(e *auth.Entries) *Service {
	s.entries = e
	return s
}

func unavailable(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := apperrors.As(err); ok {
		return err
	}
	return apperrors.ErrUnavailable.Wrap(err)
}

func (s *Service) run(ctx context.Context, name, id string, in, out any) error {
	if s.runner == nil {
		return apperrors.ErrUnavailable
	}
	raw, err := s.runner.Run(ctx, name, id, in)
	if err != nil {
		return err
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	return unavailable(json.Unmarshal(raw, out))
}

// ---- public ----

// ErrPending is Enroll's answer when the workflow has not answered within the
// wait: the client retries with the same Idempotency-Key to get the answer.
var ErrPending = errors.New("enrollment: still being decided")

// Enroll is POST /enrollments: the enroll workflow (named by the student, the
// course and the Idempotency-Key), waited on for about 5 s.
func (s *Service) Enroll(ctx context.Context, studentID, courseID uuid.UUID, key string) (courseflow.Enrolled, error) {
	if key == "" || len(key) > 200 {
		return courseflow.Enrolled{}, apperrors.ErrValidation.Wrap(errors.New("an Idempotency-Key header is required"))
	}
	in := courseflow.EnrollInput{EnrollmentID: uuid.Must(uuid.NewV7()), StudentID: studentID, CourseID: courseID}
	var out courseflow.Enrolled
	err := s.run(ctx, courseflow.EnrollWorkflowName, courseflow.EnrollWorkflowID(studentID, courseID, key), in, &out)
	if errors.Is(err, eventflow.ErrStillRunning) {
		return courseflow.Enrolled{}, ErrPending
	}
	return out, err
}

// own reads the caller's enrollment; anyone else's is a 404.
func (s *Service) own(ctx context.Context, studentID, id uuid.UUID) (domain.Enrollment, error) {
	e, err := s.repo.Get(ctx, id)
	if errors.Is(err, enrollmentrepo.ErrNotFound) || (err == nil && e.StudentID != studentID) {
		return domain.Enrollment{}, domain.ErrEnrollmentNotFound
	}
	return e, unavailable(err)
}

// Get is GET /enrollments/{id}.
func (s *Service) Get(ctx context.Context, studentID, id uuid.UUID) (domain.Enrollment, error) {
	return s.own(ctx, studentID, id)
}

// List is GET /enrollments: newest first, with titles and progress counts.
func (s *Service) List(ctx context.Context, studentID uuid.UUID, after *enrollmentrepo.Cursor, limit int) ([]enrollmentrepo.Row, error) {
	rows, err := s.repo.ListForStudent(ctx, studentID, after, limit)
	return rows, unavailable(err)
}

// Cursor pages List.
type Cursor = enrollmentrepo.Cursor

// Row is one item of List.
type Row = enrollmentrepo.Row

// ProgressView is GET /enrollments/{id}/progress.
type ProgressView struct {
	Done    []uuid.UUID
	Total   int64
	Percent int
}

// Progress reads the caller's progress; a completed enrollment is 100%.
func (s *Service) Progress(ctx context.Context, studentID, id uuid.UUID) (ProgressView, error) {
	e, err := s.own(ctx, studentID, id)
	if err != nil {
		return ProgressView{}, err
	}
	p, err := s.repo.ProgressOf(ctx, e.ID, e.CourseID)
	if err != nil {
		return ProgressView{}, unavailable(err)
	}
	v := ProgressView{Done: p.Done, Total: p.Total}
	// A completed enrollment stays completed whatever a later publish adds.
	if v.Done == nil {
		v.Done = []uuid.UUID{}
	}
	switch {
	case e.CompletedAt != nil:
		v.Percent = 100
	case p.Total > 0:
		v.Percent = int(int64(len(p.Done)) * 100 / p.Total)
	}
	return v, nil
}

// Withdrawn is the withdraw step's result.
type Withdrawn struct {
	EnrollmentID uuid.UUID `json:"enrollment_id"`
	WithdrawnAt  time.Time `json:"withdrawn_at"`
}

// Withdraw is POST /enrollments/{id}/withdraw.
func (s *Service) Withdraw(ctx context.Context, studentID, id uuid.UUID) (Withdrawn, error) {
	e, err := s.own(ctx, studentID, id)
	if err != nil {
		return Withdrawn{}, err
	}
	if e.Status() != domain.EnrollmentActive {
		return Withdrawn{}, domain.ErrEnrollmentInactive
	}
	var out Withdrawn
	err = s.run(ctx, courseflow.WithdrawWorkflowName, courseflow.WithdrawWorkflowID(e.ID, uuid.Must(uuid.NewV7())),
		courseflow.WithdrawInput{EnrollmentID: e.ID, Reason: courseflow.ReasonSelf}, &out)
	return out, err
}

// Remove is DELETE /courses/{id}/students/{studentId}: the course's instructor
// withdraws a student. Another instructor's course, or a student who is not
// active in it, is a 404.
func (s *Service) Remove(ctx context.Context, instructorID, courseID, studentID uuid.UUID) (Withdrawn, error) {
	c, err := s.repo.Course(ctx, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) || (err == nil && c.InstructorID != instructorID) {
		return Withdrawn{}, domain.ErrCourseNotFound
	}
	if err != nil {
		return Withdrawn{}, unavailable(err)
	}
	e, err := s.repo.ActiveOf(ctx, studentID, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) {
		return Withdrawn{}, domain.ErrEnrollmentNotFound
	}
	if err != nil {
		return Withdrawn{}, unavailable(err)
	}
	var out Withdrawn
	err = s.run(ctx, courseflow.WithdrawWorkflowName, courseflow.WithdrawWorkflowID(e.ID, uuid.Must(uuid.NewV7())),
		courseflow.WithdrawInput{EnrollmentID: e.ID, Reason: courseflow.ReasonRemoved}, &out)
	return out, err
}

// errLast stops CompleteLesson's transaction: the lesson finishes the course,
// so the completion workflow records it instead.
var errLast = errors.New("the last lesson")

// CompleteLesson is POST /enrollments/{id}/lessons/{lessonKey}/complete. An
// ordinary lesson is one transaction (no event). The lesson that finishes the
// course is rolled back here and recorded by the completion workflow, which
// completes the enrollment and issues the certificate together. Each click is
// its own workflow (courseflow.CompleteWorkflowID has a request id), so a
// refused or not-finished completion is never replayed for a later click; a
// double click's second run answers the first one's certificate.
//
// A repeat after the completion has committed (the client retrying a 503, or a
// click that lost the race) is answered like the successful completion, with
// the existing certificate and no event, when the lesson is recorded for the
// completed enrollment; a lesson it never recorded is still refused as
// enrollment_not_active.
func (s *Service) CompleteLesson(ctx context.Context, studentID, id, lessonKey uuid.UUID) (courseflow.Completed, error) {
	e, err := s.own(ctx, studentID, id)
	if err != nil {
		return courseflow.Completed{}, err
	}
	var done *courseflow.Completed
	err = s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseLock(ctx, e.CourseID); err != nil {
			return err
		}
		cur, err := repo.Lock(ctx, e.ID)
		if err != nil {
			return err
		}
		if cur.Status() == domain.EnrollmentCompleted {
			recorded, err := repo.HasProgress(ctx, e.ID, lessonKey)
			if err != nil {
				return err
			}
			if recorded {
				certID, code, found, err := repo.CertificateOf(ctx, e.ID)
				if err != nil {
					return err
				}
				if found {
					done = &courseflow.Completed{Completed: true, CertificateID: &certID, VerificationCode: code}
					return nil
				}
			}
		}
		if cur.Status() != domain.EnrollmentActive {
			return domain.ErrEnrollmentInactive
		}
		live, err := repo.LessonIsLive(ctx, e.CourseID, lessonKey)
		if err != nil {
			return err
		}
		if !live {
			return domain.ErrLessonNotInCourse
		}
		if err := repo.InsertProgress(ctx, e.ID, lessonKey); err != nil {
			return err
		}
		left, err := repo.Remaining(ctx, e.ID, e.CourseID)
		if err != nil {
			return err
		}
		if left == 0 {
			return errLast
		}
		return nil
	})
	if errors.Is(err, errLast) {
		var out courseflow.Completed
		err = s.run(ctx, courseflow.CompleteCourseWorkflowName, courseflow.CompleteWorkflowID(e.ID, lessonKey, uuid.Must(uuid.NewV7())),
			courseflow.CompleteInput{EnrollmentID: e.ID, LessonKey: lessonKey}, &out)
		return out, err
	}
	if err == nil && done != nil {
		return *done, nil
	}
	return courseflow.Completed{}, unavailable(err)
}

// ---- steps ----

// actorMayAct re-reads the authorization entry of the user behind the flow (the
// deciding step's check): a user suspended or signed out everywhere since the
// request is refused. role, when set, must match. It runs before any lock.
func (s *Service) actorMayAct(ctx context.Context, userID uuid.UUID, role string) error {
	if s.entries == nil {
		return errors.New("enrollment: no authorization entries configured")
	}
	u, found, err := s.entries.ReadUser(ctx, userID)
	if err != nil {
		return err
	}
	if !found || u.Status != "active" || (role != "" && u.Role != role) {
		return errNotAuthorized
	}
	return nil
}

var errNotAuthorized = apperrors.New(409, "not_authorized", "You may no longer do this.")

type enrolledResult struct {
	Result courseflow.Enrolled   `json:"result"`
	Event  *eventflow.EventInput `json:"event"`
}

// StepEnroll is the enroll step, the deciding one: it re-reads the student's
// entry, then under the course's shared advisory lock (and the course row lock
// when the course has a seat limit) checks the course is live, not archived
// and open, the student has not completed it, the prerequisites are met and a
// seat is free, and inserts the enrollment (the partial unique index refuses a
// second live one).
func (s *Service) StepEnroll(ctx context.Context, f step.Flow, in courseflow.EnrollInput) (courseflow.Enrolled, *eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (enrolledResult, error) {
		if err := s.actorMayAct(ctx, in.StudentID, "student"); err != nil {
			return enrolledResult{}, err
		}
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseLock(ctx, in.CourseID); err != nil {
			return enrolledResult{}, err
		}
		c, err := repo.Course(ctx, in.CourseID)
		if errors.Is(err, enrollmentrepo.ErrNotFound) {
			return enrolledResult{}, domain.ErrCourseUnavailable
		}
		if err != nil {
			return enrolledResult{}, err
		}
		if c.Limit != nil {
			if err := repo.LockCourseRow(ctx, in.CourseID); err != nil {
				return enrolledResult{}, err
			}
			if c, err = repo.Course(ctx, in.CourseID); err != nil {
				return enrolledResult{}, err
			}
		}
		switch {
		case c.LiveTitle == nil || c.Archived:
			return enrolledResult{}, domain.ErrCourseUnavailable
		case !c.Open:
			return enrolledResult{}, domain.ErrEnrollmentClosed
		}
		done, err := repo.HasCertificate(ctx, in.StudentID, in.CourseID)
		if err != nil {
			return enrolledResult{}, err
		}
		if done {
			return enrolledResult{}, domain.ErrAlreadyEnrolled
		}
		missing, err := repo.MissingPrerequisites(ctx, in.StudentID, in.CourseID)
		if err != nil {
			return enrolledResult{}, err
		}
		if missing > 0 {
			return enrolledResult{}, domain.ErrPrerequisiteNotMet
		}
		if c.Limit != nil {
			n, err := repo.CountActive(ctx, in.CourseID)
			if err != nil {
				return enrolledResult{}, err
			}
			if n >= int64(*c.Limit) {
				return enrolledResult{}, domain.ErrCourseFull
			}
		}
		at, err := repo.Insert(ctx, domain.Enrollment{ID: in.EnrollmentID, StudentID: in.StudentID, CourseID: in.CourseID})
		if errors.Is(err, enrollmentrepo.ErrDuplicate) {
			return enrolledResult{}, domain.ErrAlreadyEnrolled
		}
		if err != nil {
			return enrolledResult{}, err
		}
		ev, err := f.Event(ctx, tx, EventStudentEnrolled, AggregateEnrollment, in.EnrollmentID, map[string]any{
			"enrollment_id": in.EnrollmentID, "student_id": in.StudentID, "course_id": in.CourseID,
			"enrolled_at": at.UTC().Format(time.RFC3339Nano), "course_title": *c.LiveTitle,
		}, &in.StudentID)
		if err != nil {
			return enrolledResult{}, err
		}
		return enrolledResult{Result: courseflow.Enrolled{EnrollmentID: in.EnrollmentID, CourseID: in.CourseID, EnrolledAt: at}, Event: &ev}, nil
	})
	return res.Result, res.Event, err
}

type withdrawnResult struct {
	Result Withdrawn             `json:"result"`
	Event  *eventflow.EventInput `json:"event"`
}

// StepWithdraw is the withdraw step (its own deciding step): it re-reads the
// entry of the user behind the flow (the student, or the instructor for a
// removal), then ends the active enrollment and describes student_withdrawn.
func (s *Service) StepWithdraw(ctx context.Context, f step.Flow, in courseflow.WithdrawInput) (Withdrawn, *eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (withdrawnResult, error) {
		repo := s.repo.WithTx(tx)
		actor, ok := eventflow.ActorFrom(ctx)
		if !ok {
			return withdrawnResult{}, errNotAuthorized
		}
		pre, err := repo.Get(ctx, in.EnrollmentID)
		if errors.Is(err, enrollmentrepo.ErrNotFound) {
			return withdrawnResult{}, domain.ErrEnrollmentNotFound
		}
		if err != nil {
			return withdrawnResult{}, err
		}
		// The student withdraws themself; a removal is by the course's
		// instructor, who must still be an active instructor and own it.
		if in.Reason == courseflow.ReasonRemoved {
			c, err := repo.Course(ctx, pre.CourseID)
			if errors.Is(err, enrollmentrepo.ErrNotFound) {
				return withdrawnResult{}, domain.ErrEnrollmentNotFound
			}
			if err != nil {
				return withdrawnResult{}, err
			}
			if c.InstructorID != actor {
				return withdrawnResult{}, errNotAuthorized
			}
			if err := s.actorMayAct(ctx, actor, "instructor"); err != nil {
				return withdrawnResult{}, err
			}
		} else {
			if pre.StudentID != actor {
				return withdrawnResult{}, errNotAuthorized
			}
			if err := s.actorMayAct(ctx, actor, ""); err != nil {
				return withdrawnResult{}, err
			}
		}
		e, err := repo.Lock(ctx, in.EnrollmentID)
		if errors.Is(err, enrollmentrepo.ErrNotFound) {
			return withdrawnResult{}, domain.ErrEnrollmentNotFound
		}
		if err != nil {
			return withdrawnResult{}, err
		}
		if e.Status() != domain.EnrollmentActive {
			return withdrawnResult{}, domain.ErrEnrollmentInactive
		}
		at, err := repo.Withdraw(ctx, e.ID)
		if err != nil {
			return withdrawnResult{}, err
		}
		c, err := repo.Course(ctx, e.CourseID)
		if err != nil {
			return withdrawnResult{}, err
		}
		title := ""
		if c.LiveTitle != nil {
			title = *c.LiveTitle
		}
		ev, err := f.Event(ctx, tx, EventStudentWithdrawn, AggregateEnrollment, e.ID, map[string]any{
			"enrollment_id": e.ID, "student_id": e.StudentID, "course_id": e.CourseID, "course_title": title,
			"reason": in.Reason, "withdrawn_at": at.UTC().Format(time.RFC3339Nano),
		}, nil)
		if err != nil {
			return withdrawnResult{}, err
		}
		return withdrawnResult{Result: Withdrawn{EnrollmentID: e.ID, WithdrawnAt: at}, Event: &ev}, nil
	})
	return res.Result, res.Event, err
}

type completedResult struct {
	Result courseflow.Completed   `json:"result"`
	Events []eventflow.EventInput `json:"events"`
}

// StepComplete is the completion step: under the course's shared advisory
// lock and the enrollment row lock it records the lesson, counts the live
// lessons again (a publish may have added one: then it answers not finished)
// and otherwise completes the enrollment and issues the certificate, with
// course_completed and certificate_issued in that order.
//
// An enrollment already completed (the first run of a double click, or the
// recheck, got there first) is answered with its certificate and no event, so
// a second run changes nothing. A student whose name is not in user_directory
// yet is refused with ErrNamePending, writing nothing; the workflow retries
// that a bounded number of times (courseflow.CompleteNameAttempts).
func (s *Service) StepComplete(ctx context.Context, f step.Flow, in courseflow.CompleteInput) (courseflow.Completed, []eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (completedResult, error) {
		repo := s.repo.WithTx(tx)
		e, err := repo.Get(ctx, in.EnrollmentID)
		if errors.Is(err, enrollmentrepo.ErrNotFound) {
			return completedResult{}, domain.ErrEnrollmentNotFound
		}
		if err != nil {
			return completedResult{}, err
		}
		if actor, ok := eventflow.ActorFrom(ctx); !ok || actor != e.StudentID {
			return completedResult{}, errNotAuthorized
		} else if err := s.actorMayAct(ctx, actor, ""); err != nil {
			return completedResult{}, err
		}
		if err := repo.TakeCourseLock(ctx, e.CourseID); err != nil {
			return completedResult{}, err
		}
		if e, err = repo.Lock(ctx, in.EnrollmentID); errors.Is(err, enrollmentrepo.ErrNotFound) {
			return completedResult{}, domain.ErrEnrollmentNotFound
		} else if err != nil {
			return completedResult{}, err
		}
		if e.Status() == domain.EnrollmentCompleted {
			id, code, found, err := repo.CertificateOf(ctx, e.ID)
			if err != nil {
				return completedResult{}, err
			}
			if found {
				return completedResult{Result: courseflow.Completed{Completed: true, CertificateID: &id, VerificationCode: code}}, nil
			}
		}
		if e.Status() != domain.EnrollmentActive {
			return completedResult{}, domain.ErrEnrollmentInactive
		}
		live, err := repo.LessonIsLive(ctx, e.CourseID, in.LessonKey)
		if err != nil {
			return completedResult{}, err
		}
		if !live {
			return completedResult{}, domain.ErrLessonNotInCourse
		}
		if err := repo.InsertProgress(ctx, e.ID, in.LessonKey); err != nil {
			return completedResult{}, err
		}
		out, evs, err := s.completeIfDone(ctx, tx, repo, f, e)
		return completedResult{Result: out, Events: evs}, err
	})
	if errors.Is(err, ErrNameNotKnown) {
		return courseflow.Completed{}, nil, ErrNamePending
	}
	return res.Result, res.Events, err
}

// ErrNamePending is the completion step's refusal while the student's name is
// not in user_directory: nothing was written, and the click can be repeated.
var ErrNamePending = apperrors.New(409, courseflow.CodeNamePending,
	"Your certificate cannot be issued yet because your profile is still being set up. Please try again in a minute.")

// ErrNameNotKnown is a completion whose student is not in user_directory yet.
// The recheck counts the student as waiting; StepComplete answers
// ErrNamePending.
var ErrNameNotKnown = errors.New("enrollment: the student's name is not in the user directory yet")

// completeIfDone completes e and issues its certificate when no live lesson
// is left (the course must have lessons). Call it with the course's advisory
// lock and e's row lock held.
func (s *Service) completeIfDone(ctx context.Context, tx *gorm.DB, repo *enrollmentrepo.Repository, f step.Flow, e domain.Enrollment) (courseflow.Completed, []eventflow.EventInput, error) {
	left, err := repo.Remaining(ctx, e.ID, e.CourseID)
	if err != nil || left > 0 {
		return courseflow.Completed{}, nil, err
	}
	c, err := repo.Course(ctx, e.CourseID)
	if err != nil {
		return courseflow.Completed{}, nil, err
	}
	if c.LiveTitle == nil || c.LessonCount == 0 || c.Archived {
		return courseflow.Completed{}, nil, nil
	}
	// The name first, so nothing is written when it is missing.
	name, err := repo.StudentName(ctx, e.StudentID)
	if err != nil {
		return courseflow.Completed{}, nil, err
	}
	if name == "" {
		// The directory has not caught up with identity yet: retry (the
		// certificate is a permanent copy and must carry the name).
		return courseflow.Completed{}, nil, ErrNameNotKnown
	}
	completedAt, err := repo.Complete(ctx, e.ID)
	if err != nil {
		return courseflow.Completed{}, nil, err
	}
	cert := domain.Certificate{
		ID: uuid.Must(uuid.NewV7()), VerificationCode: NewVerificationCode(), EnrollmentID: e.ID,
		StudentID: e.StudentID, CourseID: e.CourseID, StudentName: name, CourseTitle: *c.LiveTitle,
	}
	issuedAt, err := repo.InsertCertificate(ctx, cert)
	if err != nil {
		return courseflow.Completed{}, nil, err
	}
	done, err := f.EventAbout(ctx, tx, EventCourseCompleted, AggregateEnrollment, e.ID, e.ID, map[string]any{
		"enrollment_id": e.ID, "student_id": e.StudentID, "completed_at": completedAt.UTC().Format(time.RFC3339Nano),
		"course_id": e.CourseID, "course_title": *c.LiveTitle,
	}, &e.StudentID)
	if err != nil {
		return courseflow.Completed{}, nil, err
	}
	issued, err := f.EventAbout(ctx, tx, EventCertificateIssued, AggregateEnrollment, e.ID, e.ID, map[string]any{
		"certificate_id": cert.ID, "enrollment_id": e.ID, "student_id": e.StudentID, "course_id": e.CourseID,
		"course_title": *c.LiveTitle, "issued_at": issuedAt.UTC().Format(time.RFC3339Nano),
	}, &e.StudentID)
	if err != nil {
		return courseflow.Completed{}, nil, err
	}
	return courseflow.Completed{Completed: true, CertificateID: &cert.ID, VerificationCode: cert.VerificationCode}, []eventflow.EventInput{done, issued}, nil
}

type recheckResult struct {
	Result courseflow.Rechecked   `json:"result"`
	Events []eventflow.EventInput `json:"events"`
}

// StepRecheck is one batch of the recheck after a publish that removed
// lessons: under the course's shared advisory lock it locks each active
// enrollment of the batch in id order and completes (with a certificate) every
// one that has now done every live lesson. One whose name is not in
// user_directory yet is skipped and counted in Rechecked.Waiting.
func (s *Service) StepRecheck(ctx context.Context, f step.Flow, in courseflow.RecheckInput) (courseflow.Rechecked, []eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (recheckResult, error) {
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseLock(ctx, in.CourseID); err != nil {
			return recheckResult{}, err
		}
		ids, err := repo.ActiveAfter(ctx, in.CourseID, in.After, courseflow.RecheckBatch)
		if err != nil {
			return recheckResult{}, err
		}
		var out recheckResult
		for _, id := range ids {
			e, err := repo.Lock(ctx, id)
			if err != nil {
				return recheckResult{}, err
			}
			if e.Status() != domain.EnrollmentActive {
				continue
			}
			c, evs, err := s.completeIfDone(ctx, tx, repo, f, e)
			if errors.Is(err, ErrNameNotKnown) {
				// Nothing was written: the student stays active and is counted
				// as waiting, so the recheck workflow runs another pass over the
				// course later and completes them, certificate included, once
				// the directory has their name. Skipping keeps one missing name
				// from holding up the batch.
				out.Result.Waiting++
				continue
			}
			if err != nil {
				return recheckResult{}, err
			}
			if c.Completed {
				out.Result.Completed++
				out.Events = append(out.Events, evs...)
			}
		}
		if len(ids) == courseflow.RecheckBatch {
			last := ids[len(ids)-1]
			out.Result.Next = &last
		}
		return out, nil
	})
	return res.Result, res.Events, err
}

// NewVerificationCode is a certificate's public code: 12 characters from an
// alphabet without look-alikes, about 60 bits of randomness.
func NewVerificationCode() string {
	const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand: %v", err))
	}
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

// ---- the lifecycle's batches (sequence doc, flows 15 and 17) ----

var errLifecycleLost = apperrors.New(409, "lifecycle_superseded", "This run no longer owns the course.")

type batchResult struct {
	Result courseflow.Batch       `json:"result"`
	Events []eventflow.EventInput `json:"events"`
}

// ownsCourse checks, under the course's shared advisory lock, that the run
// workflowID still holds the course's lifecycle (a vanished course is a
// rejection, never an endless retry).
func ownsCourse(ctx context.Context, repo *enrollmentrepo.Repository, courseID uuid.UUID, workflowID string) (enrollmentrepo.CourseFacts, error) {
	if err := repo.TakeCourseLock(ctx, courseID); err != nil {
		return enrollmentrepo.CourseFacts{}, err
	}
	c, err := repo.Course(ctx, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) {
		return enrollmentrepo.CourseFacts{}, errLifecycleLost
	}
	if err != nil {
		return enrollmentrepo.CourseFacts{}, err
	}
	if c.LifecycleWorkflowID == nil || *c.LifecycleWorkflowID != workflowID {
		return enrollmentrepo.CourseFacts{}, errLifecycleLost
	}
	return c, nil
}

// StepWithdrawBatch withdraws up to courseflow.LifecycleBatch active
// enrollments of an archived or deleted course (locked in id order; one that
// ended meanwhile is skipped), one student_withdrawn each with the reason and
// the course title. The result is stored per workflow id and in.Batch
// (step.Flow.PerWorkflow), so a restarted run replaying batch n hands off the
// events batch n committed.
func (s *Service) StepWithdrawBatch(ctx context.Context, f step.Flow, in courseflow.BatchInput) (courseflow.Batch, []eventflow.EventInput, error) {
	f = f.PerWorkflow(strconv.Itoa(in.Batch))
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (batchResult, error) {
		repo := s.repo.WithTx(tx)
		c, err := ownsCourse(ctx, repo, in.CourseID, f.WorkflowID)
		if err != nil {
			return batchResult{}, err
		}
		title := ""
		if c.LiveTitle != nil {
			title = *c.LiveTitle
		}
		ids, err := repo.ActiveAfter(ctx, in.CourseID, nil, courseflow.LifecycleBatch)
		if err != nil {
			return batchResult{}, err
		}
		var out batchResult
		for _, id := range ids {
			e, err := repo.Lock(ctx, id)
			if err != nil {
				return batchResult{}, err
			}
			if e.Status() != domain.EnrollmentActive {
				continue
			}
			at, err := repo.Withdraw(ctx, e.ID)
			if err != nil {
				return batchResult{}, err
			}
			ev, err := f.EventAbout(ctx, tx, EventStudentWithdrawn, AggregateEnrollment, e.ID, e.ID, map[string]any{
				"enrollment_id": e.ID, "student_id": e.StudentID, "course_id": e.CourseID, "course_title": title,
				"reason": in.Reason, "withdrawn_at": at.UTC().Format(time.RFC3339Nano),
			}, nil)
			if err != nil {
				return batchResult{}, err
			}
			out.Result.Done++
			out.Events = append(out.Events, ev)
		}
		out.Result.More = len(ids) == courseflow.LifecycleBatch
		return out, nil
	})
	return res.Result, res.Events, err
}

// StepDeleteEnrollments deletes up to courseflow.LifecycleBatch enrollments of
// a course being deleted, with their progress (certificates stay).
func (s *Service) StepDeleteEnrollments(ctx context.Context, f step.Flow, in courseflow.BatchInput) (courseflow.Batch, error) {
	f = f.PerWorkflow(strconv.Itoa(in.Batch))
	return step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (courseflow.Batch, error) {
		repo := s.repo.WithTx(tx)
		if _, err := ownsCourse(ctx, repo, in.CourseID, f.WorkflowID); err != nil {
			return courseflow.Batch{}, err
		}
		n, err := repo.DeleteBatch(ctx, in.CourseID, courseflow.LifecycleBatch)
		if err != nil {
			return courseflow.Batch{}, err
		}
		return courseflow.Batch{Done: int(n), More: n == courseflow.LifecycleBatch}, nil
	})
}

// StepWithdrawStudentBatch is the role change's course step for a user
// suspended or deleted (flow 3): it withdraws up to courseflow.LifecycleBatch
// of their active enrollments, freeing the seats, one student_withdrawn each
// (reason suspended or user_deleted). The courses' advisory locks are taken
// shared in id order, then the enrollment rows in id order. A newer role
// change of the user recorded already (in.Seq older) stops the step.
func (s *Service) StepWithdrawStudentBatch(ctx context.Context, f step.Flow, in courseflow.StudentBatchInput) (courseflow.Batch, []eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (batchResult, error) {
		cur, err := rolechange.Current(ctx, tx, in.StudentID, in.Seq)
		if err != nil {
			return batchResult{}, err
		}
		if !cur {
			return batchResult{Result: courseflow.Batch{Stopped: true}}, nil
		}
		// A user active again (reactivated, and has made a request since) is
		// left alone: a late retry must not withdraw their new enrollments.
		if s.entries != nil {
			u, found, err := s.entries.ReadUser(ctx, in.StudentID)
			if err != nil {
				return batchResult{}, err
			}
			if found && u.Status == "active" {
				return batchResult{Result: courseflow.Batch{Stopped: true}}, nil
			}
		}
		repo := s.repo.WithTx(tx)
		list, err := repo.ActiveOfStudent(ctx, in.StudentID, courseflow.LifecycleBatch)
		if err != nil {
			return batchResult{}, err
		}
		courses := map[uuid.UUID]bool{}
		var ids []uuid.UUID
		for _, e := range list {
			if !courses[e.CourseID] {
				courses[e.CourseID] = true
				ids = append(ids, e.CourseID)
			}
		}
		slices.SortFunc(ids, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
		titles := map[uuid.UUID]string{}
		for _, id := range ids {
			if err := repo.TakeCourseLock(ctx, id); err != nil {
				return batchResult{}, err
			}
			c, err := repo.Course(ctx, id)
			if err != nil && !errors.Is(err, enrollmentrepo.ErrNotFound) {
				return batchResult{}, err
			}
			if c.LiveTitle != nil {
				titles[id] = *c.LiveTitle
			}
		}
		var out batchResult
		for _, e := range list {
			cur, err := repo.Lock(ctx, e.ID)
			if errors.Is(err, enrollmentrepo.ErrNotFound) {
				continue
			}
			if err != nil {
				return batchResult{}, err
			}
			if cur.Status() != domain.EnrollmentActive {
				continue
			}
			at, err := repo.Withdraw(ctx, e.ID)
			if err != nil {
				return batchResult{}, err
			}
			ev, err := f.EventAbout(ctx, tx, EventStudentWithdrawn, AggregateEnrollment, e.ID, e.ID, map[string]any{
				"enrollment_id": e.ID, "student_id": e.StudentID, "course_id": e.CourseID, "course_title": titles[e.CourseID],
				"reason": in.Reason, "withdrawn_at": at.UTC().Format(time.RFC3339Nano),
			}, nil)
			if err != nil {
				return batchResult{}, err
			}
			out.Result.Done++
			out.Events = append(out.Events, ev)
		}
		out.Result.More = len(list) == courseflow.LifecycleBatch
		return out, nil
	})
	return res.Result, res.Events, err
}
