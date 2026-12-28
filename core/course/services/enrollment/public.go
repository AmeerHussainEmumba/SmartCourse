package enrollment

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/services/flowstate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// The public calls (owner decision 2026-12-28). Each one checks what needs no
// lock (the caller, the input, that the thing exists and belongs to the
// caller) and answers a refusal at once; then it starts the workflow and
// returns without waiting. What needs the workflow (seats, prerequisites,
// races, the user's current status) comes back through the status reads.

// Request actions, as the status reads name them.
const (
	ActionEnroll         = "enroll"
	ActionWithdraw       = "withdraw"
	ActionRemove         = "remove"
	ActionCompleteCourse = "complete_course"
)

func (s *Service) start(ctx context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	if s.flows == nil {
		return apperrors.ErrUnavailable
	}
	return s.flows.Start(ctx, name, id, in, opts...)
}

// Accepted is what Enroll started: the enrollment id the workflow will create
// (deterministic from the student, the course and the Idempotency-Key) and the
// course.
type Accepted struct {
	EnrollmentID uuid.UUID
	CourseID     uuid.UUID
}

// Enroll is POST /enrollments. The Idempotency-Key is required. The
// enrollment id is courseflow.EnrollmentID(student, course, key), so a repeat
// with the same key answers the same id and joins the same run (or, once it
// has committed, answers at once from the row). The course must exist and be
// live; everything else is the deciding step's (StepEnroll) and reaches the
// client through Get.
func (s *Service) Enroll(ctx context.Context, studentID, courseID uuid.UUID, key string) (Accepted, error) {
	switch {
	case key == "":
		return Accepted{}, apperrors.ErrValidation.Wrap(errors.New("an Idempotency-Key header is required"))
	case len(key) > 200:
		return Accepted{}, apperrors.ErrValidation.Wrap(errors.New("the Idempotency-Key header must be at most 200 characters"))
	}
	id := courseflow.EnrollmentID(studentID, courseID, key)
	out := Accepted{EnrollmentID: id, CourseID: courseID}
	// A repeat after the enroll committed: the same answer, nothing started.
	if e, err := s.repo.Get(ctx, id); err == nil && e.StudentID == studentID {
		return out, nil
	} else if err != nil && !errors.Is(err, enrollmentrepo.ErrNotFound) {
		return Accepted{}, unavailable(err)
	}
	c, err := s.repo.Course(ctx, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) || (err == nil && (c.LiveTitle == nil || c.Archived)) {
		return Accepted{}, domain.ErrCourseUnavailable
	}
	if err != nil {
		return Accepted{}, unavailable(err)
	}
	in := courseflow.EnrollInput{EnrollmentID: id, StudentID: studentID, CourseID: courseID}
	memo := eventflow.WithMemo(map[string]any{courseflow.EnrollMemoStudent: studentID.String(), courseflow.EnrollMemoCourse: courseID.String()})
	if err := s.start(ctx, courseflow.EnrollWorkflowName, courseflow.EnrollWorkflowID(id), in, memo); err != nil {
		return Accepted{}, err
	}
	return out, nil
}

// View is what the status reads answer about an enrollment: the row (or, with
// no row, the id and course the enroll workflow names), its Status (a row's
// state, or pending, rejected, failed, withdrawing, completing) and the latest
// request that has not changed it (Request; for rejected and failed the
// enroll's refusal).
type View struct {
	Enrollment domain.Enrollment
	Status     string
	Request    *domain.Request
}

// own reads the caller's enrollment; anyone else's is a 404.
func (s *Service) own(ctx context.Context, studentID, id uuid.UUID) (domain.Enrollment, error) {
	e, err := s.repo.Get(ctx, id)
	if errors.Is(err, enrollmentrepo.ErrNotFound) || (err == nil && e.StudentID != studentID) {
		return domain.Enrollment{}, domain.ErrEnrollmentNotFound
	}
	return e, unavailable(err)
}

// Get is GET /enrollments/{id}, the status read of enroll and withdraw.
//
// With a row: its state, or withdrawing while the student's withdrawal runs;
// a withdrawal that was refused is Request. Without a row, the enroll workflow
// named by the id answers (eventflow.Lookup; its memo names the student, so
// anyone else gets 404): pending while it runs, rejected with the refusal's
// code, failed if it ended without deciding. A completed run has a row (read
// again, for a commit between the two reads). No run either: 404. A refusal is
// readable for as long as Temporal keeps the closed run (the namespace's
// retention), the same span an Idempotency-Key replays.
func (s *Service) Get(ctx context.Context, studentID, id uuid.UUID) (View, error) {
	e, err := s.repo.Get(ctx, id)
	switch {
	case err == nil && e.StudentID != studentID:
		return View{}, domain.ErrEnrollmentNotFound
	case err == nil:
		return s.withWithdrawal(ctx, e, courseflow.WithdrawWorkflowID(e.ID), ActionWithdraw)
	case !errors.Is(err, enrollmentrepo.ErrNotFound):
		return View{}, unavailable(err)
	}
	if s.flows == nil {
		return View{}, domain.ErrEnrollmentNotFound
	}
	st, err := s.flows.Lookup(ctx, courseflow.EnrollWorkflowID(id))
	if err != nil {
		return View{}, apperrors.ErrUnavailable.Wrap(err)
	}
	if st.State == eventflow.FlowNotFound || st.Memo[courseflow.EnrollMemoStudent] != studentID.String() {
		return View{}, domain.ErrEnrollmentNotFound
	}
	courseID, _ := uuid.Parse(st.Memo[courseflow.EnrollMemoCourse])
	v := View{Enrollment: domain.Enrollment{ID: id, StudentID: studentID, CourseID: courseID}}
	switch st.State {
	case eventflow.FlowRunning:
		v.Status = domain.EnrollmentPending
	case eventflow.FlowRejected:
		v.Status, v.Request = domain.EnrollmentRejected, flowstate.Request(ActionEnroll, st)
	case eventflow.FlowFailed:
		v.Status, v.Request = domain.EnrollmentFailed, flowstate.Request(ActionEnroll, st)
	default: // completed: the row is there now, unless the course was deleted since
		e, err := s.own(ctx, studentID, id)
		if err != nil {
			return View{}, err
		}
		return s.withWithdrawal(ctx, e, courseflow.WithdrawWorkflowID(e.ID), ActionWithdraw)
	}
	return v, nil
}

// withWithdrawal is the view of the row e, with the withdrawal workflowID
// looked up while e is active: withdrawing while it runs, its refusal as
// Request.
func (s *Service) withWithdrawal(ctx context.Context, e domain.Enrollment, workflowID, action string) (View, error) {
	v := View{Enrollment: e, Status: e.Status()}
	if v.Status != domain.EnrollmentActive {
		return v, nil
	}
	req, completed := flowstate.Of(ctx, s.flows, action, workflowID)
	switch {
	case completed:
		// Committed after the first read: read the row again.
		again, err := s.repo.Get(ctx, e.ID)
		if err != nil {
			return View{}, unavailable(err)
		}
		return View{Enrollment: again, Status: again.Status()}, nil
	case req != nil && req.State == domain.RequestPending:
		v.Status = domain.EnrollmentWithdrawing
	default:
		v.Request = req
	}
	return v, nil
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

// ProgressView is GET /enrollments/{id}/progress, the status read of lesson
// completion. Status is the enrollment's, or completing while the completion
// its last lesson started runs; Request is that completion's refusal.
type ProgressView struct {
	Done            []uuid.UUID
	Total           int64
	Percent         int
	Status          string
	CourseCompleted bool
	Request         *domain.Request
}

// Progress reads the caller's progress; a completed enrollment is 100%. While
// the enrollment is active and exactly one live lesson is left, the completion
// that lesson starts (courseflow.CompleteWorkflowID) is looked up: running is
// completing, a refusal (name_pending, not_authorized, ...) is Request.
func (s *Service) Progress(ctx context.Context, studentID, id uuid.UUID) (ProgressView, error) {
	return s.progress(ctx, studentID, id, true)
}

func (s *Service) progress(ctx context.Context, studentID, id uuid.UUID, lookup bool) (ProgressView, error) {
	e, err := s.own(ctx, studentID, id)
	if err != nil {
		return ProgressView{}, err
	}
	p, err := s.repo.ProgressOf(ctx, e.ID, e.CourseID)
	if err != nil {
		return ProgressView{}, unavailable(err)
	}
	v := ProgressView{Done: p.Done, Total: p.Total, Status: e.Status(), CourseCompleted: e.CompletedAt != nil}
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
	if !lookup || v.Status != domain.EnrollmentActive {
		return v, nil
	}
	left, err := s.repo.RemainingKeys(ctx, e.ID, e.CourseID, 2)
	if err != nil {
		return ProgressView{}, unavailable(err)
	}
	if len(left) != 1 {
		return v, nil
	}
	req, completed := flowstate.Of(ctx, s.flows, ActionCompleteCourse, courseflow.CompleteWorkflowID(e.ID, left[0]))
	switch {
	case completed:
		return s.progress(ctx, studentID, id, false) // committed after the first read
	case req != nil && req.State == domain.RequestPending:
		v.Status = domain.EnrollmentCompleting
	default:
		v.Request = req
	}
	return v, nil
}

// Withdraw is POST /enrollments/{id}/withdraw: the caller's active enrollment
// (404 for anyone else's, 409 enrollment_not_active), then the withdraw
// workflow (one id per enrollment, joined while it runs, run again after a
// refusal). Get shows withdrawing, then withdrawn, or the refusal.
func (s *Service) Withdraw(ctx context.Context, studentID, id uuid.UUID) (uuid.UUID, error) {
	e, err := s.own(ctx, studentID, id)
	if err != nil {
		return uuid.Nil, err
	}
	if e.Status() != domain.EnrollmentActive {
		return uuid.Nil, domain.ErrEnrollmentInactive
	}
	err = s.start(ctx, courseflow.WithdrawWorkflowName, courseflow.WithdrawWorkflowID(e.ID),
		courseflow.WithdrawInput{EnrollmentID: e.ID, Reason: courseflow.ReasonSelf}, eventflow.RetryFailedRuns())
	return e.ID, err
}

// course reads the instructor's course: another instructor's, or none, is a 404.
func (s *Service) course(ctx context.Context, instructorID, courseID uuid.UUID) error {
	c, err := s.repo.Course(ctx, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) || (err == nil && c.InstructorID != instructorID) {
		return domain.ErrCourseNotFound
	}
	return unavailable(err)
}

// Remove is DELETE /courses/{id}/students/{studentId}: the course's instructor
// withdraws a student. Another instructor's course, or a student who is not
// active in it, is a 404. It starts the removal (one id per enrollment) and
// returns the enrollment id; StudentStatus shows withdrawing, then withdrawn,
// or the refusal.
func (s *Service) Remove(ctx context.Context, instructorID, courseID, studentID uuid.UUID) (uuid.UUID, error) {
	if err := s.course(ctx, instructorID, courseID); err != nil {
		return uuid.Nil, err
	}
	e, err := s.repo.ActiveOf(ctx, studentID, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) {
		return uuid.Nil, domain.ErrEnrollmentNotFound
	}
	if err != nil {
		return uuid.Nil, unavailable(err)
	}
	err = s.start(ctx, courseflow.WithdrawWorkflowName, courseflow.RemoveWorkflowID(e.ID),
		courseflow.WithdrawInput{EnrollmentID: e.ID, Reason: courseflow.ReasonRemoved}, eventflow.RetryFailedRuns())
	return e.ID, err
}

// StudentStatus is GET /courses/{id}/students/{studentId}, the status read of
// Remove: the student's newest enrollment in the instructor's course, with
// withdrawing while the removal runs and its refusal as Request. Another
// instructor's course, or a student never enrolled, is a 404.
func (s *Service) StudentStatus(ctx context.Context, instructorID, courseID, studentID uuid.UUID) (View, error) {
	if err := s.course(ctx, instructorID, courseID); err != nil {
		return View{}, err
	}
	e, err := s.repo.LatestOf(ctx, studentID, courseID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) {
		return View{}, domain.ErrEnrollmentNotFound
	}
	if err != nil {
		return View{}, unavailable(err)
	}
	return s.withWithdrawal(ctx, e, courseflow.RemoveWorkflowID(e.ID), ActionRemove)
}

// Lesson completion answers (LessonAccepted.Status).
const (
	// LessonRecorded: the lesson is recorded; the course is not finished.
	LessonRecorded = "recorded"
	// LessonCompleting: it was the last lesson; the completion workflow runs
	// (the progress read shows completing, then completed, or the refusal).
	LessonCompleting = "completing"
	// LessonCompleted: the course was already completed with this lesson (a
	// repeat).
	LessonCompleted = "completed"
)

// LessonAccepted is CompleteLesson's answer.
type LessonAccepted struct {
	EnrollmentID uuid.UUID
	LessonKey    uuid.UUID
	Status       string
}

// errLast stops CompleteLesson's transaction: the lesson finishes the course,
// so the completion workflow records it instead.
var errLast = errors.New("the last lesson")

// CompleteLesson is POST /enrollments/{id}/lessons/{lessonKey}/complete. An
// ordinary lesson is one transaction (no event, no workflow): recorded. The
// lesson that finishes the course is rolled back here and recorded by the
// completion workflow, which completes the enrollment and issues the
// certificate together: completing, read through Progress (course_completed)
// and GET /certificates. The completion's id names the enrollment and the
// lesson, so a double click joins the run, and a click after a refusal runs it
// again.
//
// A repeat after the completion has committed is answered completed when the
// lesson is recorded for the completed enrollment; a lesson it never recorded
// is still refused as enrollment_not_active. A click on a lesson recorded
// earlier that leaves nothing to do while the enrollment is still active (the
// course's lessons changed since) starts the completion under
// courseflow.CompleteAgainWorkflowID, since the lesson's own id may have
// completed without completing the course.
func (s *Service) CompleteLesson(ctx context.Context, studentID, id, lessonKey uuid.UUID) (LessonAccepted, error) {
	e, err := s.own(ctx, studentID, id)
	if err != nil {
		return LessonAccepted{}, err
	}
	out := LessonAccepted{EnrollmentID: e.ID, LessonKey: lessonKey, Status: LessonRecorded}
	var workflowID string // the completion to start, when this lesson finishes the course
	err = s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if err := repo.TakeCourseLock(ctx, e.CourseID); err != nil {
			return err
		}
		cur, err := repo.Lock(ctx, e.ID)
		if err != nil {
			return err
		}
		recorded, err := repo.HasProgress(ctx, e.ID, lessonKey)
		if err != nil {
			return err
		}
		if cur.Status() == domain.EnrollmentCompleted && recorded {
			out.Status = LessonCompleted
			return nil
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
		if left > 0 {
			return nil
		}
		workflowID = courseflow.CompleteWorkflowID(e.ID, lessonKey)
		if recorded {
			// The lesson was recorded before this click and nothing is left,
			// yet the enrollment is active: the lessons changed since (a
			// completion of this lesson answered not finished because a
			// publish added one, and a later publish removed it). That run
			// completed, so its id would join it and run nothing; name the
			// completion by the live version instead.
			version, err := repo.LiveVersionID(ctx, e.CourseID)
			if err != nil {
				return err
			}
			workflowID = courseflow.CompleteAgainWorkflowID(e.ID, lessonKey, version)
		}
		return errLast
	})
	if errors.Is(err, errLast) {
		out.Status = LessonCompleting
		err = s.start(ctx, courseflow.CompleteCourseWorkflowName, workflowID,
			courseflow.CompleteInput{EnrollmentID: e.ID, LessonKey: lessonKey}, eventflow.RetryFailedRuns())
		if err != nil {
			return LessonAccepted{}, err
		}
		return out, nil
	}
	if err != nil {
		return LessonAccepted{}, unavailable(err)
	}
	return out, nil
}
