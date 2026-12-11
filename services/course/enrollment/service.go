// Domain logic and the one transaction this module exists to get right
// (RFC §4.3, §8.1, ADR-0012).
package enrollment

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/courseflow"
)

var (
	errCourseNotFound     = apperrors.New(404, "course_not_found", "Course not found.")
	errCourseNotPublished = apperrors.New(409, "course_not_published", "This course is not currently open for enrollment.")
	errCourseFull         = apperrors.New(409, "course_full", "This course has reached its enrollment limit.")
	errPrerequisiteNotMet = apperrors.New(409, "prerequisite_not_met", "A prerequisite course has not been completed.")
	errAlreadyEnrolled    = apperrors.New(409, "already_enrolled", "You are already enrolled in this course.")
	// errInstructorCannotEnroll rejects the instructor of a course who tries to
	// enroll in it. The route already admits students only (RequireRole); this is
	// the check the route cannot make, because the course is not loaded yet.
	errInstructorCannotEnroll = apperrors.New(403, "instructor_cannot_enroll", "An instructor cannot enroll in their own course.")
	errNotYourEnrollment      = apperrors.New(403, "not_your_enrollment", "This enrollment does not belong to you.")
)

type Service struct {
	repo   *Repository
	runner eventflow.Runner
}

func NewService(repo *Repository) *Service { return &Service{repo: repo} }

// WithRunner sets how Enroll starts its workflow (eventflow.TemporalRunner in the
// binaries). Returns s for chaining.
func (s *Service) WithRunner(r eventflow.Runner) *Service {
	s.runner = r
	return s
}

// Enroll enrolls studentID in courseID by running EnrollWorkflow and waiting for
// its database step: the answer is the enrollment, or the same rejection the
// transaction always returned ("course full", "already enrolled", ...). The
// event is published by the workflow afterwards, so a Kafka outage never slows or
// fails a request. requestKey (the Idempotency-Key, or a fresh uuid) makes a
// retried request attach to the run in flight; see courseflow.EnrollWorkflowID.
func (s *Service) Enroll(ctx context.Context, requestKey string, studentID, courseID uuid.UUID) (*Enrollment, error) {
	raw, err := s.runner.Run(ctx, courseflow.EnrollWorkflowName, courseflow.EnrollWorkflowID(studentID, courseID, requestKey),
		courseflow.EnrollInput{StudentID: studentID, CourseID: courseID})
	if err != nil {
		return nil, err
	}
	var e Enrollment
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return &e, nil
}

// enrolled is what the enrollment step stores and returns.
type enrolled struct {
	Enrollment *Enrollment
	Event      *eventflow.EventInput
}

// DoEnroll is the database step of EnrollWorkflow: RFC §8.1's transaction,
// verbatim, in one eventflow.Run so Temporal retrying the activity gets its own
// committed result back. Step 4 — locking the course row before reading
// enrollment_count — is the correctness linchpin (ADR-0012): without it, two
// students racing for the last seat both read count=49 against a limit of 50,
// both pass the check, and the limit is silently violated.
// TestEnroll_SeatLimit_NeverExceededUnderConcurrency is the test that would
// catch a regression here — a regression that no sequential/functional test can
// catch. It returns the enrollment and student_enrolled for the workflow to
// publish.
func (s *Service) DoEnroll(ctx context.Context, f eventflow.Flow, studentID, courseID uuid.UUID) (*Enrollment, *eventflow.EventInput, error) {
	out, err := eventflow.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (enrolled, error) {
		course, err := lockCourseForEnrollment(ctx, tx, courseID)
		if errors.Is(err, ErrCourseNotFound) {
			return enrolled{}, errCourseNotFound
		}
		if err != nil {
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}

		if course.InstructorID == studentID {
			return enrolled{}, errInstructorCannotEnroll
		}
		if course.PublishedVersionID == nil || course.ArchivedAt != nil {
			return enrolled{}, errCourseNotPublished
		}
		if course.EnrollmentLimit != nil && course.EnrollmentCount >= *course.EnrollmentLimit {
			return enrolled{}, errCourseFull
		}

		ok, err := prerequisitesSatisfied(ctx, tx, studentID, courseID)
		if err != nil {
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}
		if !ok {
			return enrolled{}, errPrerequisiteNotMet
		}

		// EnrolledAt is set explicitly rather than left to the column's
		// DEFAULT now(): GORM includes every struct field in the INSERT
		// column list regardless of whether it was "set," so a zero-value
		// time.Time here would send 0001-01-01, not defer to the database
		// default. Caught in this package's own concurrency test log output,
		// not by inspection — see enrolled_at in a failed run's SQL trace.
		e := &Enrollment{
			ID: uuid.Must(uuid.NewV7()), StudentID: studentID, CourseID: courseID,
			Status: StatusActive, EnrolledAt: time.Now().UTC(),
		}
		if err := s.repo.CreateEnrollment(ctx, tx, e); err != nil {
			if isUniqueViolation(err) {
				return enrolled{}, errAlreadyEnrolled
			}
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}

		if err := initializeProgress(ctx, tx, e.ID, *course.PublishedVersionID); err != nil {
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}

		if err := incrementEnrollmentCount(ctx, tx, courseID, 1); err != nil {
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}

		// Keyed by course_id (ADR-0007): all enrollment activity for one course
		// stays ordered on one partition. enrolled_at lets
		// analytics.enrollment_mirror carry its own enrolled_at without querying
		// course.enrollments for it (ADR-0024 — analytics never reads another
		// service's tables).
		ev, err := f.Event(ctx, tx, "enrollment.student_enrolled", "course", courseID,
			map[string]any{"enrollment_id": e.ID, "student_id": studentID, "course_id": courseID, "enrolled_at": e.EnrolledAt}, nil)
		if err != nil {
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}
		return enrolled{Enrollment: e, Event: &ev}, nil
	})
	if err != nil {
		return nil, nil, err
	}
	return out.Enrollment, out.Event, nil
}

// Withdraw withdraws studentID's enrollment by running WithdrawWorkflow and
// waiting for its database step; the answer is nil (also for an enrollment that
// is already withdrawn) or the rejection the transaction always returned. The
// event is published by the workflow afterwards.
func (s *Service) Withdraw(ctx context.Context, studentID, enrollmentID uuid.UUID) error {
	_, err := s.runner.Run(ctx, courseflow.WithdrawWorkflowName, courseflow.WithdrawWorkflowID(enrollmentID, uuid.NewString()),
		courseflow.WithdrawInput{StudentID: studentID, EnrollmentID: enrollmentID})
	return err
}

// DoWithdraw is the database step of WithdrawWorkflow. It locks the course row
// FIRST, exactly like DoEnroll — RFC §8.5's lock-ordering rule, not an accident
// of this method's own logic being "obviously safe." See repository.go's package
// doc and RFC §8.5's audit table for why this matters even though a single
// decrement UPDATE would be safe in isolation. The returned event is nil when the
// call changed nothing (already withdrawn or completed).
func (s *Service) DoWithdraw(ctx context.Context, f eventflow.Flow, studentID, enrollmentID uuid.UUID) (*eventflow.EventInput, error) {
	return eventflow.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		// Read on the step's own transaction: a second connection here, with every
		// activity slot holding one, could starve the pool.
		var e Enrollment
		if err := tx.WithContext(ctx).Where("id = ?", enrollmentID).First(&e).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, apperrors.ErrNotFound
			}
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		if e.StudentID != studentID {
			return nil, errNotYourEnrollment
		}
		if e.Status != StatusActive {
			return nil, nil // idempotent: already withdrawn/completed is not an error
		}

		if _, err := lockCourseForEnrollment(ctx, tx, e.CourseID); err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		// The status read above happened before the lock, so a concurrent
		// withdrawal may have won. The guarded UPDATE is the authority: only
		// the call that actually changed a row frees the seat and emits the
		// event (F-01).
		changed, err := s.repo.UpdateStatusWithdrawn(ctx, tx, enrollmentID)
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		if !changed {
			return nil, nil
		}
		if err := incrementEnrollmentCount(ctx, tx, e.CourseID, -1); err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		ev, err := f.Event(ctx, tx, "enrollment.student_withdrawn", "course", e.CourseID,
			map[string]any{"enrollment_id": enrollmentID, "student_id": studentID, "course_id": e.CourseID}, nil)
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		return &ev, nil
	})
}

func (s *Service) GetByID(ctx context.Context, studentID, enrollmentID uuid.UUID) (*Enrollment, error) {
	e, err := s.repo.GetByID(ctx, enrollmentID)
	if errors.Is(err, ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	// Ownership check (RFC §11.4) — loads the resource and compares
	// student_id against the authenticated caller; never trusts that the
	// client would only request their own. A missing check here is the
	// classic IDOR vulnerability.
	if e.StudentID != studentID {
		return nil, errNotYourEnrollment
	}
	return e, nil
}

func (s *Service) ListMine(ctx context.Context, studentID uuid.UUID) ([]Enrollment, error) {
	list, err := s.repo.ListForStudent(ctx, studentID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	return list, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
