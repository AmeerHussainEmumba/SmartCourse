package enrollment

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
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

// FlowLookup reads how a started flow stands. eventflow.TemporalRunner is the
// implementation; tests use a fake.
type FlowLookup interface {
	Lookup(ctx context.Context, workflowID string) (eventflow.FlowStatus, error)
}

type Service struct {
	repo   *enrollmentrepo.Repository
	runner eventflow.Flows
	lookup FlowLookup
}

func NewService(repo *enrollmentrepo.Repository) *Service { return &Service{repo: repo} }

// WithRunner sets how StartEnroll starts its workflow (eventflow.TemporalRunner in
// the binaries). Returns s for chaining.
func (s *Service) WithRunner(r eventflow.Flows) *Service {
	s.runner = r
	return s
}

// WithLookup sets how Status asks about an enrollment that has no row yet
// (eventflow.TemporalRunner in the binaries). Without one, such an id is a 404.
func (s *Service) WithLookup(l FlowLookup) *Service {
	s.lookup = l
	return s
}

// Accepted is what a started enrollment answers with: its id, which the client
// polls (GET /enrollments/{id}), and the course.
type Accepted struct {
	ID       uuid.UUID
	CourseID uuid.UUID
}

// StartEnroll accepts an enrollment request (ADR-0038): it does the cheap checks
// from this service's own schema, starts EnrollWorkflow WITHOUT waiting for it and
// returns the id the enrollment will have. The checks answer the same refusals
// as before for what they can see (course not found, not open, you teach it, you
// are already enrolled). What needs the course row lock stays in the workflow's
// database step, authoritative and asynchronous: the seat limit, the
// prerequisites, and a race between two students for the last seat. Those end the
// run as a rejection the client reads from Status.
//
// The run is named for the enrollment id and carries the student and the course
// in its memo, so Status can answer, and tell the owner from anyone else, before
// the row exists. A retried request never reaches here twice: the API replays the
// stored 202 for the same Idempotency-Key.
func (s *Service) StartEnroll(ctx context.Context, studentID, courseID uuid.UUID) (*Accepted, error) {
	course, err := s.repo.ReadCourse(ctx, courseID)
	if errors.Is(err, enrollmentrepo.ErrCourseNotFound) {
		return nil, errCourseNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if course.InstructorID == studentID {
		return nil, errInstructorCannotEnroll
	}
	if course.PublishedVersionID == nil || course.ArchivedAt != nil {
		return nil, errCourseNotPublished
	}
	enrolled, err := s.repo.HasEnrollment(ctx, studentID, courseID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if enrolled {
		return nil, errAlreadyEnrolled
	}

	id := uuid.Must(uuid.NewV7())
	err = s.runner.Start(ctx, courseflow.EnrollWorkflowName, courseflow.EnrollWorkflowID(id),
		courseflow.EnrollInput{EnrollmentID: id, StudentID: studentID, CourseID: courseID},
		eventflow.WithMemo(map[string]any{courseflow.MemoStudentID: studentID.String(), courseflow.MemoCourseID: courseID.String()}))
	if err != nil {
		return nil, err
	}
	return &Accepted{ID: id, CourseID: courseID}, nil
}

// enrolled is what the enrollment step stores and returns.
type enrolled struct {
	Enrollment *domain.Enrollment
	Event      *eventflow.EventInput
}

// DoEnroll is the database step of EnrollWorkflow: RFC §8.1's transaction,
// verbatim, in one step.Run so Temporal retrying the activity gets its own
// committed result back. Step 4 — locking the course row before reading
// enrollment_count — is the correctness linchpin (ADR-0012): without it, two
// students racing for the last seat both read count=49 against a limit of 50,
// both pass the check, and the limit is silently violated.
// TestEnroll_SeatLimit_NeverExceededUnderConcurrency is the test that would
// catch a regression here — a regression that no sequential/functional test can
// catch. It returns the enrollment and student_enrolled for the workflow to
// publish.
func (s *Service) DoEnroll(ctx context.Context, f step.Flow, enrollmentID, studentID, courseID uuid.UUID) (*domain.Enrollment, *eventflow.EventInput, error) {
	if enrollmentID == uuid.Nil { // a run started before the API chose the id
		enrollmentID = uuid.Must(uuid.NewV7())
	}
	out, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (enrolled, error) {
		course, err := enrollmentrepo.LockCourseForEnrollment(ctx, tx, courseID)
		if errors.Is(err, enrollmentrepo.ErrCourseNotFound) {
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

		ok, err := enrollmentrepo.PrerequisitesSatisfied(ctx, tx, studentID, courseID)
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
		e := &domain.Enrollment{
			ID: enrollmentID, StudentID: studentID, CourseID: courseID,
			Status: domain.StatusActive, EnrolledAt: time.Now().UTC(),
		}
		if err := s.repo.CreateEnrollment(ctx, tx, e); err != nil {
			if isUniqueViolation(err) {
				return enrolled{}, errAlreadyEnrolled
			}
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}

		if err := enrollmentrepo.InitializeProgress(ctx, tx, e.ID, *course.PublishedVersionID); err != nil {
			return enrolled{}, apperrors.ErrInternal.Wrap(err)
		}

		if err := enrollmentrepo.IncrementEnrollmentCount(ctx, tx, courseID, 1); err != nil {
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

// Withdraw accepts a withdrawal (ADR-0038): it checks, from this service's own
// schema, that the enrollment exists and is the caller's, and starts
// WithdrawWorkflow WITHOUT waiting for it. The client polls the enrollment until
// it reads withdrawn. An enrollment that is already withdrawn or completed has
// nothing to withdraw: nil, and nothing is started (withdrawing is idempotent, as
// the database step always was). The step re-checks ownership and the status
// under the course row lock, authoritative. The event is published by the
// workflow afterwards.
func (s *Service) Withdraw(ctx context.Context, studentID, enrollmentID uuid.UUID) error {
	e, err := s.repo.GetByID(ctx, enrollmentID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) {
		return apperrors.ErrNotFound
	}
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if e.StudentID != studentID {
		return errNotYourEnrollment
	}
	if e.Status != domain.StatusActive {
		return nil
	}
	return s.runner.Start(ctx, courseflow.WithdrawWorkflowName, courseflow.WithdrawWorkflowID(enrollmentID, uuid.NewString()),
		courseflow.WithdrawInput{StudentID: studentID, EnrollmentID: enrollmentID})
}

// DoWithdraw is the database step of WithdrawWorkflow. It locks the course row
// FIRST, exactly like DoEnroll — RFC §8.5's lock-ordering rule, not an accident
// of this method's own logic being "obviously safe." See repository.go's package
// doc and RFC §8.5's audit table for why this matters even though a single
// decrement UPDATE would be safe in isolation. The returned event is nil when the
// call changed nothing (already withdrawn or completed).
func (s *Service) DoWithdraw(ctx context.Context, f step.Flow, studentID, enrollmentID uuid.UUID) (*eventflow.EventInput, error) {
	return step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (*eventflow.EventInput, error) {
		// Read on the step's own transaction: a second connection here, with every
		// activity slot holding one, could starve the pool.
		var e domain.Enrollment
		if err := tx.WithContext(ctx).Where("id = ?", enrollmentID).First(&e).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil, apperrors.ErrNotFound
			}
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		if e.StudentID != studentID {
			return nil, errNotYourEnrollment
		}
		if e.Status != domain.StatusActive {
			return nil, nil // idempotent: already withdrawn/completed is not an error
		}

		if _, err := enrollmentrepo.LockCourseForEnrollment(ctx, tx, e.CourseID); err != nil {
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
		if err := enrollmentrepo.IncrementEnrollmentCount(ctx, tx, e.CourseID, -1); err != nil {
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

func (s *Service) GetByID(ctx context.Context, studentID, enrollmentID uuid.UUID) (*domain.Enrollment, error) {
	e, err := s.repo.GetByID(ctx, enrollmentID)
	if errors.Is(err, enrollmentrepo.ErrNotFound) {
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

// Status answers GET /enrollments/{id} for the caller. When the enrollment row
// exists it is the answer, exactly as before (and nothing asks Temporal). Before
// the row exists the id may still name an enrollment in progress: Temporal knows
// the run enroll-<id>. The run's memo must name the caller, or the id is a 404 (an
// id is never confirmed to anyone but the student it belongs to). A run that is
// still going is pending; one that ended by refusing the request is rejected with
// the refusal's stable code and message; one that ended any other way is failed.
// With Temporal unreachable and no row, the answer is a 503: the state is unknown.
func (s *Service) Status(ctx context.Context, studentID, enrollmentID uuid.UUID) (*apiv1.EnrollmentResponse, error) {
	e, err := s.GetByID(ctx, studentID, enrollmentID)
	if err == nil {
		resp := mappers.ToEnrollmentResponse(e)
		return &resp, nil
	}
	var app *apperrors.AppError
	if !errors.As(err, &app) || app.Code != apperrors.ErrNotFound.Code || s.lookup == nil {
		return nil, err
	}

	st, err := s.lookup.Lookup(ctx, courseflow.EnrollWorkflowID(enrollmentID))
	if err != nil {
		return nil, apperrors.ErrUnavailable.Wrap(err)
	}
	if st.State == eventflow.FlowNotFound || st.Memo[courseflow.MemoStudentID] != studentID.String() {
		return nil, apperrors.ErrNotFound
	}
	pending := apiv1.EnrollmentResponse{ID: enrollmentID.String(), CourseID: st.Memo[courseflow.MemoCourseID], Status: string(domain.StatusPending)}
	switch st.State {
	case eventflow.FlowRunning:
		return &pending, nil
	case eventflow.FlowCompleted:
		// The change is committed, so the row exists now unless it appeared just
		// after the read above: read once more, and call it pending if it is still
		// not visible.
		if e, err := s.GetByID(ctx, studentID, enrollmentID); err == nil {
			resp := mappers.ToEnrollmentResponse(e)
			return &resp, nil
		}
		return &pending, nil
	case eventflow.FlowRejected:
		pending.Status, pending.Code, pending.Message = string(domain.StatusRejected), st.Rejection.Code, st.Rejection.Message
		return &pending, nil
	default:
		pending.Status = string(domain.StatusFailed)
		return &pending, nil
	}
}

func (s *Service) ListMine(ctx context.Context, studentID uuid.UUID) ([]domain.Enrollment, error) {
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
