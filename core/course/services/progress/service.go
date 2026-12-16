package progress

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

var errNotYourEnrollment = apperrors.New(403, "not_your_enrollment", "This enrollment does not belong to you.")
var errLessonNotFound = apperrors.New(404, "lesson_not_found", "This lesson is not part of the course you are enrolled in.")
var errEnrollmentNotActive = apperrors.New(409, "enrollment_not_active", "This enrollment is not active.")

type Service struct {
	repo   *progressrepo.Repository
	runner eventflow.Flows
}

func NewService(repo *progressrepo.Repository) *Service { return &Service{repo: repo} }

// WithRunner sets how MarkComplete starts its workflow (eventflow.TemporalRunner
// in the binaries). Returns s for chaining.
func (s *Service) WithRunner(r eventflow.Flows) *Service {
	s.runner = r
	return s
}

// MarkComplete accepts a lesson completion (ADR-0038): it checks, from this
// service's own schema, that the enrollment exists and is the caller's, that it can
// still progress and that the lesson is part of the published version, and starts
// CompleteLessonWorkflow WITHOUT waiting for it. The client polls the progress
// resource (and the enrollment, which turns completed with the last lesson). A
// repeat for a completed enrollment is accepted and starts nothing; a repeat for a
// lesson already done starts a run whose step changes nothing (RFC §8.3). The
// step repeats every check under the row lock, authoritative, and the events are
// published by the workflow afterwards.
func (s *Service) MarkComplete(ctx context.Context, studentID, enrollmentID, lessonKey uuid.UUID) error {
	e, err := s.repo.GetEnrollment(ctx, s.repo.DB(), enrollmentID)
	if err != nil {
		return apperrors.ErrNotFound
	}
	if e.StudentID != studentID {
		return errNotYourEnrollment
	}
	if e.Status == "completed" {
		return nil // re-confirming a lesson of a completed enrollment is a no-op
	}
	if e.Status != "active" || e.PublishedVersionID == nil {
		return errEnrollmentNotActive
	}
	inVersion, err := s.repo.LessonInPublishedVersion(ctx, s.repo.DB(), *e.PublishedVersionID, lessonKey)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if !inVersion {
		return errLessonNotFound
	}
	return s.runner.Start(ctx, courseflow.CompleteLessonWorkflowName,
		courseflow.CompleteLessonWorkflowID(enrollmentID, lessonKey, uuid.NewString()),
		courseflow.CompleteLessonInput{StudentID: studentID, EnrollmentID: enrollmentID, LessonKey: lessonKey})
}

// completed is what the completion step stores: the events its transaction
// produced (none for an idempotent repeat; lesson_completed; and course_completed
// when this was the last lesson).
type completed struct{ Events []eventflow.EventInput }

// DoMarkComplete is the database step of CompleteLessonWorkflow, RFC §8.3's
// transaction: mark the lesson complete (idempotent no-op if already done), then
// check whether every lesson in the CURRENT published version is now complete —
// evaluated in the same transaction so completion status can never be read
// mid-update. It returns the events to publish.
func (s *Service) DoMarkComplete(ctx context.Context, f step.Flow, studentID, enrollmentID, lessonKey uuid.UUID) ([]eventflow.EventInput, error) {
	out, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (completed, error) {
		var res completed
		// Row lock: serialises concurrent completions of one enrollment so
		// the last two lessons cannot each miss the other (F-06).
		e, err := s.repo.GetEnrollmentForUpdate(ctx, tx, enrollmentID)
		if err != nil {
			return res, apperrors.ErrNotFound
		}
		if e.StudentID != studentID {
			return res, errNotYourEnrollment
		}
		if e.Status != "active" {
			// Idempotent by design (RFC §8.3): a completed enrollment
			// re-confirming a lesson is a no-op, not an error — but a
			// withdrawn one can't progress.
			if e.Status == "completed" {
				return res, nil
			}
			return res, errEnrollmentNotActive
		}
		if e.PublishedVersionID == nil {
			return res, errEnrollmentNotActive
		}

		inVersion, err := s.repo.LessonInPublishedVersion(ctx, tx, *e.PublishedVersionID, lessonKey)
		if err != nil {
			return res, apperrors.ErrInternal.Wrap(err)
		}
		if !inVersion {
			return res, errLessonNotFound
		}
		// Lessons added by a republish have no row yet; create them lazily
		// so completion is evaluated against the current version (F-07).
		if err := s.repo.EnsureProgressRows(ctx, tx, enrollmentID, *e.PublishedVersionID); err != nil {
			return res, apperrors.ErrInternal.Wrap(err)
		}

		lessonDoneAt, lessonChanged, err := s.repo.MarkLessonComplete(ctx, tx, enrollmentID, lessonKey)
		if err != nil {
			return res, apperrors.ErrInternal.Wrap(err)
		}
		if lessonChanged {
			// Once per lesson completion: an idempotent repeat changed no row
			// and has no event (RFC §8.3).
			ev, err := f.Event(ctx, tx, domain.EventLessonCompleted, "enrollment", enrollmentID,
				domain.LessonCompletedPayload{EnrollmentID: enrollmentID, StudentID: studentID, LessonKey: lessonKey, CompletedAt: lessonDoneAt}, nil)
			if err != nil {
				return res, apperrors.ErrInternal.Wrap(err)
			}
			res.Events = append(res.Events, ev)
		}

		complete, err := s.repo.IsFullyComplete(ctx, tx, enrollmentID, *e.PublishedVersionID)
		if err != nil {
			return res, apperrors.ErrInternal.Wrap(err)
		}
		if !complete {
			return res, nil
		}

		completedAt, changed, err := s.repo.MarkEnrollmentCompleted(ctx, tx, enrollmentID)
		if err != nil {
			return res, apperrors.ErrInternal.Wrap(err)
		}
		if !changed {
			return res, nil // already completed by another call: no second event (F-22)
		}
		// CourseCompleted triggers certificate issuance: the certificate issuer's
		// Kafka consumer starts the certificate workflow from it.
		ev, err := f.Event(ctx, tx, domain.EventCourseCompleted, "enrollment", enrollmentID,
			domain.CourseCompletedPayload{EnrollmentID: enrollmentID, StudentID: studentID, CompletedAt: completedAt}, nil)
		if err != nil {
			return res, apperrors.ErrInternal.Wrap(err)
		}
		res.Events = append(res.Events, ev)
		return res, nil
	})
	return out.Events, err
}

type ProgressItem struct {
	LessonKey   string  `json:"lesson_key"`
	CompletedAt *string `json:"completed_at,omitempty"`
}

func (s *Service) GetProgress(ctx context.Context, studentID, enrollmentID uuid.UUID) ([]ProgressItem, error) {
	e, err := s.repo.GetEnrollment(ctx, s.repo.DB(), enrollmentID)
	if err != nil {
		return nil, apperrors.ErrNotFound
	}
	if e.StudentID != studentID {
		return nil, errNotYourEnrollment
	}

	rows, err := s.repo.ListProgress(ctx, enrollmentID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	out := make([]ProgressItem, 0, len(rows))
	// Lessons added by a republish have no row until first completed; show
	// them as not yet complete (F-07).
	if e.PublishedVersionID != nil {
		missing, err := s.repo.MissingLessonKeys(ctx, s.repo.DB(), enrollmentID, *e.PublishedVersionID)
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		for _, k := range missing {
			out = append(out, ProgressItem{LessonKey: k.String()})
		}
	}
	for _, row := range rows {
		item := ProgressItem{LessonKey: row.LessonKey.String()}
		if row.CompletedAt != nil {
			s := row.CompletedAt.Format("2006-01-02T15:04:05Z07:00")
			item.CompletedAt = &s
		}
		out = append(out, item)
	}
	return out, nil
}
