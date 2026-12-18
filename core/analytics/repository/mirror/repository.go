// Package mirror writes analytics' copies from events. Every write is guarded
// by last_event_seq: an event whose event_seq is not newer than the row's
// changes nothing, so a redelivered or late event is harmless.
package mirror

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// Repository writes the mirrors on db.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

func (r *Repository) q(ctx context.Context) *gorm.DB { return r.db.WithContext(ctx) }

// ApplyUser writes a user's role and status.
func (r *Repository) ApplyUser(ctx context.Context, userID uuid.UUID, role, status string, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO user_mirror (user_id, role, status, last_event_seq) VALUES (?, ?, ?, ?)
		ON CONFLICT (user_id) DO UPDATE SET role = EXCLUDED.role, status = EXCLUDED.status, last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE user_mirror.last_event_seq < EXCLUDED.last_event_seq`, userID, role, status, seq).Error
}

// ApplyCourse writes a course's status (and its instructor, kept when the
// event does not carry one). A deleted course stays deleted.
func (r *Repository) ApplyCourse(ctx context.Context, courseID uuid.UUID, instructorID *uuid.UUID, status string, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO course_mirror (course_id, instructor_id, status, last_event_seq) VALUES (?, ?, ?, ?)
		ON CONFLICT (course_id) DO UPDATE SET instructor_id = coalesce(EXCLUDED.instructor_id, course_mirror.instructor_id),
		    status = EXCLUDED.status, last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE course_mirror.last_event_seq < EXCLUDED.last_event_seq AND course_mirror.status <> 'deleted'`,
		courseID, instructorID, status, seq).Error
}

// DeleteCourseEnrollments removes a deleted course's enrollment rows.
func (r *Repository) DeleteCourseEnrollments(ctx context.Context, courseID uuid.UUID) error {
	return r.q(ctx).Exec(`DELETE FROM enrollment_mirror WHERE course_id = ?`, courseID).Error
}

// CourseDeleted reports whether the course is a tombstone.
func (r *Repository) CourseDeleted(ctx context.Context, courseID uuid.UUID) (bool, error) {
	var ok bool
	err := r.q(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM course_mirror WHERE course_id = ? AND status = 'deleted')`, courseID).Scan(&ok).Error
	return ok, err
}

// Enrollment is an enrollment event's full state. Dates the event does not
// carry are nil and keep what the row has.
type Enrollment struct {
	EnrollmentID uuid.UUID
	CourseID     uuid.UUID
	StudentID    uuid.UUID
	Status       string
	EnrolledAt   *time.Time
	CompletedAt  *time.Time
}

// ApplyEnrollment writes an enrollment.
func (r *Repository) ApplyEnrollment(ctx context.Context, e Enrollment, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO enrollment_mirror (enrollment_id, course_id, student_id, status, enrolled_at, completed_at, last_event_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (enrollment_id) DO UPDATE SET status = EXCLUDED.status,
		    enrolled_at = coalesce(EXCLUDED.enrolled_at, enrollment_mirror.enrolled_at),
		    completed_at = coalesce(EXCLUDED.completed_at, enrollment_mirror.completed_at),
		    last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE enrollment_mirror.last_event_seq < EXCLUDED.last_event_seq`,
		e.EnrollmentID, e.CourseID, e.StudentID, e.Status, e.EnrolledAt, e.CompletedAt, seq).Error
}

// RecordFailure stores a failed workflow once (keyed by the event id).
func (r *Repository) RecordFailure(ctx context.Context, eventID uuid.UUID, workflow string, courseID *uuid.UUID, step, reason string, at time.Time) error {
	return r.q(ctx).Exec(`INSERT INTO workflow_failures (event_id, workflow, course_id, failed_step, reason, failed_at)
		VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING`, eventID, workflow, courseID, step, reason, at).Error
}

// PruneTombstones deletes course tombstones older than age.
func (r *Repository) PruneTombstones(ctx context.Context, age time.Duration) (int64, error) {
	res := r.q(ctx).Exec(`DELETE FROM course_mirror WHERE status = 'deleted' AND updated_at < now() - make_interval(secs => ?)`, age.Seconds())
	return res.RowsAffected, res.Error
}
