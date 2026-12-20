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

// LockCourse takes the course's advisory lock for this transaction: a course
// deletion and every enrollment write of that course take it, so a late
// enrollment event cannot slip in after the deletion's check.
func (r *Repository) LockCourse(ctx context.Context, courseID uuid.UUID) error {
	return r.q(ctx).Exec(`SELECT pg_advisory_xact_lock(hashtextextended('analytics-course:' || ?::text, 0))`, courseID).Error
}

// PublishCourse writes a published course (live, with its instructor). The
// course is marked published and an instructor missing on the row is filled
// whatever the sequence: a publish that arrives after a newer status event
// keeps that status but still makes the course count and names the owner.
func (r *Repository) PublishCourse(ctx context.Context, courseID uuid.UUID, instructorID *uuid.UUID, seq int64) error {
	if err := r.q(ctx).Exec(`INSERT INTO course_mirror (course_id, instructor_id, status, published, last_event_seq) VALUES (?, ?, 'live', true, ?)
		ON CONFLICT (course_id) DO UPDATE SET instructor_id = coalesce(EXCLUDED.instructor_id, course_mirror.instructor_id),
		    status = EXCLUDED.status, published = true, last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE course_mirror.last_event_seq < EXCLUDED.last_event_seq AND course_mirror.status <> 'deleted'`,
		courseID, instructorID, seq).Error; err != nil {
		return err
	}
	return r.q(ctx).Exec(`UPDATE course_mirror SET published = true, instructor_id = coalesce(instructor_id, ?::uuid), updated_at = now()
		WHERE course_id = ? AND status <> 'deleted' AND (NOT published OR (instructor_id IS NULL AND ?::uuid IS NOT NULL))`,
		instructorID, courseID, instructorID).Error
}

// SetCourseStatus records a course's status (archived, or live for
// unarchived) when the event is newer than the row's. An unknown course gets
// a row that is not published: an older publish arriving later marks it
// published but cannot overwrite the newer status, and a course that was
// never published (the course service archives drafts too) does not count
// even when unarchived.
func (r *Repository) SetCourseStatus(ctx context.Context, courseID uuid.UUID, status string, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO course_mirror (course_id, status, published, last_event_seq) VALUES (?, ?, false, ?)
		ON CONFLICT (course_id) DO UPDATE SET status = EXCLUDED.status, last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE course_mirror.last_event_seq < EXCLUDED.last_event_seq AND course_mirror.status <> 'deleted'`,
		courseID, status, seq).Error
}

// ApplyCourseState writes a course's full state from a resync event
// (inserting it if unknown); a deleted course becomes a tombstone.
func (r *Repository) ApplyCourseState(ctx context.Context, courseID uuid.UUID, instructorID *uuid.UUID, status string, seq int64) error {
	if status == "deleted" {
		return r.DeleteCourse(ctx, courseID, seq)
	}
	// The owner resyncs only courses it has published (live or archived), so the
	// row is marked published.
	return r.q(ctx).Exec(`INSERT INTO course_mirror (course_id, instructor_id, status, published, last_event_seq) VALUES (?, ?, ?, true, ?)
		ON CONFLICT (course_id) DO UPDATE SET instructor_id = coalesce(EXCLUDED.instructor_id, course_mirror.instructor_id),
		    status = EXCLUDED.status, published = true, last_event_seq = EXCLUDED.last_event_seq, updated_at = now()
		WHERE course_mirror.last_event_seq < EXCLUDED.last_event_seq AND course_mirror.status <> 'deleted'`,
		courseID, instructorID, status, seq).Error
}

// DeleteCourse makes the course a tombstone (inserted if unknown, so a late
// event cannot create it).
func (r *Repository) DeleteCourse(ctx context.Context, courseID uuid.UUID, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO course_mirror (course_id, status, last_event_seq) VALUES (?, 'deleted', ?)
		ON CONFLICT (course_id) DO UPDATE SET status = 'deleted', last_event_seq = greatest(course_mirror.last_event_seq, EXCLUDED.last_event_seq), updated_at = now()`,
		courseID, seq).Error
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

// ApplyEnrollment writes an enrollment. Status follows the newest event;
// dates fill in whatever the order (a completion applied before its
// enrollment event still gets enrolled_at when that event arrives).
func (r *Repository) ApplyEnrollment(ctx context.Context, e Enrollment, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO enrollment_mirror (enrollment_id, course_id, student_id, status, enrolled_at, completed_at, last_event_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (enrollment_id) DO UPDATE SET
		    status = CASE WHEN enrollment_mirror.last_event_seq < EXCLUDED.last_event_seq THEN EXCLUDED.status ELSE enrollment_mirror.status END,
		    enrolled_at = coalesce(enrollment_mirror.enrolled_at, EXCLUDED.enrolled_at),
		    completed_at = coalesce(enrollment_mirror.completed_at, EXCLUDED.completed_at),
		    last_event_seq = greatest(enrollment_mirror.last_event_seq, EXCLUDED.last_event_seq),
		    updated_at = now()`,
		e.EnrollmentID, e.CourseID, e.StudentID, e.Status, e.EnrolledAt, e.CompletedAt, seq).Error
}

// ApplyEnrollmentState writes an enrollment's full state from a
// resync.enrollment_state event: when the event is newer than the row, every
// column is overwritten (a missing completed_at clears it), so a repair also
// fixes a wrong date, course or student, which ApplyEnrollment's fill-in
// rule could not. An older event changes nothing.
func (r *Repository) ApplyEnrollmentState(ctx context.Context, e Enrollment, seq int64) error {
	return r.q(ctx).Exec(`INSERT INTO enrollment_mirror (enrollment_id, course_id, student_id, status, enrolled_at, completed_at, last_event_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (enrollment_id) DO UPDATE SET
		    course_id = EXCLUDED.course_id, student_id = EXCLUDED.student_id, status = EXCLUDED.status,
		    enrolled_at = EXCLUDED.enrolled_at, completed_at = EXCLUDED.completed_at,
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
