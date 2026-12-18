// Package enrollment stores enrollments. Redesign PR 3 holds the owner's
// student list; enroll, withdraw and completion come with their workflows.
package enrollment

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// Student is one active student of a course.
type Student struct {
	EnrollmentID uuid.UUID
	StudentID    uuid.UUID
	FullName     string
	EnrolledAt   time.Time
}

// Cursor is the keyset position after the last student of a page.
type Cursor struct {
	EnrolledAt time.Time
	ID         uuid.UUID
}

// Repository reads enrollments.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// ActiveStudents is GET /courses/{id}/students: the course's active students,
// newest first, with their names from the user directory.
func (r *Repository) ActiveStudents(ctx context.Context, courseID uuid.UUID, after *Cursor, limit int) ([]Student, error) {
	q := `SELECT e.id, e.student_id, coalesce(u.full_name, ''), e.enrolled_at FROM enrollments e
		LEFT JOIN user_directory u ON u.user_id = e.student_id
		WHERE e.course_id = ? AND e.completed_at IS NULL AND e.withdrawn_at IS NULL`
	args := []any{courseID}
	if after != nil {
		q += ` AND (e.enrolled_at, e.id) < (?, ?)`
		args = append(args, after.EnrolledAt, after.ID)
	}
	q += ` ORDER BY e.enrolled_at DESC, e.id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Student
	for rows.Next() {
		var s Student
		if err := rows.Scan(&s.EnrollmentID, &s.StudentID, &s.FullName, &s.EnrolledAt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
