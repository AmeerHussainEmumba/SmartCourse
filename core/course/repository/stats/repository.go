// Package stats reads what the twice-daily stats check compares: each
// published course's status and enrollment counts, and the enrollment rows of
// a course (sequence doc, flow 21).
package stats

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
)

// Repository reads on db.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns the repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

func (r *Repository) q(ctx context.Context) *gorm.DB { return r.db.WithContext(ctx) }

// CourseIDs pages the published courses by id.
func (r *Repository) CourseIDs(ctx context.Context, after *uuid.UUID, limit int) ([]uuid.UUID, error) {
	q := `SELECT id FROM courses WHERE first_published_at IS NOT NULL`
	args := []any{}
	if after != nil {
		q += ` AND id > ?`
		args = append(args, *after)
	}
	q += ` ORDER BY id LIMIT ?`
	args = append(args, limit)
	return ids(r.q(ctx).Raw(q, args...))
}

func ids(q *gorm.DB) ([]uuid.UUID, error) {
	rows, err := q.Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// Counts reads the status and enrollment counts of courses; a course that
// does not exist (or was never published) is "deleted" with zero counts.
func (r *Repository) Counts(ctx context.Context, courseIDs []uuid.UUID) ([]statsflow.CourseCount, error) {
	out := make([]statsflow.CourseCount, 0, len(courseIDs))
	for _, id := range courseIDs {
		c := statsflow.CourseCount{CourseID: id, Status: "deleted"}
		var archived *time.Time
		var published *time.Time
		err := r.q(ctx).Raw(`SELECT archived_at, first_published_at FROM courses WHERE id = ?`, id).Row().Scan(&archived, &published)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return nil, err
		case published != nil:
			c.Status = "live"
			if archived != nil {
				c.Status = "archived"
			}
			if err := r.q(ctx).Raw(`SELECT
				  count(*) FILTER (WHERE completed_at IS NULL AND withdrawn_at IS NULL),
				  count(*) FILTER (WHERE completed_at IS NOT NULL),
				  count(*) FILTER (WHERE withdrawn_at IS NOT NULL)
				FROM enrollments WHERE course_id = ?`, id).Row().Scan(&c.Active, &c.Completed, &c.Withdrawn); err != nil {
				return nil, err
			}
		}
		out = append(out, c)
	}
	return out, nil
}

// Course is a course's state for a repair.
type Course struct {
	InstructorID uuid.UUID
	Status       string // live, archived, or deleted (missing or never published)
}

// TakeCourseLock takes the course's advisory lock shared (the key is the one
// repository/course uses), first in the lock order.
func (r *Repository) TakeCourseLock(ctx context.Context, id uuid.UUID) error {
	return r.q(ctx).Exec(`SELECT pg_advisory_xact_lock_shared(hashtextextended('course:' || ?::text, 0))`, id).Error
}

// LockCourse share-locks the course row (in its own statement) and reads it.
func (r *Repository) LockCourse(ctx context.Context, id uuid.UUID) (Course, error) {
	var one int
	err := r.q(ctx).Raw(`SELECT 1 FROM courses WHERE id = ? FOR SHARE`, id).Row().Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return Course{Status: "deleted"}, nil
	}
	if err != nil {
		return Course{}, err
	}
	var c Course
	var archived, published *time.Time
	if err := r.q(ctx).Raw(`SELECT instructor_id, archived_at, first_published_at FROM courses WHERE id = ?`, id).Row().Scan(&c.InstructorID, &archived, &published); err != nil {
		return Course{}, err
	}
	switch {
	case published == nil:
		c.Status = "deleted"
	case archived != nil:
		c.Status = "archived"
	default:
		c.Status = "live"
	}
	return c, nil
}

// Enrollment is an owner's enrollment row.
type Enrollment struct {
	ID          uuid.UUID
	StudentID   uuid.UUID
	Status      string
	EnrolledAt  time.Time
	CompletedAt *time.Time
}

// LockEnrollments share-locks and reads at most limit of the course's
// enrollments with id in (after, upto] (upto nil: no upper bound), in id
// order, in one statement.
func (r *Repository) LockEnrollments(ctx context.Context, courseID uuid.UUID, after, upto *uuid.UUID, limit int) ([]Enrollment, error) {
	q := `SELECT id, student_id, enrolled_at, completed_at, withdrawn_at FROM enrollments WHERE course_id = ?`
	args := []any{courseID}
	if after != nil {
		q += ` AND id > ?`
		args = append(args, *after)
	}
	if upto != nil {
		q += ` AND id <= ?`
		args = append(args, *upto)
	}
	q += ` ORDER BY id LIMIT ? FOR SHARE`
	args = append(args, limit)
	rows, err := r.q(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Enrollment
	for rows.Next() {
		var e Enrollment
		var withdrawn *time.Time
		if err := rows.Scan(&e.ID, &e.StudentID, &e.EnrolledAt, &e.CompletedAt, &withdrawn); err != nil {
			return nil, err
		}
		switch {
		case e.CompletedAt != nil:
			e.Status = "completed"
		case withdrawn != nil:
			e.Status = "withdrawn"
		default:
			e.Status = "active"
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// DirectoryRow is a user_directory row as the stats check compares it.
type DirectoryRow struct {
	UserID   uuid.UUID
	FullName string
}

// DirectoryRows reads user_directory by user id (no locks): the rows in ids
// when set, otherwise those after after up to and including upto (to the end
// when nil), at most limit.
func (r *Repository) DirectoryRows(ctx context.Context, after, upto *uuid.UUID, ids []uuid.UUID, limit int) ([]DirectoryRow, error) {
	q := `SELECT user_id, full_name FROM user_directory WHERE true`
	args := []any{}
	if len(ids) > 0 {
		q += ` AND user_id IN ?`
		args = append(args, ids)
	} else {
		if after != nil {
			q += ` AND user_id > ?`
			args = append(args, *after)
		}
		if upto != nil {
			q += ` AND user_id <= ?`
			args = append(args, *upto)
		}
	}
	q += ` ORDER BY user_id LIMIT ?`
	args = append(args, limit)
	var out []DirectoryRow
	err := r.q(ctx).Raw(q, args...).Scan(&out).Error
	return out, err
}

// DB is the repository's connection.
func (r *Repository) DB() *gorm.DB { return r.db }
