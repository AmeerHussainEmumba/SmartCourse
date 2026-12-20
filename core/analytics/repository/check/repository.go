// Package check reads and repairs what the twice-daily stats check compares
// on analytics' side (sequence doc, flow 21). Analytics is always read before
// the owner, so a row created in between is never taken for an extra one.
package check

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
)

// Repository reads on db.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

func (r *Repository) q(ctx context.Context) *gorm.DB { return r.db.WithContext(ctx) }

// countsSelect reads a course row's status as the owner reports it: a row
// for a course never published (a placeholder kept for an archive or unarchive
// that came first) is "deleted", as the owner reports a never-published course.
const countsSelect = `SELECT c.course_id,
	  CASE WHEN c.status <> 'deleted' AND NOT c.published THEN 'deleted' ELSE c.status END,
	  count(e.enrollment_id) FILTER (WHERE e.status = 'active'),
	  count(e.enrollment_id) FILTER (WHERE e.status = 'completed'),
	  count(e.enrollment_id) FILTER (WHERE e.status = 'withdrawn')
	FROM course_mirror c LEFT JOIN enrollment_mirror e ON e.course_id = c.course_id`

func scanCounts(q *gorm.DB) ([]statsflow.CourseCount, error) {
	rows, err := q.Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []statsflow.CourseCount
	for rows.Next() {
		var c statsflow.CourseCount
		if err := rows.Scan(&c.CourseID, &c.Status, &c.Active, &c.Completed, &c.Withdrawn); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// CoursePage pages analytics' courses by id with their figures.
func (r *Repository) CoursePage(ctx context.Context, after *uuid.UUID, limit int) ([]statsflow.CourseCount, error) {
	q := countsSelect
	args := []any{}
	if after != nil {
		q += ` WHERE c.course_id > ?`
		args = append(args, *after)
	}
	q += ` GROUP BY c.course_id, c.status, c.published ORDER BY c.course_id LIMIT ?`
	args = append(args, limit)
	return scanCounts(r.q(ctx).Raw(q, args...))
}

// CourseCounts reads the figures of courses; one analytics does not have is
// "missing".
func (r *Repository) CourseCounts(ctx context.Context, ids []uuid.UUID) ([]statsflow.CourseCount, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	found, err := scanCounts(r.q(ctx).Raw(countsSelect+` WHERE c.course_id IN ? GROUP BY c.course_id, c.status, c.published`, ids))
	if err != nil {
		return nil, err
	}
	by := map[uuid.UUID]statsflow.CourseCount{}
	for _, c := range found {
		by[c.CourseID] = c
	}
	out := make([]statsflow.CourseCount, 0, len(ids))
	for _, id := range ids {
		c, ok := by[id]
		if !ok {
			c = statsflow.CourseCount{CourseID: id, Status: "missing"}
		}
		out = append(out, c)
	}
	return out, nil
}

// Rows pages a course's enrollment rows by id.
func (r *Repository) Rows(ctx context.Context, courseID uuid.UUID, after *uuid.UUID, limit int) ([]statsflow.Row, error) {
	q := `SELECT enrollment_id, status FROM enrollment_mirror WHERE course_id = ?`
	args := []any{courseID}
	if after != nil {
		q += ` AND enrollment_id > ?`
		args = append(args, *after)
	}
	q += ` ORDER BY enrollment_id LIMIT ?`
	args = append(args, limit)
	rows, err := r.q(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []statsflow.Row{}
	for rows.Next() {
		var x statsflow.Row
		if err := rows.Scan(&x.EnrollmentID, &x.Status); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// DeleteRows deletes rows of a course the owner does not have.
func (r *Repository) DeleteRows(ctx context.Context, courseID uuid.UUID, ids []uuid.UUID) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	res := r.q(ctx).Exec(`DELETE FROM enrollment_mirror WHERE course_id = ? AND enrollment_id IN ?`, courseID, ids)
	return res.RowsAffected, res.Error
}

// UserCounts counts user_mirror by "role/status".
func (r *Repository) UserCounts(ctx context.Context) (map[string]int64, error) {
	rows, err := r.q(ctx).Raw(`SELECT role || '/' || status, count(*) FROM user_mirror GROUP BY 1`).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int64{}
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			return nil, err
		}
		out[k] = n
	}
	return out, rows.Err()
}
