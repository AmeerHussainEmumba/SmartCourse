// Package stats counts the dashboard figures from the mirrors.
package stats

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/domain"
)

// Repository reads the mirrors on db.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

func (r *Repository) q(ctx context.Context) *gorm.DB { return r.db.WithContext(ctx) }

// Platform counts active students and instructors, live courses, and the
// average number of courses (enrollments not withdrawn, in live or archived
// courses) per active student.
func (r *Repository) Platform(ctx context.Context) (domain.Platform, error) {
	var p domain.Platform
	var enrollments int64
	err := r.q(ctx).Raw(`SELECT
		  (SELECT count(*) FROM user_mirror WHERE status = 'active' AND role = 'student'),
		  (SELECT count(*) FROM user_mirror WHERE status = 'active' AND role = 'instructor'),
		  (SELECT count(*) FROM course_mirror WHERE status = 'live' AND published),
		  (SELECT count(*) FROM enrollment_mirror e JOIN user_mirror u ON u.user_id = e.student_id
		     WHERE e.status <> 'withdrawn' AND u.status = 'active' AND u.role = 'student')`).
		Row().Scan(&p.TotalStudents, &p.TotalInstructors, &p.PublishedCourses, &enrollments)
	if p.TotalStudents > 0 {
		p.AvgCoursesPerStudent = float64(enrollments) / float64(p.TotalStudents)
	}
	return p, err
}

// Popular lists live courses by enrollments not withdrawn, most first.
func (r *Repository) Popular(ctx context.Context, limit int) ([]domain.PopularCourse, error) {
	rows, err := r.q(ctx).Raw(`SELECT c.course_id, count(e.enrollment_id) AS n FROM course_mirror c
		JOIN enrollment_mirror e ON e.course_id = c.course_id AND e.status <> 'withdrawn'
		WHERE c.status = 'live' AND c.published GROUP BY c.course_id ORDER BY n DESC, c.course_id LIMIT ?`, limit).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []domain.PopularCourse{}
	for rows.Next() {
		var p domain.PopularCourse
		if err := rows.Scan(&p.CourseID, &p.Enrollments); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// Course counts a course's enrollments by status, its completion rate
// (completed over enrollments not withdrawn) and the average time to complete.
func (r *Repository) Course(ctx context.Context, courseID uuid.UUID) (domain.CourseStats, error) {
	s := domain.CourseStats{CourseID: courseID}
	var avg sql.NullFloat64
	err := r.q(ctx).Raw(`SELECT count(*),
		  count(*) FILTER (WHERE status = 'active'), count(*) FILTER (WHERE status = 'completed'), count(*) FILTER (WHERE status = 'withdrawn'),
		  avg(extract(epoch FROM completed_at - enrolled_at)) FILTER (WHERE status = 'completed' AND enrolled_at IS NOT NULL AND completed_at IS NOT NULL)
		FROM enrollment_mirror WHERE course_id = ?`, courseID).Row().Scan(&s.Enrollments, &s.Active, &s.Completed, &s.Withdrawn, &avg)
	if err != nil {
		return s, err
	}
	if kept := s.Active + s.Completed; kept > 0 {
		s.CompletionRate = float64(s.Completed) / float64(kept)
	}
	if avg.Valid {
		s.AvgSecondsToComplete = &avg.Float64
	}
	return s, nil
}

// Daily counts new enrollments per day (Asia/Karachi) from from to to.
func (r *Repository) Daily(ctx context.Context, courseID uuid.UUID, from, to time.Time) ([]domain.DailyCount, error) {
	rows, err := r.q(ctx).Raw(`SELECT to_char((enrolled_at AT TIME ZONE 'Asia/Karachi')::date, 'YYYY-MM-DD') AS day, count(*)
		FROM enrollment_mirror WHERE course_id = ? AND enrolled_at >= ? AND enrolled_at < ?
		GROUP BY 1 ORDER BY 1`, courseID, from, to).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []domain.DailyCount{}
	for rows.Next() {
		var d domain.DailyCount
		if err := rows.Scan(&d.Day, &d.Enrollments); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// Owner is the course's instructor; found is false for a course that is
// unknown, deleted or never published.
func (r *Repository) Owner(ctx context.Context, courseID uuid.UUID) (owner *uuid.UUID, found bool, err error) {
	err = r.q(ctx).Raw(`SELECT instructor_id FROM course_mirror WHERE course_id = ? AND status <> 'deleted' AND published`, courseID).Row().Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	return owner, err == nil, err
}

// Failures lists failed workflows between from and to, newest first, and the
// count per workflow.
func (r *Repository) Failures(ctx context.Context, from, to time.Time, limit int) ([]domain.WorkflowFailure, map[string]int64, error) {
	rows, err := r.q(ctx).Raw(`SELECT event_id, workflow, course_id, failed_step, reason, failed_at FROM workflow_failures
		WHERE failed_at >= ? AND failed_at < ? ORDER BY failed_at DESC LIMIT ?`, from, to, limit).Rows()
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	list := []domain.WorkflowFailure{}
	for rows.Next() {
		var f domain.WorkflowFailure
		if err := rows.Scan(&f.EventID, &f.Workflow, &f.CourseID, &f.FailedStep, &f.Reason, &f.FailedAt); err != nil {
			return nil, nil, err
		}
		list = append(list, f)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	counts := map[string]int64{}
	crow, err := r.q(ctx).Raw(`SELECT workflow, count(*) FROM workflow_failures WHERE failed_at >= ? AND failed_at < ? GROUP BY workflow`, from, to).Rows()
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = crow.Close() }()
	for crow.Next() {
		var w string
		var n int64
		if err := crow.Scan(&w, &n); err != nil {
			return nil, nil, err
		}
		counts[w] = n
	}
	return list, counts, crow.Err()
}
