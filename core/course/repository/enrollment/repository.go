// Package enrollment is the database access of enrollments, lesson progress
// and the certificate a completion issues. It reads the course facts an
// enrollment needs with its own queries (the enrollment subject does not import
// the course subject).
package enrollment

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// ErrNotFound is a missing row.
var ErrNotFound = errors.New("enrollment: not found")

// Repository runs the queries on db (a connection or a transaction).
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns the repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// DB is the repository's connection.
func (r *Repository) DB() *gorm.DB { return r.db }

func (r *Repository) q(ctx context.Context) *gorm.DB { return r.db.WithContext(ctx) }

// TakeCourseLock takes the course's advisory lock shared (archive and Promote
// take it exclusively). The key must stay the one repository/course uses.
func (r *Repository) TakeCourseLock(ctx context.Context, courseID uuid.UUID) error {
	return r.q(ctx).Exec(`SELECT pg_advisory_xact_lock_shared(hashtextextended('course:' || ?::text, 0))`, courseID).Error
}

// CourseFacts is what enrollment needs to know of a course.
type CourseFacts struct {
	InstructorID uuid.UUID
	Archived     bool
	Open         bool
	Limit        *int
	LiveTitle    *string // nil: never published
	LessonCount  int64   // lessons in the live version
	// LifecycleWorkflowID is the archive or delete run holding the course.
	LifecycleWorkflowID *string
}

// LockCourseRow locks the course row (FOR UPDATE), in its own statement.
func (r *Repository) LockCourseRow(ctx context.Context, courseID uuid.UUID) error {
	var one int
	err := r.q(ctx).Raw(`SELECT 1 FROM courses WHERE id = ? FOR UPDATE`, courseID).Row().Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// Course reads the course facts.
func (r *Repository) Course(ctx context.Context, courseID uuid.UUID) (CourseFacts, error) {
	var f CourseFacts
	var archived *time.Time
	err := r.q(ctx).Raw(`SELECT c.instructor_id, c.archived_at, c.enrollment_open, c.enrollment_limit, v.title,
		  (SELECT count(*) FROM lessons l WHERE l.version_id = v.id), c.lifecycle_workflow_id
		FROM courses c LEFT JOIN course_versions v ON v.course_id = c.id AND v.slot = 'live' WHERE c.id = ?`, courseID).
		Row().Scan(&f.InstructorID, &archived, &f.Open, &f.Limit, &f.LiveTitle, &f.LessonCount, &f.LifecycleWorkflowID)
	if errors.Is(err, sql.ErrNoRows) {
		return CourseFacts{}, ErrNotFound
	}
	f.Archived = archived != nil
	return f, err
}

// MissingPrerequisites counts the course's prerequisites the student holds no
// certificate for (certificates outlive enrollments and courses).
func (r *Repository) MissingPrerequisites(ctx context.Context, studentID, courseID uuid.UUID) (int64, error) {
	var n int64
	err := r.q(ctx).Raw(`SELECT count(*) FROM course_prerequisites p
		WHERE p.course_id = ? AND NOT EXISTS (SELECT 1 FROM certificates c WHERE c.student_id = ? AND c.course_id = p.prerequisite_id)`,
		courseID, studentID).Scan(&n).Error
	return n, err
}

// HasCertificate reports whether the student completed the course already.
func (r *Repository) HasCertificate(ctx context.Context, studentID, courseID uuid.UUID) (bool, error) {
	var ok bool
	err := r.q(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM certificates WHERE student_id = ? AND course_id = ?)`, studentID, courseID).Scan(&ok).Error
	return ok, err
}

// CountActive counts the course's active enrollments (the seats taken).
func (r *Repository) CountActive(ctx context.Context, courseID uuid.UUID) (int64, error) {
	var n int64
	err := r.q(ctx).Raw(`SELECT count(*) FROM enrollments WHERE course_id = ? AND completed_at IS NULL AND withdrawn_at IS NULL`, courseID).Scan(&n).Error
	return n, err
}

// ErrDuplicate is a second live enrollment of the student in the course.
var ErrDuplicate = errors.New("enrollment: already enrolled")

// Insert adds an active enrollment and returns its enrolled_at.
func (r *Repository) Insert(ctx context.Context, e domain.Enrollment) (time.Time, error) {
	var at time.Time
	err := r.q(ctx).Raw(`INSERT INTO enrollments (id, student_id, course_id) VALUES (?, ?, ?) RETURNING enrolled_at`,
		e.ID, e.StudentID, e.CourseID).Row().Scan(&at)
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "23505" {
		return time.Time{}, ErrDuplicate
	}
	return at, err
}

const columns = `id, student_id, course_id, enrolled_at, completed_at, withdrawn_at`

func scan(row interface{ Scan(...any) error }) (domain.Enrollment, error) {
	var e domain.Enrollment
	err := row.Scan(&e.ID, &e.StudentID, &e.CourseID, &e.EnrolledAt, &e.CompletedAt, &e.WithdrawnAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Enrollment{}, ErrNotFound
	}
	return e, err
}

// Get reads an enrollment.
func (r *Repository) Get(ctx context.Context, id uuid.UUID) (domain.Enrollment, error) {
	return scan(r.q(ctx).Raw(`SELECT `+columns+` FROM enrollments WHERE id = ?`, id).Row())
}

// Lock locks an enrollment row (FOR UPDATE) in its own statement, then reads it.
func (r *Repository) Lock(ctx context.Context, id uuid.UUID) (domain.Enrollment, error) {
	var one int
	err := r.q(ctx).Raw(`SELECT 1 FROM enrollments WHERE id = ? FOR UPDATE`, id).Row().Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Enrollment{}, ErrNotFound
	}
	if err != nil {
		return domain.Enrollment{}, err
	}
	return r.Get(ctx, id)
}

// ActiveOf finds the student's active enrollment in the course.
func (r *Repository) ActiveOf(ctx context.Context, studentID, courseID uuid.UUID) (domain.Enrollment, error) {
	return scan(r.q(ctx).Raw(`SELECT `+columns+` FROM enrollments
		WHERE student_id = ? AND course_id = ? AND completed_at IS NULL AND withdrawn_at IS NULL`, studentID, courseID).Row())
}

// LatestOf finds the student's newest enrollment in the course, whatever its
// state (the instructor's status read after a removal).
func (r *Repository) LatestOf(ctx context.Context, studentID, courseID uuid.UUID) (domain.Enrollment, error) {
	return scan(r.q(ctx).Raw(`SELECT `+columns+` FROM enrollments
		WHERE student_id = ? AND course_id = ? ORDER BY enrolled_at DESC, id DESC LIMIT 1`, studentID, courseID).Row())
}

// RemainingKeys lists up to limit live lessons of the course the enrollment
// has not completed, by lesson key (the progress read looks for the
// completion its one remaining lesson started).
func (r *Repository) RemainingKeys(ctx context.Context, enrollmentID, courseID uuid.UUID, limit int) ([]uuid.UUID, error) {
	return scanIDs(r.q(ctx).Raw(`SELECT l.lesson_key FROM lessons l JOIN course_versions v ON v.id = l.version_id
		WHERE v.course_id = ? AND v.slot = 'live'
		  AND NOT EXISTS (SELECT 1 FROM lesson_progress p WHERE p.enrollment_id = ? AND p.lesson_key = l.lesson_key)
		ORDER BY l.lesson_key LIMIT ?`, courseID, enrollmentID, limit))
}

// Withdraw ends an active enrollment and returns withdrawn_at.
func (r *Repository) Withdraw(ctx context.Context, id uuid.UUID) (time.Time, error) {
	var at time.Time
	err := r.q(ctx).Raw(`UPDATE enrollments SET withdrawn_at = clock_timestamp() WHERE id = ? AND completed_at IS NULL AND withdrawn_at IS NULL RETURNING withdrawn_at`, id).Row().Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrNotFound
	}
	return at, err
}

// Complete marks an active enrollment completed and returns completed_at.
func (r *Repository) Complete(ctx context.Context, id uuid.UUID) (time.Time, error) {
	var at time.Time
	err := r.q(ctx).Raw(`UPDATE enrollments SET completed_at = clock_timestamp() WHERE id = ? AND completed_at IS NULL AND withdrawn_at IS NULL RETURNING completed_at`, id).Row().Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrNotFound
	}
	return at, err
}

// LessonIsLive reports whether lessonKey is a lesson of the course's live
// version.
func (r *Repository) LessonIsLive(ctx context.Context, courseID, lessonKey uuid.UUID) (bool, error) {
	var ok bool
	err := r.q(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM lessons l JOIN course_versions v ON v.id = l.version_id
		WHERE v.course_id = ? AND v.slot = 'live' AND l.lesson_key = ?)`, courseID, lessonKey).Scan(&ok).Error
	return ok, err
}

// InsertProgress records a completed lesson (a repeat changes nothing).
func (r *Repository) InsertProgress(ctx context.Context, enrollmentID, lessonKey uuid.UUID) error {
	return r.q(ctx).Exec(`INSERT INTO lesson_progress (enrollment_id, lesson_key) VALUES (?, ?) ON CONFLICT DO NOTHING`, enrollmentID, lessonKey).Error
}

// HasProgress reports whether lessonKey is recorded as completed for the
// enrollment.
func (r *Repository) HasProgress(ctx context.Context, enrollmentID, lessonKey uuid.UUID) (bool, error) {
	var ok bool
	err := r.q(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM lesson_progress WHERE enrollment_id = ? AND lesson_key = ?)`, enrollmentID, lessonKey).Scan(&ok).Error
	return ok, err
}

// LiveVersionID is the id of the course's live version. Every publish makes a
// new one (the draft is promoted and a new draft is made), so it names the set
// of live lessons.
func (r *Repository) LiveVersionID(ctx context.Context, courseID uuid.UUID) (uuid.UUID, error) {
	var id uuid.UUID
	err := r.q(ctx).Raw(`SELECT id FROM course_versions WHERE course_id = ? AND slot = 'live'`, courseID).Row().Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, ErrNotFound
	}
	return id, err
}

// Remaining counts the live lessons of the course the enrollment has not
// completed.
func (r *Repository) Remaining(ctx context.Context, enrollmentID, courseID uuid.UUID) (int64, error) {
	var n int64
	err := r.q(ctx).Raw(`SELECT count(*) FROM lessons l JOIN course_versions v ON v.id = l.version_id
		WHERE v.course_id = ? AND v.slot = 'live'
		  AND NOT EXISTS (SELECT 1 FROM lesson_progress p WHERE p.enrollment_id = ? AND p.lesson_key = l.lesson_key)`,
		courseID, enrollmentID).Scan(&n).Error
	return n, err
}

// Progress is an enrollment's completed lessons against the live version.
type Progress struct {
	Done  []uuid.UUID // completed lesson keys that are in the live version
	Total int64       // lessons in the live version
}

// ProgressOf reads the enrollment's progress.
func (r *Repository) ProgressOf(ctx context.Context, enrollmentID, courseID uuid.UUID) (Progress, error) {
	var p Progress
	var err error
	if p.Done, err = scanIDs(r.q(ctx).Raw(`SELECT p.lesson_key FROM lesson_progress p
		JOIN lessons l ON l.lesson_key = p.lesson_key JOIN course_versions v ON v.id = l.version_id AND v.course_id = ? AND v.slot = 'live'
		WHERE p.enrollment_id = ? ORDER BY p.completed_at, p.lesson_key`, courseID, enrollmentID)); err != nil {
		return Progress{}, err
	}
	err = r.q(ctx).Raw(`SELECT count(*) FROM lessons l JOIN course_versions v ON v.id = l.version_id WHERE v.course_id = ? AND v.slot = 'live'`, courseID).Scan(&p.Total).Error
	return p, err
}

// StudentName is the student's name from the user directory ("" if unknown).
func (r *Repository) StudentName(ctx context.Context, studentID uuid.UUID) (string, error) {
	var names []string
	err := r.q(ctx).Raw(`SELECT full_name FROM user_directory WHERE user_id = ?`, studentID).Scan(&names).Error
	if err != nil || len(names) == 0 {
		return "", err
	}
	return names[0], nil
}

// InsertCertificate stores the certificate of a completed enrollment.
func (r *Repository) InsertCertificate(ctx context.Context, c domain.Certificate) (time.Time, error) {
	var at time.Time
	err := r.q(ctx).Raw(`INSERT INTO certificates (id, verification_code, enrollment_id, student_id, course_id, student_name, course_title)
		VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING issued_at`,
		c.ID, c.VerificationCode, c.EnrollmentID, c.StudentID, c.CourseID, c.StudentName, c.CourseTitle).Row().Scan(&at)
	return at, err
}

// CertificateOf reads the id and verification code of the enrollment's
// certificate; found is false when it has none.
func (r *Repository) CertificateOf(ctx context.Context, enrollmentID uuid.UUID) (id uuid.UUID, code string, found bool, err error) {
	err = r.q(ctx).Raw(`SELECT id, verification_code FROM certificates WHERE enrollment_id = ?`, enrollmentID).Row().Scan(&id, &code)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.UUID{}, "", false, nil
	}
	if err != nil {
		return uuid.UUID{}, "", false, err
	}
	return id, code, true, nil
}

// ActiveAfter lists the ids of the course's active enrollments after after
// (by id), at most limit.
func (r *Repository) ActiveAfter(ctx context.Context, courseID uuid.UUID, after *uuid.UUID, limit int) ([]uuid.UUID, error) {
	q := `SELECT id FROM enrollments WHERE course_id = ? AND completed_at IS NULL AND withdrawn_at IS NULL`
	args := []any{courseID}
	if after != nil {
		q += ` AND id > ?`
		args = append(args, *after)
	}
	q += ` ORDER BY id LIMIT ?`
	args = append(args, limit)
	return scanIDs(r.q(ctx).Raw(q, args...))
}

// scanIDs reads one UUID column (database/sql, so uuid.UUID's Scanner runs;
// gorm's Scan into []uuid.UUID would treat each as a byte array).
func scanIDs(q *gorm.DB) ([]uuid.UUID, error) {
	rows, err := q.Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// Row is one enrollment of a student's list, with progress counts.
type Row struct {
	domain.Enrollment
	CourseSlug  string
	CourseTitle string
	Done        int64
	Total       int64
}

// Cursor pages a student's enrollments (newest first).
type Cursor struct {
	EnrolledAt time.Time
	ID         uuid.UUID
}

// ListForStudent lists the student's enrollments newest first, with the live
// title and progress counts.
func (r *Repository) ListForStudent(ctx context.Context, studentID uuid.UUID, after *Cursor, limit int) ([]Row, error) {
	q := `SELECT e.id, e.student_id, e.course_id, e.enrolled_at, e.completed_at, e.withdrawn_at, c.slug, coalesce(v.title, ''),
		  (SELECT count(*) FROM lesson_progress p JOIN lessons l ON l.lesson_key = p.lesson_key AND l.version_id = v.id WHERE p.enrollment_id = e.id),
		  (SELECT count(*) FROM lessons l WHERE l.version_id = v.id)
		FROM enrollments e JOIN courses c ON c.id = e.course_id
		LEFT JOIN course_versions v ON v.course_id = e.course_id AND v.slot = 'live'
		WHERE e.student_id = ?`
	args := []any{studentID}
	if after != nil {
		q += ` AND (e.enrolled_at, e.id) < (?, ?)`
		args = append(args, after.EnrolledAt, after.ID)
	}
	q += ` ORDER BY e.enrolled_at DESC, e.id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := r.q(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Row
	for rows.Next() {
		var x Row
		if err := rows.Scan(&x.ID, &x.StudentID, &x.CourseID, &x.EnrolledAt, &x.CompletedAt, &x.WithdrawnAt, &x.CourseSlug, &x.CourseTitle, &x.Done, &x.Total); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// DeleteBatch deletes up to limit enrollments of the course (any state; their
// progress goes with them), locking them in id order, and returns how many.
func (r *Repository) DeleteBatch(ctx context.Context, courseID uuid.UUID, limit int) (int64, error) {
	res := r.q(ctx).Exec(`DELETE FROM enrollments WHERE id IN (
		SELECT id FROM enrollments WHERE course_id = ? ORDER BY id LIMIT ? FOR UPDATE)`, courseID, limit)
	return res.RowsAffected, res.Error
}

// ActiveOfStudent lists up to limit of the student's active enrollments (id
// and course), by id.
func (r *Repository) ActiveOfStudent(ctx context.Context, studentID uuid.UUID, limit int) ([]domain.Enrollment, error) {
	rows, err := r.q(ctx).Raw(`SELECT `+columns+` FROM enrollments
		WHERE student_id = ? AND completed_at IS NULL AND withdrawn_at IS NULL ORDER BY id LIMIT ?`, studentID, limit).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Enrollment
	for rows.Next() {
		e, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
