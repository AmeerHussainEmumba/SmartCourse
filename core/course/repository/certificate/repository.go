// Package certificate reads certificates (they are written by the completion
// step, in repository/enrollment, in the same transaction as the completion).
package certificate

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// ErrNotFound is a missing certificate.
var ErrNotFound = errors.New("certificate: not found")

// Repository reads certificates.
type Repository struct{ db *gorm.DB }

// New returns the repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

const columns = `id, verification_code, enrollment_id, student_id, course_id, student_name, course_title, issued_at`

func scan(row interface{ Scan(...any) error }) (domain.Certificate, error) {
	var c domain.Certificate
	err := row.Scan(&c.ID, &c.VerificationCode, &c.EnrollmentID, &c.StudentID, &c.CourseID, &c.StudentName, &c.CourseTitle, &c.IssuedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Certificate{}, ErrNotFound
	}
	return c, err
}

// Get reads a certificate by id.
func (r *Repository) Get(ctx context.Context, id uuid.UUID) (domain.Certificate, error) {
	return scan(r.db.WithContext(ctx).Raw(`SELECT `+columns+` FROM certificates WHERE id = ?`, id).Row())
}

// ByCode reads a certificate by its verification code.
func (r *Repository) ByCode(ctx context.Context, code string) (domain.Certificate, error) {
	return scan(r.db.WithContext(ctx).Raw(`SELECT `+columns+` FROM certificates WHERE verification_code = ?`, code).Row())
}

// Cursor pages a student's certificates (newest first).
type Cursor struct {
	IssuedAt time.Time
	ID       uuid.UUID
}

// List lists the student's certificates newest first.
func (r *Repository) List(ctx context.Context, studentID uuid.UUID, after *Cursor, limit int) ([]domain.Certificate, error) {
	q := `SELECT ` + columns + ` FROM certificates WHERE student_id = ?`
	args := []any{studentID}
	if after != nil {
		q += ` AND (issued_at, id) < (?, ?)`
		args = append(args, after.IssuedAt, after.ID)
	}
	q += ` ORDER BY issued_at DESC, id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Certificate
	for rows.Next() {
		c, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
