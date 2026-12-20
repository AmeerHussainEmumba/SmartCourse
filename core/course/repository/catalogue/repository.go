// Package catalogue holds the public read queries (sequence doc, flow 10):
// live, unarchived courses only, every read on an index, keyset pages.
package catalogue

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// Card is one course on a catalogue or search page.
type Card struct {
	CourseID         uuid.UUID
	Slug             string
	Title            string
	Description      string
	Level            domain.Level
	CategoryID       uuid.UUID
	CategoryName     string
	InstructorID     uuid.UUID
	InstructorName   string
	EnrollmentLimit  *int
	EnrollmentOpen   bool
	FirstPublishedAt time.Time
	// Rank is the search rank (zero on catalogue pages).
	Rank float64
	// ActiveSeats is filled for courses with a limit (SeatCounts).
	ActiveSeats int
}

// Full reports whether the card shows as full: closed, or every seat taken.
func (c Card) Full() bool {
	return !c.EnrollmentOpen || (c.EnrollmentLimit != nil && c.ActiveSeats >= *c.EnrollmentLimit)
}

// Filter narrows a page.
type Filter struct {
	CategoryID *uuid.UUID
	Level      *domain.Level
	Limit      int
}

// ListCursor is the keyset position after the last card of a page.
type ListCursor struct {
	FirstPublishedAt time.Time
	ID               uuid.UUID
}

// SearchCursor is the keyset position after the last result of a search page.
type SearchCursor struct {
	Rank float64
	ID   uuid.UUID
}

// Repository runs the catalogue queries.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns the repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

const cardColumns = `c.id, c.slug, v.title, v.description, v.level, c.category_id, cat.name, c.instructor_id,
	coalesce(u.full_name, ''), c.enrollment_limit, c.enrollment_open, c.first_published_at`

const cardJoins = ` FROM courses c
	JOIN course_versions v ON v.course_id = c.id AND v.slot = 'live'
	JOIN categories cat ON cat.id = c.category_id
	LEFT JOIN user_directory u ON u.user_id = c.instructor_id`

const visible = ` c.first_published_at IS NOT NULL AND c.archived_at IS NULL`

func filters(q string, args []any, f Filter) (string, []any) {
	if f.CategoryID != nil {
		q += ` AND c.category_id = ?`
		args = append(args, *f.CategoryID)
	}
	if f.Level != nil {
		q += ` AND v.level = ?`
		args = append(args, string(*f.Level))
	}
	return q, args
}

func scanCards(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close() error
}, withRank bool) ([]Card, error) {
	defer func() { _ = rows.Close() }()
	var out []Card
	for rows.Next() {
		var c Card
		dst := []any{&c.CourseID, &c.Slug, &c.Title, &c.Description, &c.Level, &c.CategoryID, &c.CategoryName, &c.InstructorID,
			&c.InstructorName, &c.EnrollmentLimit, &c.EnrollmentOpen, &c.FirstPublishedAt}
		if withRank {
			dst = append(dst, &c.Rank)
		}
		if err := rows.Scan(dst...); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// List is GET /courses: newest first by first publish date, a keyset page on
// (first_published_at, id), on the catalogue indexes.
func (r *Repository) List(ctx context.Context, f Filter, after *ListCursor) ([]Card, error) {
	q := `SELECT ` + cardColumns + cardJoins + ` WHERE` + visible
	var args []any
	q, args = filters(q, args, f)
	if after != nil {
		q += ` AND (c.first_published_at, c.id) < (?, ?)`
		args = append(args, after.FirstPublishedAt, after.ID)
	}
	q += ` ORDER BY c.first_published_at DESC, c.id DESC LIMIT ?`
	args = append(args, f.Limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	return scanCards(rows, false)
}

// Search is GET /courses/search: the live version's generated search_vector
// (GIN) for whole words and title trigrams for partial ones, best match
// first, a keyset page on (rank, id).
func (r *Repository) Search(ctx context.Context, text string, f Filter, after *SearchCursor) ([]Card, error) {
	rank := `(ts_rank(v.search_vector, websearch_to_tsquery('english', ?)) + similarity(v.title, ?))`
	q := `SELECT * FROM (SELECT ` + cardColumns + `, ` + rank + ` AS rank` + cardJoins + ` WHERE` + visible +
		` AND (v.search_vector @@ websearch_to_tsquery('english', ?) OR v.title % ?)`
	args := []any{text, text, text, text}
	q, args = filters(q, args, f)
	q += `) s`
	if after != nil {
		q += ` WHERE (s.rank, s.id) < (?, ?)`
		args = append(args, after.Rank, after.ID)
	}
	q += ` ORDER BY s.rank DESC, s.id DESC LIMIT ?`
	args = append(args, f.Limit)
	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	return scanCards(rows, true)
}

// SeatCounts fills ActiveSeats of the cards whose course has a seat limit, in
// one query for the page.
func (r *Repository) SeatCounts(ctx context.Context, cards []Card) error {
	var ids []uuid.UUID
	for _, c := range cards {
		if c.EnrollmentLimit != nil {
			ids = append(ids, c.CourseID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	var rows []struct {
		CourseID uuid.UUID
		N        int
	}
	if err := r.db.WithContext(ctx).Raw(`SELECT course_id, count(*) AS n FROM enrollments
		WHERE course_id IN ? AND completed_at IS NULL AND withdrawn_at IS NULL GROUP BY course_id`, ids).Scan(&rows).Error; err != nil {
		return err
	}
	counts := make(map[uuid.UUID]int, len(rows))
	for _, row := range rows {
		counts[row.CourseID] = row.N
	}
	for i := range cards {
		cards[i].ActiveSeats = counts[cards[i].CourseID]
	}
	return nil
}

// VisibleCard reads the card of a live, unarchived course by its address.
func (r *Repository) VisibleCard(ctx context.Context, slug string) (Card, bool, error) {
	rows, err := r.db.WithContext(ctx).Raw(`SELECT `+cardColumns+cardJoins+` WHERE`+visible+` AND c.slug = ?`, slug).Rows()
	if err != nil {
		return Card{}, false, err
	}
	cards, err := scanCards(rows, false)
	if err != nil || len(cards) == 0 {
		return Card{}, false, err
	}
	return cards[0], true, nil
}

// HasActiveEnrollment reports whether the student has an active or completed
// enrollment in the course (who may read lesson content).
func (r *Repository) HasActiveEnrollment(ctx context.Context, course, student uuid.UUID) (bool, error) {
	var n int
	err := r.db.WithContext(ctx).Raw(`SELECT count(*) FROM enrollments WHERE course_id = ? AND student_id = ? AND withdrawn_at IS NULL`, course, student).Scan(&n).Error
	return n > 0, err
}
