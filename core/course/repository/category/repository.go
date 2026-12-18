// Package category stores the category list.
package category

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// ErrNotFound is a missing category; ErrExists a name already taken (in any
// letter case).
var (
	ErrNotFound = errors.New("course: category not found")
	ErrExists   = errors.New("course: category exists")
)

// Repository reads and writes categories.
type Repository struct{ db *gorm.DB }

// New returns a Repository on db.
func New(db *gorm.DB) *Repository { return &Repository{db: db} }

// WithTx returns a Repository on tx.
func (r *Repository) WithTx(tx *gorm.DB) *Repository { return &Repository{db: tx} }

// DB is the connection.
func (r *Repository) DB() *gorm.DB { return r.db }

// List returns every category, by name.
func (r *Repository) List(ctx context.Context) ([]domain.Category, error) {
	rows, err := r.db.WithContext(ctx).Raw(`SELECT id, name, is_fallback FROM categories ORDER BY name`).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []domain.Category
	for rows.Next() {
		var c domain.Category
		if err := rows.Scan(&c.ID, &c.Name, &c.IsFallback); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ByID reads a category.
func (r *Repository) ByID(ctx context.Context, id uuid.UUID) (domain.Category, error) {
	var c domain.Category
	err := r.db.WithContext(ctx).Raw(`SELECT id, name, is_fallback FROM categories WHERE id = ?`, id).Row().Scan(&c.ID, &c.Name, &c.IsFallback)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Category{}, ErrNotFound
	}
	return c, err
}

// Insert adds a category with a trimmed name. A name already used (CITEXT, so
// any letter case) is ErrExists.
func (r *Repository) Insert(ctx context.Context, id uuid.UUID, name string) error {
	res := r.db.WithContext(ctx).Exec(`INSERT INTO categories (id, name) VALUES (?, ?) ON CONFLICT (name) DO NOTHING`, id, strings.TrimSpace(name))
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrExists
	}
	return nil
}

// LockForDelete locks the category row and returns it.
func (r *Repository) LockForDelete(ctx context.Context, id uuid.UUID) (domain.Category, error) {
	var one int
	err := r.db.WithContext(ctx).Raw(`SELECT 1 FROM categories WHERE id = ? FOR UPDATE`, id).Row().Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Category{}, ErrNotFound
	}
	if err != nil {
		return domain.Category{}, err
	}
	var c domain.Category
	err = r.db.WithContext(ctx).Raw(`SELECT id, name, is_fallback FROM categories WHERE id = ?`, id).Row().Scan(&c.ID, &c.Name, &c.IsFallback)
	return c, err
}

// MoveCourses moves every course of from to the fallback category. The course
// rows are locked first, in id order and in their own statement, so this path
// takes course locks in the same order as every other multi-course path.
func (r *Repository) MoveCourses(ctx context.Context, from uuid.UUID) error {
	var ids []uuid.UUID
	if err := r.db.WithContext(ctx).Raw(`SELECT id FROM courses WHERE category_id = ? ORDER BY id FOR UPDATE`, from).Scan(&ids).Error; err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	return r.db.WithContext(ctx).Exec(`UPDATE courses SET category_id = (SELECT id FROM categories WHERE is_fallback), updated_at = now()
		WHERE category_id = ?`, from).Error
}

// Delete deletes a category.
func (r *Repository) Delete(ctx context.Context, id uuid.UUID) error {
	return r.db.WithContext(ctx).Exec(`DELETE FROM categories WHERE id = ?`, id).Error
}
