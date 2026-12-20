// Package category is the category list (sequence doc, flow 9): public reads,
// admin changes as plain transactions in the course schema.
package category

import (
	"context"
	"errors"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	categoryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/category"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Service runs the category flows.
type Service struct{ repo *categoryrepo.Repository }

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{repo: categoryrepo.New(db)} }

// List is GET /categories.
func (s *Service) List(ctx context.Context) ([]domain.Category, error) {
	list, err := s.repo.List(ctx)
	if err != nil {
		return nil, apperrors.ErrUnavailable.Wrap(err)
	}
	return list, nil
}

// Create is POST /admin/categories: the name is trimmed; a name already used in
// any letter case is 409.
func (s *Service) Create(ctx context.Context, name string) (domain.Category, error) {
	name = strings.TrimSpace(name)
	if err := domain.CheckText(name); err != nil {
		return domain.Category{}, err
	}
	if name == "" || len(name) > 100 {
		return domain.Category{}, apperrors.ErrValidation.Wrap(errors.New("name must be 1 to 100 characters"))
	}
	c := domain.Category{ID: uuid.Must(uuid.NewV7()), Name: name}
	switch err := s.repo.Insert(ctx, c.ID, name); {
	case errors.Is(err, categoryrepo.ErrExists):
		return domain.Category{}, domain.ErrCategoryExists
	case err != nil:
		return domain.Category{}, apperrors.ErrUnavailable.Wrap(err)
	}
	return c, nil
}

// Delete is DELETE /admin/categories/{id}: in one transaction it refuses the
// fallback (Misc), moves the category's courses to Misc and deletes it.
func (s *Service) Delete(ctx context.Context, id uuid.UUID) error {
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		c, err := repo.LockForDelete(ctx, id)
		if errors.Is(err, categoryrepo.ErrNotFound) {
			return domain.ErrCategoryNotFound
		}
		if err != nil {
			return err
		}
		if c.IsFallback {
			return domain.ErrFallbackCategory
		}
		if err := repo.MoveCourses(ctx, id); err != nil {
			return err
		}
		return repo.Delete(ctx, id)
	})
	var ae *apperrors.AppError
	if err != nil && !errors.As(err, &ae) {
		return apperrors.ErrUnavailable.Wrap(err)
	}
	return err
}
