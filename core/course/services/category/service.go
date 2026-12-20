// Package category is the category list (sequence doc, flow 9): public reads,
// an admin's create as a plain transaction in the course schema, and an
// admin's delete as a one-step workflow (DeleteCategoryWorkflow) whose event,
// course.category_deleted, reaches the audit log (DR-031, option A).
package category

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	categoryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/category"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Event and aggregate of a category delete.
const (
	EventCategoryDeleted = "course.category_deleted"
	AggregateCategory    = "category"
)

// ErrNotAuthorized refuses a delete whose admin may no longer act (their entry
// no longer says an active admin).
var ErrNotAuthorized = apperrors.New(http.StatusConflict, "not_authorized", "You may no longer do this.")

// Entries is what the deciding step reads of the auth Redis (*auth.Entries).
type Entries interface {
	ReadUser(ctx context.Context, userID uuid.UUID) (auth.UserEntry, bool, error)
}

// Service runs the category flows.
type Service struct {
	repo    *categoryrepo.Repository
	runner  eventflow.Runner
	entries Entries
}

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{repo: categoryrepo.New(db)} }

// WithRunner sets the runner the delete waits on (course-api's course queue);
// without one, a delete answers 503.
func (s *Service) WithRunner(r eventflow.Runner) *Service { s.runner = r; return s }

// WithEntries sets the authorization entries the delete step re-reads.
func (s *Service) WithEntries(e Entries) *Service { s.entries = e; return s }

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

// Delete is DELETE /admin/categories/{id} by the admin actor (flow 9, a
// workflow since the owner's decision on DR-031): a missing category answers
// 404 and the fallback (Misc) 409 at once; otherwise DeleteCategoryWorkflow
// runs with the admin's id and the request waits for it like a role change
// (about 5 seconds, then 503 while the workflow finishes on its own). The
// deciding step (StepDelete) checks everything again.
func (s *Service) Delete(ctx context.Context, actor, id uuid.UUID) error {
	c, err := s.repo.ByID(ctx, id)
	switch {
	case errors.Is(err, categoryrepo.ErrNotFound):
		return domain.ErrCategoryNotFound
	case err != nil:
		return apperrors.ErrUnavailable.Wrap(err)
	case c.IsFallback:
		return domain.ErrFallbackCategory
	}
	if s.runner == nil || actor == uuid.Nil {
		return apperrors.ErrUnavailable
	}
	in := courseflow.DeleteCategoryInput{ActorID: actor, CategoryID: id}
	_, err = s.runner.Run(ctx, courseflow.DeleteCategoryWorkflowName, courseflow.DeleteCategoryWorkflowID(id, uuid.Must(uuid.NewV7())), in)
	return err
}

type deletedResult struct {
	Event *eventflow.EventInput `json:"event"`
}

// StepDelete is the category delete's deciding step. It re-reads the acting
// admin's authorization entry before any lock (an admin demoted, suspended or
// signed out everywhere since the request is refused, 409 not_authorized);
// then in one transaction it locks the category row, refuses a missing
// category (404) and the fallback (409), moves the category's courses to Misc,
// deletes the category and describes course.category_deleted with the admin
// as its actor. The result is stored (flow_results), so a retried call returns
// the first answer and the same event.
func (s *Service) StepDelete(ctx context.Context, f step.Flow, in courseflow.DeleteCategoryInput) (*eventflow.EventInput, error) {
	res, err := step.Run(ctx, s.repo.DB(), f, func(tx *gorm.DB) (deletedResult, error) {
		if err := s.adminMayAct(ctx, in.ActorID); err != nil {
			return deletedResult{}, err
		}
		repo := s.repo.WithTx(tx)
		c, err := repo.LockForDelete(ctx, in.CategoryID)
		if errors.Is(err, categoryrepo.ErrNotFound) {
			return deletedResult{}, domain.ErrCategoryNotFound
		}
		if err != nil {
			return deletedResult{}, err
		}
		if c.IsFallback {
			return deletedResult{}, domain.ErrFallbackCategory
		}
		if err := repo.MoveCourses(ctx, in.CategoryID); err != nil {
			return deletedResult{}, err
		}
		if err := repo.Delete(ctx, in.CategoryID); err != nil {
			return deletedResult{}, err
		}
		actor := in.ActorID
		ev, err := f.Event(ctx, tx, EventCategoryDeleted, AggregateCategory, in.CategoryID, map[string]any{"category_id": in.CategoryID}, &actor)
		if err != nil {
			return deletedResult{}, err
		}
		return deletedResult{Event: &ev}, nil
	})
	return res.Event, err
}

// adminMayAct re-reads the acting admin's authorization entry: it must exist
// and say an active admin. course has no user rows to fall back on, so a
// missing entry (a flush, a role change that deleted it) refuses; the admin's
// next request rebuilds it.
func (s *Service) adminMayAct(ctx context.Context, actor uuid.UUID) error {
	if s.entries == nil {
		return errors.New("category: no authorization entries configured")
	}
	if actor == uuid.Nil {
		return ErrNotAuthorized
	}
	u, found, err := s.entries.ReadUser(ctx, actor)
	if err != nil {
		return err // Redis down: retried
	}
	if !found || u.Role != "admin" || u.Status != "active" {
		return ErrNotAuthorized
	}
	return nil
}
