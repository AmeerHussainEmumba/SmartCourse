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
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/services/flowstate"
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
	flows   eventflow.Async
	entries Entries
}

// NewService returns the service on db.
func NewService(db *gorm.DB) *Service { return &Service{repo: categoryrepo.New(db)} }

// WithFlows sets what the delete starts its workflow with and the status read
// looks it up with (course-api's course queue); without it, a delete answers
// 503.
func (s *Service) WithFlows(f eventflow.Async) *Service { s.flows = f; return s }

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
// starts with the admin's id and the call returns without waiting (the API
// answers 202; owner decision 2026-12-28). The id names the category, so a
// repeat while it runs joins it, and one after a refusal runs again. The
// deciding step (StepDelete) checks everything again; Status reads the outcome.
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
	if s.flows == nil || actor == uuid.Nil {
		return apperrors.ErrUnavailable
	}
	in := courseflow.DeleteCategoryInput{ActorID: actor, CategoryID: id}
	return s.flows.Start(ctx, courseflow.DeleteCategoryWorkflowName, courseflow.DeleteCategoryWorkflowID(id), in, eventflow.RetryFailedRuns())
}

// Category states the status read answers.
const (
	StatusActive   = "active"
	StatusDeleting = "deleting"
	StatusDeleted  = "deleted"
)

// ActionDelete names the delete in View.LastRequest.
const ActionDelete = "delete"

// View is GET /admin/categories/{id}: the category (empty Name once deleted),
// its status, and a delete that was refused (LastRequest).
type View struct {
	Category    domain.Category
	Status      string
	LastRequest *domain.Request
}

// Status is GET /admin/categories/{id}, the status read of Delete: active, or
// deleting while the delete runs (a refused delete is LastRequest); once the
// row is gone, deleted if a delete workflow ran under the id, whatever its end
// (for as long as Temporal keeps the run), else 404.
func (s *Service) Status(ctx context.Context, id uuid.UUID) (View, error) {
	c, err := s.repo.ByID(ctx, id)
	switch {
	case err == nil:
		v := View{Category: c, Status: StatusActive}
		req, completed := flowstate.Of(ctx, s.flows, ActionDelete, courseflow.DeleteCategoryWorkflowID(id))
		switch {
		case completed:
			// The delete committed between the row read and the lookup.
			return View{Category: domain.Category{ID: id}, Status: StatusDeleted}, nil
		case req != nil && req.State == domain.RequestPending:
			v.Status = StatusDeleting
		default:
			v.LastRequest = req
		}
		return v, nil
	case !errors.Is(err, categoryrepo.ErrNotFound):
		return View{}, apperrors.ErrUnavailable.Wrap(err)
	}
	if s.flows == nil {
		return View{}, domain.ErrCategoryNotFound
	}
	st, err := s.flows.Lookup(ctx, courseflow.DeleteCategoryWorkflowID(id))
	if err != nil {
		return View{}, apperrors.ErrUnavailable.Wrap(err)
	}
	// Only this workflow deletes a category, and it is started only for a row
	// that exists, so a missing row with any run under the id was deleted by it:
	// a run that failed after its step committed (the publish hand-off) or that
	// is still finishing is deleted too, not a 404.
	if st.State == eventflow.FlowNotFound {
		return View{}, domain.ErrCategoryNotFound
	}
	return View{Category: domain.Category{ID: id}, Status: StatusDeleted}, nil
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
