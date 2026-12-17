package course

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// --- modules -----------------------------------------------------------------

func (s *Service) AddModule(ctx context.Context, courseID, instructorID uuid.UUID, req apiv1.CreateModuleRequest) (*apiv1.ModuleResponse, error) {
	if err := rejectNUL(req.Title); err != nil {
		return nil, err
	}
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	if c.DraftVersionID == nil {
		return nil, errNoDraft
	}
	m := &domain.Module{
		ID: uuid.Must(uuid.NewV7()), CourseVersionID: *c.DraftVersionID,
		ModuleKey: uuid.New(), Position: req.Position, Title: req.Title,
	}
	if err := s.repo.CreateModule(ctx, m); err != nil {
		if isUniqueViolation(err) {
			return nil, apperrors.ErrConflict.Wrap(fmt.Errorf("a module already occupies this position"))
		}
		return nil, dbError(err)
	}
	resp := mappers.ToModuleResponse(m)
	return &resp, nil
}

// UpdateModule, like AddModule, only ever touches the draft version — a
// published version is immutable (ADR-0010); editing it in place would let
// a student see a course change mid-session with no publish event, nothing. moduleID identifying a module on a non-draft
// version is rejected the same way AddLesson rejects it.
func (s *Service) UpdateModule(ctx context.Context, courseID, instructorID, moduleID uuid.UUID, req apiv1.UpdateModuleRequest) (*apiv1.ModuleResponse, error) {
	if err := rejectNUL(req.Title); err != nil {
		return nil, err
	}
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	mod, err := s.repo.GetModuleByID(ctx, moduleID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if c.DraftVersionID == nil || mod.CourseVersionID != *c.DraftVersionID {
		return nil, errNoDraft
	}
	if err := s.repo.UpdateModule(ctx, moduleID, req.Title); err != nil {
		return nil, dbError(err)
	}
	mod.Title = req.Title
	resp := mappers.ToModuleResponse(mod)
	return &resp, nil
}

// DeleteModule, like UpdateModule, only touches the draft version: a
// published version is immutable (ADR-0010), and deleting its modules would
// cascade away live lessons and change enrolled students' completion
// denominators (F-10).
func (s *Service) DeleteModule(ctx context.Context, courseID, instructorID, moduleID uuid.UUID) error {
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return err
	}
	mod, err := s.repo.GetModuleByID(ctx, moduleID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return apperrors.ErrNotFound
	}
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if c.DraftVersionID == nil || mod.CourseVersionID != *c.DraftVersionID {
		return errNoDraft
	}
	if err := s.repo.DeleteModule(ctx, moduleID); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	_ = s.repo.RecomputeVersionTotals(ctx, *c.DraftVersionID)
	return nil
}

// ResolveModuleCourseID and ResolveLessonCourseID exist so handler.go never
// reaches into the repository directly (RFC §4.3 — handler.go is HTTP
// only). Deleting a module/lesson needs the owning course's ID for the
// ownership check, and the client only supplies the module/lesson ID.
func (s *Service) ResolveModuleCourseID(ctx context.Context, moduleID uuid.UUID) (uuid.UUID, error) {
	mod, err := s.repo.GetModuleByID(ctx, moduleID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return uuid.Nil, apperrors.ErrNotFound
	}
	if err != nil {
		return uuid.Nil, apperrors.ErrInternal.Wrap(err)
	}
	ver, err := s.repo.GetVersionByID(ctx, mod.CourseVersionID)
	if err != nil {
		return uuid.Nil, apperrors.ErrInternal.Wrap(err)
	}
	return ver.CourseID, nil
}
