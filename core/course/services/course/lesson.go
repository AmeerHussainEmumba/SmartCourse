package course

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// --- lessons -------------------------------------------------------------

func (s *Service) AddLesson(ctx context.Context, courseID, instructorID, moduleID uuid.UUID, req apiv1.CreateLessonRequest) (*apiv1.LessonResponse, error) {
	if err := rejectNUL(req.Title, req.ContentType, ptrStr(req.AssetKey)); err != nil {
		return nil, err
	}
	if err := validateContent(req.Content); err != nil {
		return nil, err
	}
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	if c.DraftVersionID == nil {
		return nil, errNoDraft
	}
	if req.AssetKey != nil && *req.AssetKey != "" {
		if err := validateAssetKeyForCourse(*req.AssetKey, courseID); err != nil {
			return nil, err
		}
	}
	mod, err := s.repo.GetModuleByID(ctx, moduleID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if mod.CourseVersionID != *c.DraftVersionID {
		return nil, errNoDraft // module belongs to a different (non-draft) version — reject rather than silently editing history
	}

	contentJSON, err := json.Marshal(req.Content)
	if err != nil {
		return nil, apperrors.ErrValidation.Wrap(err)
	}
	if len(contentJSON) >= domain.MaxLessonContentBytes {
		return nil, errContentTooLarge
	}

	l := &domain.Lesson{
		ID: uuid.Must(uuid.NewV7()), ModuleID: moduleID, LessonKey: uuid.New(),
		Position: req.Position, Title: req.Title, ContentType: req.ContentType,
		Content: contentJSON, AssetKey: req.AssetKey, DurationS: req.DurationS,
	}
	if err := s.repo.CreateLesson(ctx, l); err != nil {
		if isUniqueViolation(err) {
			return nil, apperrors.ErrConflict.Wrap(fmt.Errorf("a lesson already occupies this position"))
		}
		return nil, dbError(err)
	}
	_ = s.repo.RecomputeVersionTotals(ctx, *c.DraftVersionID)

	return &apiv1.LessonResponse{
		ID: l.ID.String(), LessonKey: l.LessonKey.String(), Position: l.Position, Title: l.Title,
		ContentType: l.ContentType, Content: req.Content, DurationS: l.DurationS,
	}, nil
}

// UpdateLesson is UpdateModule's sibling: draft-only, same reasoning.
// RecomputeVersionTotals runs afterward because duration_s can change.
func (s *Service) UpdateLesson(ctx context.Context, courseID, instructorID, lessonID uuid.UUID, req apiv1.UpdateLessonRequest) (*apiv1.LessonResponse, error) {
	if err := rejectNUL(req.Title, req.ContentType); err != nil {
		return nil, err
	}
	if err := validateContent(req.Content); err != nil {
		return nil, err
	}
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return nil, err
	}
	lesson, err := s.repo.GetLessonByID(ctx, lessonID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	mod, err := s.repo.GetModuleByID(ctx, lesson.ModuleID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if c.DraftVersionID == nil || mod.CourseVersionID != *c.DraftVersionID {
		return nil, errNoDraft
	}

	// req.Content is nil both when the client omits the field and when it
	// sends an explicit JSON null — neither means "clear the content," so
	// a nil req.Content preserves whatever is already stored. An explicit
	// "content": {} is a real, non-nil empty map and does overwrite, same
	// as any other value. Without this, a PATCH that only means to change
	// title/duration_s (the normal way to call PATCH) silently destroys
	// the lesson's real content — found by a live test against a seeded
	// lesson's content turning into literal SQL `null`.
	contentJSON := lesson.Content
	respContent := req.Content
	if req.Content != nil {
		cj, err := json.Marshal(req.Content)
		if err != nil {
			return nil, apperrors.ErrValidation.Wrap(err)
		}
		if len(cj) >= domain.MaxLessonContentBytes {
			return nil, errContentTooLarge
		}
		contentJSON = cj
	} else {
		_ = json.Unmarshal(lesson.Content, &respContent)
	}
	if err := s.repo.UpdateLesson(ctx, lessonID, req.Title, req.ContentType, contentJSON, req.DurationS); err != nil {
		return nil, dbError(err)
	}
	_ = s.repo.RecomputeVersionTotals(ctx, *c.DraftVersionID)

	return &apiv1.LessonResponse{
		ID: lesson.ID.String(), LessonKey: lesson.LessonKey.String(), Position: lesson.Position,
		Title: req.Title, ContentType: req.ContentType, Content: respContent, DurationS: req.DurationS,
	}, nil
}

func (s *Service) DeleteLesson(ctx context.Context, courseID, instructorID, lessonID uuid.UUID) error {
	c, err := s.requireOwner(ctx, courseID, instructorID)
	if err != nil {
		return err
	}
	lesson, err := s.repo.GetLessonByID(ctx, lessonID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return apperrors.ErrNotFound
	}
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	mod, err := s.repo.GetModuleByID(ctx, lesson.ModuleID)
	if err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	if c.DraftVersionID == nil || mod.CourseVersionID != *c.DraftVersionID {
		return errNoDraft // published versions are immutable (ADR-0010, F-10)
	}
	if err := s.repo.DeleteLesson(ctx, lessonID); err != nil {
		return apperrors.ErrInternal.Wrap(err)
	}
	_ = s.repo.RecomputeVersionTotals(ctx, *c.DraftVersionID)
	return nil
}

func (s *Service) ResolveLessonCourseID(ctx context.Context, lessonID uuid.UUID) (uuid.UUID, error) {
	lesson, err := s.repo.GetLessonByID(ctx, lessonID)
	if errors.Is(err, courserepo.ErrNotFound) {
		return uuid.Nil, apperrors.ErrNotFound
	}
	if err != nil {
		return uuid.Nil, apperrors.ErrInternal.Wrap(err)
	}
	return s.ResolveModuleCourseID(ctx, lesson.ModuleID)
}

// --- input validation helpers (F-17) -----------------------------------------

// maxContentDepth bounds nesting of lesson content. Deeply nested JSON can
// pass the text-size check yet blow the jsonb size CHECK, and costs a lot to
// decode; real lesson content is nowhere near this deep.
const maxContentDepth = 32

var errNUL = apperrors.ErrValidation.Wrap(fmt.Errorf("NUL characters are not allowed"))

// rejectNUL fails with a 400 when any value contains a NUL byte, which
// Postgres text/jsonb cannot store (SQLSTATE 22021).
func rejectNUL(vals ...string) error {
	for _, v := range vals {
		if strings.ContainsRune(v, 0) {
			return errNUL
		}
	}
	return nil
}

// validateContent rejects NUL in any key or string value and nesting deeper
// than maxContentDepth.
func validateContent(content map[string]any) error {
	return walkContent(content, 1)
}

func walkContent(v any, depth int) error {
	if depth > maxContentDepth {
		return apperrors.ErrValidation.Wrap(fmt.Errorf("content is nested too deeply (max %d levels)", maxContentDepth))
	}
	switch t := v.(type) {
	case string:
		return rejectNUL(t)
	case map[string]any:
		for k, e := range t {
			if err := rejectNUL(k); err != nil {
				return err
			}
			if err := walkContent(e, depth+1); err != nil {
				return err
			}
		}
	case []any:
		for _, e := range t {
			if err := walkContent(e, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}
