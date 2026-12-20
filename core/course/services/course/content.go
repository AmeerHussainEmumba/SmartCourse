package course

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// clamp puts position p between 0 and max (a position past the end appends).
func clamp(p, max int) int {
	if p < 0 {
		return 0
	}
	if p > max {
		return max
	}
	return p
}

// AddModule is POST /courses/{id}/modules: a module at position (appended
// when position is past the end), with a new module_key.
func (s *Service) AddModule(ctx context.Context, caller Caller, courseID uuid.UUID, title string, position int) (domain.Module, error) {
	if err := validateTitle(title); err != nil {
		return domain.Module{}, err
	}
	title = strings.TrimSpace(title)
	m := domain.Module{ID: uuid.Must(uuid.NewV7()), ModuleKey: uuid.Must(uuid.NewV7()), Title: title}
	err := s.editDraft(ctx, caller, courseID, func(repo *courserepo.Repository, draft domain.Version) error {
		n, err := repo.CountModules(ctx, draft.ID)
		if err != nil {
			return err
		}
		if n >= domain.MaxModules {
			return domain.ErrTooManyModules
		}
		m.VersionID, m.Position = draft.ID, clamp(position, n)
		return repo.InsertModule(ctx, m)
	})
	return m, err
}

// ModuleChange is PATCH /modules/{id}: nil fields stay as they are.
type ModuleChange struct {
	Title    *string
	Position *int
}

// UpdateModule renames or moves a draft module.
func (s *Service) UpdateModule(ctx context.Context, caller Caller, moduleID uuid.UUID, in ModuleChange) (domain.Module, error) {
	// The body is checked before any lookup, so a bad body answers 400 the
	// same for every id and cannot be used to probe which modules exist.
	if in.Title != nil {
		if err := validateTitle(*in.Title); err != nil {
			return domain.Module{}, err
		}
		t := strings.TrimSpace(*in.Title)
		in.Title = &t
	}
	ref, err := s.draftModule(ctx, moduleID)
	if err != nil {
		return domain.Module{}, err
	}
	var out domain.Module
	err = hideCourse(domain.ErrModuleNotFound, s.editDraft(ctx, caller, ref.CourseID, func(repo *courserepo.Repository, draft domain.Version) error {
		cur, err := repo.Module(ctx, moduleID) // read again under the draft lock
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && cur.VersionID != draft.ID) {
			return domain.ErrModuleNotFound
		}
		if err != nil {
			return err
		}
		if in.Title != nil {
			if err := repo.RenameModule(ctx, moduleID, *in.Title); err != nil {
				return err
			}
		}
		if in.Position != nil {
			n, err := repo.CountModules(ctx, draft.ID)
			if err != nil {
				return err
			}
			if err := repo.MoveModule(ctx, cur.Module, clamp(*in.Position, n-1)); err != nil {
				return err
			}
		}
		updated, err := repo.Module(ctx, moduleID)
		out = updated.Module
		return err
	}))
	return out, err
}

// DeleteModule deletes a draft module and its lessons; their lesson keys end
// at the next publish.
func (s *Service) DeleteModule(ctx context.Context, caller Caller, moduleID uuid.UUID) error {
	ref, err := s.draftModule(ctx, moduleID)
	if err != nil {
		return err
	}
	return hideCourse(domain.ErrModuleNotFound, s.editDraft(ctx, caller, ref.CourseID, func(repo *courserepo.Repository, draft domain.Version) error {
		cur, err := repo.Module(ctx, moduleID)
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && cur.VersionID != draft.ID) {
			return domain.ErrModuleNotFound
		}
		if err != nil {
			return err
		}
		return repo.DeleteModule(ctx, cur.Module)
	}))
}

// NewLesson is POST /modules/{id}/lessons.
type NewLesson struct {
	Title       string
	ContentType domain.ContentType
	Content     json.RawMessage
	AssetKey    *string
	Position    int
}

// AddLesson adds a lesson to a draft module with a new lesson_key.
func (s *Service) AddLesson(ctx context.Context, caller Caller, moduleID uuid.UUID, in NewLesson) (domain.Lesson, error) {
	if err := validateLesson(in.Title, in.ContentType, in.Content); err != nil {
		return domain.Lesson{}, err
	}
	ref, err := s.draftModule(ctx, moduleID)
	if err != nil {
		return domain.Lesson{}, err
	}
	l := domain.Lesson{
		ID: uuid.Must(uuid.NewV7()), ModuleID: moduleID, LessonKey: uuid.Must(uuid.NewV7()),
		Title: strings.TrimSpace(in.Title), ContentType: in.ContentType, Content: in.Content, AssetKey: in.AssetKey,
	}
	err = hideCourse(domain.ErrModuleNotFound, s.editDraft(ctx, caller, ref.CourseID, func(repo *courserepo.Repository, draft domain.Version) error {
		cur, err := repo.Module(ctx, moduleID)
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && cur.VersionID != draft.ID) {
			return domain.ErrModuleNotFound
		}
		if err != nil {
			return err
		}
		if in.AssetKey != nil {
			if err := ValidateAssetKey(*in.AssetKey, ref.CourseID); err != nil {
				return err
			}
		}
		n, err := repo.CountLessons(ctx, moduleID)
		if err != nil {
			return err
		}
		if n >= domain.MaxLessonsPerModule {
			return domain.ErrTooManyLessons
		}
		l.VersionID, l.Position = draft.ID, clamp(in.Position, n)
		return repo.InsertLesson(ctx, l)
	}))
	return l, err
}

// LessonChange is PATCH /lessons/{id}: nil fields stay as they are. ModuleID
// moves the lesson to another module of the draft; its lesson_key stays.
type LessonChange struct {
	Title       *string
	ContentType *domain.ContentType
	Content     *json.RawMessage
	AssetKey    *string
	ClearAsset  bool
	ModuleID    *uuid.UUID
	Position    *int
}

// UpdateLesson edits or moves a draft lesson.
func (s *Service) UpdateLesson(ctx context.Context, caller Caller, lessonID uuid.UUID, in LessonChange) (domain.Lesson, error) {
	ref, err := s.draftLesson(ctx, lessonID)
	if err != nil {
		return domain.Lesson{}, err
	}
	var out domain.Lesson
	err = hideCourse(domain.ErrLessonNotFound, s.editDraft(ctx, caller, ref.CourseID, func(repo *courserepo.Repository, draft domain.Version) error {
		cur, err := repo.Lesson(ctx, lessonID)
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && cur.VersionID != draft.ID) {
			return domain.ErrLessonNotFound
		}
		if err != nil {
			return err
		}
		l := cur.Lesson
		if in.Title != nil {
			l.Title = strings.TrimSpace(*in.Title)
		}
		if in.ContentType != nil {
			l.ContentType = *in.ContentType
		}
		if in.Content != nil {
			l.Content = *in.Content
		}
		if in.ClearAsset {
			l.AssetKey = nil
		} else if in.AssetKey != nil {
			if err := ValidateAssetKey(*in.AssetKey, ref.CourseID); err != nil {
				return err
			}
			l.AssetKey = in.AssetKey
		}
		if err := validateLesson(l.Title, l.ContentType, l.Content); err != nil {
			return err
		}
		if err := repo.UpdateLessonFields(ctx, l); err != nil {
			return err
		}
		if in.ModuleID != nil || in.Position != nil {
			to := l.ModuleID
			if in.ModuleID != nil {
				target, err := repo.Module(ctx, *in.ModuleID)
				if errors.Is(err, courserepo.ErrNotFound) || (err == nil && target.VersionID != draft.ID) {
					return domain.ErrModuleNotFound
				}
				if err != nil {
					return err
				}
				to = target.ID
			}
			n, err := repo.CountLessons(ctx, to)
			if err != nil {
				return err
			}
			max := n // another module: append position
			if to == l.ModuleID {
				max = n - 1
			} else if n >= domain.MaxLessonsPerModule {
				return domain.ErrTooManyLessons
			}
			pos := max // module_id alone: the end of that module
			switch {
			case in.Position != nil:
				pos = clamp(*in.Position, max)
			case to == l.ModuleID:
				pos = l.Position // module_id naming its own module is not a move
			}
			if err := repo.MoveLesson(ctx, l, to, pos); err != nil {
				return err
			}
		}
		updated, err := repo.Lesson(ctx, lessonID)
		out = updated.Lesson
		return err
	}))
	return out, err
}

// DeleteLesson deletes a draft lesson; its key ends at the next publish.
func (s *Service) DeleteLesson(ctx context.Context, caller Caller, lessonID uuid.UUID) error {
	ref, err := s.draftLesson(ctx, lessonID)
	if err != nil {
		return err
	}
	return hideCourse(domain.ErrLessonNotFound, s.editDraft(ctx, caller, ref.CourseID, func(repo *courserepo.Repository, draft domain.Version) error {
		cur, err := repo.Lesson(ctx, lessonID)
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && cur.VersionID != draft.ID) {
			return domain.ErrLessonNotFound
		}
		if err != nil {
			return err
		}
		return repo.DeleteLesson(ctx, cur.Lesson)
	}))
}

// hideCourse answers a module or lesson route of someone else's course as a
// missing module or lesson, so the answer does not tell which ids exist.
func hideCourse(notFound, err error) error {
	if errors.Is(err, domain.ErrCourseNotFound) {
		return notFound
	}
	return err
}

// draftModule finds a module of some course's draft (a live module cannot be
// edited: it is a 404 here, like a module that does not exist).
func (s *Service) draftModule(ctx context.Context, id uuid.UUID) (courserepo.ModuleRef, error) {
	ref, err := s.repo.Module(ctx, id)
	if errors.Is(err, courserepo.ErrNotFound) || (err == nil && ref.Slot != domain.SlotDraft) {
		return courserepo.ModuleRef{}, domain.ErrModuleNotFound
	}
	return ref, unavailableIf(err)
}

func (s *Service) draftLesson(ctx context.Context, id uuid.UUID) (courserepo.LessonRef, error) {
	ref, err := s.repo.Lesson(ctx, id)
	if errors.Is(err, courserepo.ErrNotFound) || (err == nil && ref.Slot != domain.SlotDraft) {
		return courserepo.LessonRef{}, domain.ErrLessonNotFound
	}
	return ref, unavailableIf(err)
}

// validateTitle checks a module or lesson title: 1 to 200 bytes once trimmed,
// UTF-8 without NUL.
func validateTitle(title string) error {
	if !domain.ValidText(title) {
		return domain.ErrInvalidText
	}
	if t := strings.TrimSpace(title); t == "" || len(t) > 200 {
		return apperrors.ErrValidation.Wrap(errors.New("title must be 1 to 200 characters"))
	}
	return nil
}

func validateLesson(title string, t domain.ContentType, content json.RawMessage) error {
	if err := validateTitle(title); err != nil {
		return err
	}
	switch {
	case !t.Valid():
		return apperrors.ErrValidation.Wrap(errors.New("content_type must be video, text, pdf or link"))
	}
	return validateContent(content)
}

// AddPrerequisite is POST /courses/{id}/prerequisites: prereq must be completed
// before the caller's course. Refused (409) for a cycle, an archived course, or
// a pair that exists; a course the caller cannot see as a prerequisite (not
// published) is a 404. Both courses' advisory locks are taken shared, in id
// order, so an archive cannot interleave. Every prerequisite change first takes
// one exclusive lock on the whole graph: two concurrent additions (A needs B,
// B needs A, or a longer ring) could otherwise each miss the other's
// uncommitted edge.
func (s *Service) AddPrerequisite(ctx context.Context, caller Caller, courseID, prereqID uuid.UUID) error {
	if courseID == prereqID {
		return domain.ErrPrerequisiteCycle
	}
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if err := repo.TakePrerequisiteGraphLock(ctx); err != nil {
			return err
		}
		for _, id := range ordered(courseID, prereqID) {
			if err := repo.TakeCourseAdvisoryLock(ctx, id, false); err != nil {
				return err
			}
		}
		if _, err := s.owned(ctx, repo, caller, courseID, true); err != nil {
			return err
		}
		p, err := repo.Course(ctx, prereqID)
		if errors.Is(err, courserepo.ErrNotFound) || (err == nil && p.FirstPublishedAt == nil) {
			return domain.ErrCourseNotFound
		}
		if err != nil {
			return err
		}
		if p.Archived() {
			return domain.ErrPrerequisiteArch
		}
		cycle, err := repo.Requires(ctx, prereqID, courseID)
		if err != nil {
			return err
		}
		if cycle {
			return domain.ErrPrerequisiteCycle
		}
		if err := repo.AddPrerequisite(ctx, courseID, prereqID); errors.Is(err, courserepo.ErrConflict) {
			return domain.ErrPrerequisiteExists
		} else if err != nil {
			return err
		}
		return nil
	})
	return mapErr(err)
}

// RemovePrerequisite is DELETE /courses/{id}/prerequisites/{prerequisiteId}.
func (s *Service) RemovePrerequisite(ctx context.Context, caller Caller, courseID, prereqID uuid.UUID) error {
	err := s.repo.DB().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		repo := s.repo.WithTx(tx)
		if _, err := s.owned(ctx, repo, caller, courseID, true); err != nil {
			return err
		}
		if err := repo.RemovePrerequisite(ctx, courseID, prereqID); errors.Is(err, courserepo.ErrNotFound) {
			return domain.ErrCourseNotFound
		} else if err != nil {
			return err
		}
		return nil
	})
	return mapErr(err)
}

// ordered returns a and b smallest first (one lock order everywhere).
func ordered(a, b uuid.UUID) []uuid.UUID {
	if strings.Compare(a.String(), b.String()) > 0 {
		return []uuid.UUID{b, a}
	}
	return []uuid.UUID{a, b}
}
