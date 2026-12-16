package course

import (
	"context"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// --- modules & lessons ---------------------------------------------------

func (r *Repository) CreateModule(ctx context.Context, m *domain.Module) error {
	return r.db.WithContext(ctx).Create(m).Error
}

func (r *Repository) GetModuleByID(ctx context.Context, id uuid.UUID) (*domain.Module, error) {
	var m domain.Module
	err := r.db.WithContext(ctx).Where("id = ?", id).First(&m).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &m, nil
}

func (r *Repository) UpdateModule(ctx context.Context, id uuid.UUID, title string) error {
	return r.db.WithContext(ctx).Model(&domain.Module{}).Where("id = ?", id).Update("title", title).Error
}

func (r *Repository) DeleteModule(ctx context.Context, id uuid.UUID) error {
	return r.db.WithContext(ctx).Where("id = ?", id).Delete(&domain.Module{}).Error
}

func (r *Repository) ListModules(ctx context.Context, versionID uuid.UUID) ([]domain.Module, error) {
	var mods []domain.Module
	err := r.db.WithContext(ctx).Where("course_version_id = ?", versionID).Order("position").Find(&mods).Error
	return mods, err
}

func (r *Repository) CreateLesson(ctx context.Context, l *domain.Lesson) error {
	return r.db.WithContext(ctx).Create(l).Error
}

func (r *Repository) GetLessonByID(ctx context.Context, id uuid.UUID) (*domain.Lesson, error) {
	var l domain.Lesson
	err := r.db.WithContext(ctx).Where("id = ?", id).First(&l).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &l, nil
}

func (r *Repository) UpdateLesson(ctx context.Context, id uuid.UUID, title, contentType string, content []byte, durationS int) error {
	return r.db.WithContext(ctx).Model(&domain.Lesson{}).Where("id = ?", id).
		Updates(map[string]any{
			"title": title, "content_type": contentType, "content": content, "duration_s": durationS,
		}).Error
}

func (r *Repository) DeleteLesson(ctx context.Context, id uuid.UUID) error {
	return r.db.WithContext(ctx).Where("id = ?", id).Delete(&domain.Lesson{}).Error
}

func (r *Repository) ListLessons(ctx context.Context, moduleID uuid.UUID) ([]domain.Lesson, error) {
	var lessons []domain.Lesson
	err := r.db.WithContext(ctx).Where("module_id = ?", moduleID).Order("position").Find(&lessons).Error
	return lessons, err
}
