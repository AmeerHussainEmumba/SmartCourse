package course

import (
	"context"

	"github.com/google/uuid"
	"github.com/lib/pq"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// --- versions ----------------------------------------------------------------

func (r *Repository) CreateVersion(ctx context.Context, v *domain.CourseVersion) error {
	return r.db.WithContext(ctx).Create(v).Error
}

// NextVersionNumber is one more than the highest version number the course has.
// Call it under the course row lock (GetCourseForUpdate) so two callers cannot
// pick the same number.
func (r *Repository) NextVersionNumber(ctx context.Context, courseID uuid.UUID) (int, error) {
	var n int
	err := r.db.WithContext(ctx).Raw(`SELECT COALESCE(max(version_number), 0) + 1 FROM course_versions WHERE course_id = ?`, courseID).Row().Scan(&n)
	return n, err
}

// CopyContentTree copies every module and lesson of version src into version
// dst with new row ids and the SAME module_key and lesson_key (ADR-0011:
// progress joins on lesson_key, never on id). The lessons are matched to their
// new module through module_key, which is unique within a version.
func (r *Repository) CopyContentTree(ctx context.Context, src, dst uuid.UUID) error {
	if err := r.db.WithContext(ctx).Exec(`
		INSERT INTO modules (id, course_version_id, module_key, position, title)
		SELECT gen_random_uuid(), ?, module_key, position, title FROM modules WHERE course_version_id = ?`,
		dst, src).Error; err != nil {
		return err
	}
	return r.db.WithContext(ctx).Exec(`
		INSERT INTO lessons (id, module_id, lesson_key, position, title, content_type, content, asset_key, duration_s)
		SELECT gen_random_uuid(), nm.id, l.lesson_key, l.position, l.title, l.content_type, l.content, l.asset_key, l.duration_s
		FROM lessons l
		JOIN modules om ON om.id = l.module_id AND om.course_version_id = ?
		JOIN modules nm ON nm.course_version_id = ? AND nm.module_key = om.module_key`,
		src, dst).Error
}

func (r *Repository) GetVersionByID(ctx context.Context, id uuid.UUID) (*domain.CourseVersion, error) {
	var v domain.CourseVersion
	err := r.db.WithContext(ctx).Where("id = ?", id).First(&v).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &v, nil
}

func (r *Repository) UpdateVersionState(ctx context.Context, id uuid.UUID, state domain.VersionState, publishErr *string) error {
	return r.db.WithContext(ctx).Model(&domain.CourseVersion{}).Where("id = ?", id).
		Updates(map[string]any{"state": state, "publish_error": publishErr}).Error
}

// FailVersion moves a version to publish_failed with its error, and reports
// whether it did: a version already in publish_failed is left as is, so a
// repeated call (a retried activity) changes nothing and the caller emits
// course.publish_failed once per transition.
func (r *Repository) FailVersion(ctx context.Context, id uuid.UUID, reason string) (bool, error) {
	res := r.db.WithContext(ctx).Exec(`
		UPDATE course_versions SET state = 'publish_failed', publish_error = ?
		WHERE id = ? AND state <> 'publish_failed'`, reason, id)
	return res.RowsAffected > 0, res.Error
}

func (r *Repository) UpdateVersionMetadata(ctx context.Context, id uuid.UUID, title, description string, category, level *string, tags []string) error {
	if tags == nil {
		tags = []string{}
	}
	return r.db.WithContext(ctx).Model(&domain.CourseVersion{}).Where("id = ?", id).
		Updates(map[string]any{
			"title": title, "description": description,
			"category": category, "level": level, "tags": pq.StringArray(tags),
		}).Error
}

// RecomputeVersionTotals keeps total_lessons/total_duration_s in sync after
// a module/lesson edit — a small denormalisation that keeps catalogue and
// detail reads from having to aggregate the content tree on every request.
func (r *Repository) RecomputeVersionTotals(ctx context.Context, versionID uuid.UUID) error {
	return r.db.WithContext(ctx).Exec(`
		UPDATE course_versions SET
			total_lessons = (SELECT count(*) FROM lessons l JOIN modules m ON m.id = l.module_id WHERE m.course_version_id = ?),
			total_duration_s = (SELECT coalesce(sum(l.duration_s), 0) FROM lessons l JOIN modules m ON m.id = l.module_id WHERE m.course_version_id = ?)
		WHERE id = ?`, versionID, versionID, versionID).Error
}
