package course

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm/clause"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// CacheKeyState is what Postgres says about one course-detail key.
type CacheKeyState struct {
	Known           bool // the course exists
	Archived        bool
	PublishedNumber int  // version_number of the published version; 0 when none
	KeyPublishing   bool // the key's version is `publishing` (an in-flight publish warmed it)
}

// --- queries -----------------------------------------------------------------

// IndexDrift is one published course whose search index row needs rewriting.
type IndexDrift struct {
	CourseID uuid.UUID
	Missing  bool // no row at all, as opposed to a row that differs
}

// GetCourseForShare loads the course row under a FOR SHARE lock: it waits for
// a promotion or an enrollment that holds FOR UPDATE and excludes them until
// the transaction ends, while two repairs never block each other. It must be
// called on a transaction-scoped repository (WithTx).
func (r *Repository) GetCourseForShare(ctx context.Context, id uuid.UUID) (*domain.Course, error) {
	var c domain.Course
	err := r.db.WithContext(ctx).Clauses(clause.Locking{Strength: "SHARE"}).Where("id = ?", id).First(&c).Error
	if err != nil {
		return nil, wrapNotFound(err)
	}
	return &c, nil
}

// ListOrphanIndexRows returns up to limit courses that have a search index row
// but no published version, or are archived. (Deleted courses cannot appear:
// the row's foreign key cascades.)
func (r *Repository) ListOrphanIndexRows(ctx context.Context, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.db.WithContext(ctx).Raw(`
		SELECT i.course_id FROM course_search_index i
		JOIN courses c ON c.id = i.course_id
		WHERE c.published_version_id IS NULL OR c.archived_at IS NOT NULL
		ORDER BY i.course_id LIMIT ?`, limit).Scan(&ids).Error
	return ids, err
}

// DeleteSearchIndexRow deletes one course's row and reports how many it deleted.
func (r *Repository) DeleteSearchIndexRow(ctx context.Context, courseID uuid.UUID) (int64, error) {
	res := r.db.WithContext(ctx).Exec(`DELETE FROM course_search_index WHERE course_id = ?`, courseID)
	return res.RowsAffected, res.Error
}

// ListSearchIndexDrift returns up to limit published, unarchived courses (or
// just courseID) whose row is missing or differs from the published version.
// It compares what UpsertSearchIndex writes from the version row, except
// enrollment_count (see RepairDerivedData). search_vector is recomputed in SQL
// the same way UpsertSearchIndex builds it.
func (r *Repository) ListSearchIndexDrift(ctx context.Context, courseID *uuid.UUID, limit int) ([]IndexDrift, error) {
	q := `
		SELECT c.id AS course_id, i.course_id IS NULL AS missing
		FROM courses c
		JOIN course_versions v ON v.id = c.published_version_id
		LEFT JOIN instructor_mirror im ON im.user_id = c.instructor_id
		LEFT JOIN course_search_index i ON i.course_id = c.id
		WHERE c.archived_at IS NULL AND (
			i.course_id IS NULL
			OR i.version_id <> v.id
			OR i.title <> v.title
			OR i.description <> v.description
			OR i.instructor_name <> COALESCE(im.full_name, '')
			OR i.category IS DISTINCT FROM v.category
			OR i.level IS DISTINCT FROM v.level
			OR i.tags IS DISTINCT FROM v.tags
			OR i.search_vector IS DISTINCT FROM
				(setweight(to_tsvector('english', v.title), 'A') || setweight(to_tsvector('english', v.description), 'B')))`
	args := []any{}
	if courseID != nil {
		q += ` AND c.id = ?`
		args = append(args, *courseID)
	}
	q += ` ORDER BY c.id LIMIT ?`
	args = append(args, limit)
	var out []IndexDrift
	err := r.db.WithContext(ctx).Raw(q, args...).Scan(&out).Error
	return out, err
}

// ListPublishedCourseIDsAfter pages through published, unarchived courses by id.
func (r *Repository) ListPublishedCourseIDsAfter(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.db.WithContext(ctx).Raw(`
		SELECT id FROM courses
		WHERE published_version_id IS NOT NULL AND archived_at IS NULL AND id > ?
		ORDER BY id LIMIT ?`, after, limit).Scan(&ids).Error
	return ids, err
}

// CacheKeyState reads, in one statement, what decides whether a course-detail
// key for (courseID, versionNumber) may be evicted.
func (r *Repository) CacheKeyState(ctx context.Context, courseID uuid.UUID, versionNumber int) (CacheKeyState, error) {
	var rows []struct {
		Archived        bool
		PublishedNumber int
		KeyPublishing   bool
	}
	err := r.db.WithContext(ctx).Raw(`
		SELECT c.archived_at IS NOT NULL AS archived,
		       COALESCE(pv.version_number, 0) AS published_number,
		       EXISTS (SELECT 1 FROM course_versions v
		               WHERE v.course_id = c.id AND v.version_number = ? AND v.state = 'publishing') AS key_publishing
		FROM courses c
		LEFT JOIN course_versions pv ON pv.id = c.published_version_id
		WHERE c.id = ?`, versionNumber, courseID).Scan(&rows).Error
	if err != nil || len(rows) == 0 {
		return CacheKeyState{}, err
	}
	return CacheKeyState{Known: true, Archived: rows[0].Archived, PublishedNumber: rows[0].PublishedNumber, KeyPublishing: rows[0].KeyPublishing}, nil
}
