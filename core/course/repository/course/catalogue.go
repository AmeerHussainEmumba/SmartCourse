package course

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
)

// UpsertSearchIndex is IndexSearch's write (RFC §7.4, pulled forward from
// M3 per ADR-0025) — one row per course, replaced wholesale on every
// publish rather than diffed, since a full republish already recomputes
// every field BuildOutline collected. search_vector is built here, in SQL,
// not in Go: to_tsvector needs Postgres's text search configuration, and
// building it application-side would mean shipping that logic twice.
// Title is weighted 'A' (ranks above a description match) — RFC §21's D11
// defers final relevance tuning, so this is a reasonable starting weight,
// not a tuned one.
func (r *Repository) UpsertSearchIndex(ctx context.Context, o *publishflow.PublishOutline) error {
	tags := o.Tags
	if tags == nil {
		tags = []string{}
	}
	return r.db.WithContext(ctx).Exec(`
		INSERT INTO course_search_index
			(course_id, version_id, title, description, instructor_name, category, level, tags, enrollment_count, search_vector, indexed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?,
			setweight(to_tsvector('english', ?), 'A') || setweight(to_tsvector('english', ?), 'B'), now())
		ON CONFLICT (course_id) DO UPDATE SET
			version_id = EXCLUDED.version_id, title = EXCLUDED.title, description = EXCLUDED.description,
			instructor_name = EXCLUDED.instructor_name, category = EXCLUDED.category, level = EXCLUDED.level,
			tags = EXCLUDED.tags, enrollment_count = EXCLUDED.enrollment_count,
			search_vector = EXCLUDED.search_vector, indexed_at = EXCLUDED.indexed_at
		-- Never replace the row serving the live version with a version that
		-- is not promoted yet (F-08, ADR-0010): PromoteAndPublish re-runs
		-- this upsert inside the promotion transaction.
		WHERE NOT EXISTS (
			SELECT 1 FROM courses c WHERE c.id = EXCLUDED.course_id
			AND c.published_version_id IS NOT NULL AND c.published_version_id <> EXCLUDED.version_id)
	`, o.CourseID, o.VersionID, o.Title, o.Description, o.InstructorName, o.Category, o.Level,
		pq.StringArray(tags), o.EnrollmentCount, o.Title, o.Description).Error
}

// DeleteSearchIndexForVersion removes the course's search-index row when it is
// the row of versionID and versionID is not the course's promoted version. It is
// what CleanupFailedPublish uses: a row for a version that never went live is
// invisible to search (SearchCourses joins on the promoted version) but is
// still a leftover. Reports whether a row was removed.
func (r *Repository) DeleteSearchIndexForVersion(ctx context.Context, courseID, versionID uuid.UUID) (bool, error) {
	res := r.db.WithContext(ctx).Exec(`
		DELETE FROM course_search_index
		WHERE course_id = ? AND version_id = ?
		AND NOT EXISTS (SELECT 1 FROM courses c WHERE c.id = ? AND c.published_version_id = ?)`,
		courseID, versionID, courseID, versionID)
	return res.RowsAffected > 0, res.Error
}

// SearchRow is SearchCourses' result row.
type SearchRow struct {
	CourseID        uuid.UUID
	Slug            string
	Title           string
	InstructorName  string
	Category        *string
	Level           *string
	EnrollmentCount int
}

// SearchCourses ranks by full-text relevance first, enrollment count as a
// tiebreaker — a real ranking, not just a filter, which is the difference
// between this and ListCatalogue's plain ILIKE search (RFC §21's D11:
// relevance weighting itself is still provisional, tuned later against
// real query logs). Joined against courses for the slug a search result
// actually needs to link to; course_search_index itself doesn't carry it.
func (r *Repository) SearchCourses(ctx context.Context, query string, limit int) ([]SearchRow, error) {
	rows, err := r.db.WithContext(ctx).Raw(`
		SELECT c.id, c.slug, csi.title, csi.instructor_name, csi.category, csi.level, c.enrollment_count
		FROM course_search_index csi
		JOIN courses c ON c.id = csi.course_id AND c.published_version_id = csi.version_id
		WHERE csi.search_vector @@ plainto_tsquery('english', ?) AND c.archived_at IS NULL
		ORDER BY ts_rank(csi.search_vector, plainto_tsquery('english', ?)) DESC, c.enrollment_count DESC
		LIMIT ?
	`, query, query, limit).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []SearchRow
	for rows.Next() {
		var row SearchRow
		if err := rows.Scan(&row.CourseID, &row.Slug, &row.Title, &row.InstructorName, &row.Category, &row.Level, &row.EnrollmentCount); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// --- catalogue (keyset pagination, RFC §13.2) -------------------------------

type CatalogueRow struct {
	CourseID        uuid.UUID
	Slug            string
	Title           string
	InstructorName  string
	Category        *string
	Level           *string
	EnrollmentCount int
	CreatedAt       time.Time
}

// CatalogueFilter narrows ListCatalogue — every field is optional (zero
// value means "don't filter on this"). Search matches course_versions.title
// only; filtering by instructor name would need a second ILIKE against
// instructor_mirror.full_name, deliberately left out until a real need
// for it shows up.
type CatalogueFilter struct {
	Category *string
	Level    *string
	Search   string
}

// ListCatalogue returns published, non-archived courses ordered newest
// first, joined against the instructor's mirrored name in one query (RFC
// §13.2 — "no N+1"). LEFT JOIN, not JOIN: instructor_mirror is populated
// asynchronously from identity's events (consumer.go), so a course
// created in the same instant as its instructor's very first request
// could theoretically outrace the mirror — COALESCE falls back to an
// empty string rather than silently dropping the course from the
// catalogue over a timing gap that closes itself within one relay poll
// interval. Keyset, never OFFSET: afterCreatedAt/afterID identify the
// last row of the previous page; a nil afterID means "first page."
// filter's conditions are appended before the keyset condition, so args
// stay in the same order they appear in the query string regardless of
// which filters are set.
func (r *Repository) ListCatalogue(ctx context.Context, limit int, afterCreatedAt *time.Time, afterID *uuid.UUID, filter CatalogueFilter) ([]CatalogueRow, error) {
	q := `
		SELECT c.id, c.slug, cv.title, COALESCE(im.full_name, ''), cv.category, cv.level, c.enrollment_count, c.created_at
		FROM courses c
		JOIN course_versions cv ON cv.id = c.published_version_id
		LEFT JOIN instructor_mirror im ON im.user_id = c.instructor_id
		WHERE c.published_version_id IS NOT NULL AND c.archived_at IS NULL`
	args := []any{}
	if filter.Category != nil {
		q += ` AND cv.category = ?`
		args = append(args, *filter.Category)
	}
	if filter.Level != nil {
		q += ` AND cv.level = ?`
		args = append(args, *filter.Level)
	}
	if filter.Search != "" {
		q += ` AND cv.title ILIKE ? ESCAPE '\'`
		args = append(args, "%"+escapeLike(filter.Search)+"%")
	}
	if afterID != nil && afterCreatedAt != nil {
		q += ` AND (c.created_at, c.id) < (?, ?)`
		args = append(args, *afterCreatedAt, *afterID)
	}
	q += ` ORDER BY c.created_at DESC, c.id DESC LIMIT ?`
	args = append(args, limit)

	rows, err := r.db.WithContext(ctx).Raw(q, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []CatalogueRow
	for rows.Next() {
		var row CatalogueRow
		if err := rows.Scan(&row.CourseID, &row.Slug, &row.Title, &row.InstructorName, &row.Category, &row.Level, &row.EnrollmentCount, &row.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// escapeLike escapes LIKE/ILIKE metacharacters so user input matches
// literally (Postgres' default escape character is backslash).
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}
