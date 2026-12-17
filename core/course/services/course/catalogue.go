package course

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/mappers"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

// --- catalogue & detail ----------------------------------------------------

func (s *Service) ListCatalogue(ctx context.Context, limit int, cursor, category, level, search string) (*apiv1.CatalogueResponse, error) {
	if err := rejectNUL(cursor, category, level, search); err != nil {
		return nil, err
	}
	var afterCreatedAt *time.Time
	var afterID *uuid.UUID
	if cursor != "" {
		c, err := httpx.DecodeCursor(cursor)
		if err != nil {
			return nil, apperrors.ErrValidation.Wrap(err)
		}
		id, err := uuid.Parse(c.ID)
		if err != nil {
			return nil, apperrors.ErrValidation.Wrap(err)
		}
		afterCreatedAt = &c.CreatedAt
		afterID = &id
	}

	filter := courserepo.CatalogueFilter{Search: search}
	if category != "" {
		filter.Category = &category
	}
	if level != "" {
		filter.Level = &level
	}

	rows, err := s.repo.ListCatalogue(ctx, limit+1, afterCreatedAt, afterID, filter)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	resp := &apiv1.CatalogueResponse{}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	for _, row := range rows {
		resp.Items = append(resp.Items, apiv1.CatalogueCardResponse{
			CourseID: row.CourseID.String(), Slug: row.Slug, Title: row.Title,
			InstructorName: row.InstructorName, Category: row.Category, Level: row.Level,
			EnrollmentCount: row.EnrollmentCount,
		})
	}
	if hasMore && len(rows) > 0 {
		last := rows[len(rows)-1]
		next, err := httpx.EncodeCursor(httpx.Cursor{CreatedAt: last.CreatedAt, ID: last.CourseID.String()})
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		resp.NextCursor = &next
	}
	return resp, nil
}

// GetPublishedDetail loads a course's currently published version, its
// modules, and their lessons by slug — the "course detail" read (RFC
// §5.5). Progress is deliberately NOT joined here: that join happens in
// core/course/progress against this same published version, keeping this
// method usable by both authenticated and (future) anonymous callers.
//
// Read-through cache (ADR-0025, pulled forward from M3): WarmCache already
// writes this exact payload to Redis on every publish, keyed by version
// number, so a hit here skips the module/lesson reads below entirely. A
// miss falls through to Postgres and fills the cache itself — not just
// relying on WarmCache — so a cold key (eviction, or a read landing before
// WarmCache's activity finishes) still gets a correct answer, just a
// slower one.
func (s *Service) GetPublishedDetail(ctx context.Context, slug string) (*apiv1.CourseDetailResponse, error) {
	if strings.ContainsRune(slug, 0) {
		return nil, apperrors.ErrNotFound // no slug can contain NUL
	}
	c, err := s.repo.GetCourseBySlug(ctx, slug)
	if errors.Is(err, courserepo.ErrNotFound) {
		return nil, apperrors.ErrNotFound
	}
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	if c.PublishedVersionID == nil || c.ArchivedAt != nil {
		return nil, apperrors.ErrNotFound
	}

	v, err := s.repo.GetVersionByID(ctx, *c.PublishedVersionID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	key := cacheKeyForVersion(c.ID, v.VersionNumber)
	if cached, err := s.rdb.Get(ctx, key).Bytes(); err == nil {
		var resp apiv1.CourseDetailResponse
		if json.Unmarshal(cached, &resp) == nil {
			// enrollment_count/enrollment_limit change on every
			// enrollment and are not version data: never serve the
			// cached copy of them (F-20). c was read live above.
			resp.Course = mappers.ToCourseResponse(c)
			return &resp, nil
		}
	}

	resp, err := s.loadDetail(ctx, c, v)
	if err != nil {
		return nil, err
	}
	if respJSON, err := json.Marshal(resp); err == nil {
		_ = s.rdb.Set(ctx, key, respJSON, cacheTTL).Err() // best-effort fill-on-miss; a Redis error here must not fail a read Postgres already answered correctly
	}
	return resp, nil
}

// loadDetail is GetPublishedDetail and BuildOutline's shared read: both
// assemble the identical Course/Version/Modules/Lessons shape, one against
// the published version, the other against the draft mid-publish — the
// query shape (RFC §13.2's N+1 discipline) shouldn't exist twice just
// because the caller differs.
func (s *Service) loadDetail(ctx context.Context, c *domain.Course, v *domain.CourseVersion) (*apiv1.CourseDetailResponse, error) {
	mods, err := s.repo.ListModules(ctx, v.ID)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}

	resp := &apiv1.CourseDetailResponse{Course: mappers.ToCourseResponse(c), Version: mappers.ToVersionResponse(v)}
	for _, m := range mods {
		lessons, err := s.repo.ListLessons(ctx, m.ID)
		if err != nil {
			return nil, apperrors.ErrInternal.Wrap(err)
		}
		mwl := apiv1.ModuleWithLessons{ModuleResponse: mappers.ToModuleResponse(&m)}
		for _, l := range lessons {
			var content map[string]any
			_ = json.Unmarshal(l.Content, &content)
			mwl.Lessons = append(mwl.Lessons, apiv1.LessonResponse{
				ID: l.ID.String(), LessonKey: l.LessonKey.String(), Position: l.Position, Title: l.Title,
				ContentType: l.ContentType, Content: content, DurationS: l.DurationS,
			})
		}
		resp.Modules = append(resp.Modules, mwl)
	}
	return resp, nil
}

// SearchCourses backs GET /courses/search (RFC §7.4's IndexSearch, read
// side) — ranked full-text search over course_search_index, distinct from
// ListCatalogue's plain ILIKE substring filter.
func (s *Service) SearchCourses(ctx context.Context, query string, limit int) ([]apiv1.SearchResultResponse, error) {
	if err := rejectNUL(query); err != nil {
		return nil, err
	}
	rows, err := s.repo.SearchCourses(ctx, query, limit)
	if err != nil {
		return nil, apperrors.ErrInternal.Wrap(err)
	}
	out := make([]apiv1.SearchResultResponse, 0, len(rows))
	for _, row := range rows {
		out = append(out, apiv1.SearchResultResponse{
			CourseID: row.CourseID.String(), Slug: row.Slug, Title: row.Title,
			InstructorName: row.InstructorName, Category: row.Category, Level: row.Level,
			EnrollmentCount: row.EnrollmentCount,
		})
	}
	return out, nil
}
