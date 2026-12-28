//go:build integration

package catalogue_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	cataloguerepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/catalogue"
	cataloguesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/catalogue"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Only live, unarchived courses are listed, newest first, page by page, with
// the instructor's name and seat counts.
func TestList_VisibleOnlyKeysetPagesAndSeats(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := cataloguesvc.NewService(env.DB)
	teacher := uuid.New()
	coursetest.Name(t, env.DB, teacher, "Ada")

	var live []uuid.UUID
	for _, title := range []string{"One", "Two", "Three"} {
		c, _ := coursetest.Course(t, env.DB, teacher, title)
		coursetest.GoLive(t, env.DB, c.ID)
		live = append(live, c.ID)
	}
	coursetest.Course(t, env.DB, teacher, "Draft only")
	archived, _ := coursetest.Course(t, env.DB, teacher, "Archived")
	coursetest.GoLive(t, env.DB, archived.ID)
	require.NoError(t, env.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, archived.ID).Error)

	limit := 1
	require.NoError(t, env.DB.Exec(`UPDATE courses SET enrollment_limit = ? WHERE id = ?`, limit, live[2]).Error)
	coursetest.Enroll(t, env.DB, live[2], uuid.New())

	var seen []uuid.UUID
	var after *cataloguerepo.ListCursor
	for i := 0; i < 5; i++ {
		p, err := svc.List(ctx, cataloguerepo.Filter{Limit: 2}, after)
		require.NoError(t, err)
		for _, c := range p.Cards {
			seen = append(seen, c.CourseID)
			require.Equal(t, "Ada", c.InstructorName)
			if c.CourseID == live[2] {
				require.Equal(t, 1, c.ActiveSeats)
				require.True(t, c.Full())
			}
		}
		if p.Next == nil {
			break
		}
		cur := p.Next.(cataloguerepo.ListCursor)
		after = &cur
	}
	require.Equal(t, []uuid.UUID{live[2], live[1], live[0]}, seen, "newest first, nothing hidden shows")

	med := coursetest.Medical
	require.NoError(t, env.DB.Exec(`UPDATE courses SET category_id = ? WHERE id = ?`, med, live[0]).Error)
	p, err := svc.List(ctx, cataloguerepo.Filter{Limit: 10, CategoryID: &med}, nil)
	require.NoError(t, err)
	require.Len(t, p.Cards, 1)
	adv := domain.LevelAdvanced
	p, err = svc.List(ctx, cataloguerepo.Filter{Limit: 10, Level: &adv}, nil)
	require.NoError(t, err)
	require.Empty(t, p.Cards)
}

func TestSearch_MatchesTitlesAndTypos(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := cataloguesvc.NewService(env.DB)
	teacher := uuid.New()
	for _, title := range []string{"Kubernetes Basics", "Watercolour Painting"} {
		c, _ := coursetest.Course(t, env.DB, teacher, title)
		coursetest.GoLive(t, env.DB, c.ID)
	}
	for q, want := range map[string]string{"kubernetes": "Kubernetes Basics", "watercolor": "Watercolour Painting", "kubernets": "Kubernetes Basics"} {
		p, err := svc.Search(ctx, q, cataloguerepo.Filter{Limit: 10}, nil)
		require.NoError(t, err)
		require.NotEmpty(t, p.Cards, q)
		require.Equal(t, want, p.Cards[0].Title, q)
	}
	_, err := svc.Search(ctx, "   ", cataloguerepo.Filter{Limit: 10}, nil)
	require.Error(t, err)
}

// Visitors and strangers get the outline without content; the owner, admins
// and enrolled students get it with content.
func TestOutline_ContentOnlyForThoseWhoMayRead(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := cataloguesvc.NewService(env.DB)
	owner, student, stranger, withdrawn := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	c, lesson := coursetest.Course(t, env.DB, owner, "Gated")
	key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".pdf"
	require.NoError(t, env.DB.Exec(`UPDATE lessons SET asset_key = ? WHERE id = ?`, key, lesson.ID).Error)
	_, err := svc.Outline(ctx, c.Slug, cataloguesvc.Viewer{})
	require.ErrorIs(t, err, domain.ErrCourseNotFound, "not live yet")
	coursetest.GoLive(t, env.DB, c.ID)
	coursetest.Enroll(t, env.DB, c.ID, student)
	gone := coursetest.Enroll(t, env.DB, c.ID, withdrawn)
	require.NoError(t, env.DB.Exec(`UPDATE enrollments SET withdrawn_at = now() WHERE id = ?`, gone).Error)

	for name, tc := range map[string]struct {
		v    cataloguesvc.Viewer
		want bool
	}{
		"visitor":  {cataloguesvc.Viewer{}, false},
		"stranger": {cataloguesvc.Viewer{UserID: &stranger}, false},
		// A withdrawn student is a stranger again.
		"withdrawn": {cataloguesvc.Viewer{UserID: &withdrawn}, false},
		"student":   {cataloguesvc.Viewer{UserID: &student}, true},
		"owner":     {cataloguesvc.Viewer{UserID: &owner}, true},
		"admin":     {cataloguesvc.Viewer{UserID: &stranger, Admin: true}, true},
	} {
		d, err := svc.Outline(ctx, c.Slug, tc.v)
		require.NoError(t, err, name)
		require.Equal(t, tc.want, d.WithContent, name)
		l := d.Outline.Modules[0].Lessons[0]
		require.Equal(t, tc.want, l.Content != nil, name)
		require.Equal(t, tc.want, l.AssetKey != nil, name+": the asset key is gated with the content")
	}
	_, err = svc.Outline(ctx, "nope", cataloguesvc.Viewer{})
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
}

// Review fix (PR #62, B1): a NUL or bytes that are not UTF-8 in a public query
// are a 400 (search) or a 404 (slug), never a 503.
func TestPublicReads_BadTextIsRefusedNotUnavailable(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := cataloguesvc.NewService(env.DB)
	for _, bad := range []string{"go\x00lang", "go\xfflang"} {
		_, err := svc.Search(ctx, bad, cataloguerepo.Filter{Limit: 10}, nil)
		ae, ok := apperrors.As(err)
		require.True(t, ok, err)
		require.Equal(t, 400, ae.HTTPStatus, err)
		_, err = svc.Outline(ctx, bad, cataloguesvc.Viewer{})
		require.ErrorIs(t, err, domain.ErrCourseNotFound)
	}
}
