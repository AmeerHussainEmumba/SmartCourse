//go:build integration

// What this file checks, beyond the list/search/outline tests: search pages
// by rank without repeats, the outline cache serves a second read and the
// outline is the same with or without it, and a failed database call of any
// public read is a 503 (never a 404 or an empty page).
package catalogue_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	cataloguerepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/catalogue"
	cataloguesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/catalogue"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

func TestSearch_PagesByRankWithoutRepeats(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := cataloguesvc.NewService(env.DB)
	want := map[uuid.UUID]bool{}
	for i := range 5 {
		c, _ := coursetest.Course(t, env.DB, uuid.New(), fmt.Sprintf("Rust Systems %d", i))
		coursetest.GoLive(t, env.DB, c.ID)
		want[c.ID] = true
	}
	seen := map[uuid.UUID]bool{}
	var after *cataloguerepo.SearchCursor
	pages := 0
	for range 10 {
		p, err := svc.Search(ctx, "rust systems", cataloguerepo.Filter{Limit: 2}, after)
		require.NoError(t, err)
		pages++
		for _, c := range p.Cards {
			require.False(t, seen[c.CourseID], "a card appears on one page only")
			seen[c.CourseID] = true
		}
		if p.Next == nil {
			break
		}
		cur := p.Next.(cataloguerepo.SearchCursor)
		after = &cur
	}
	require.Equal(t, want, seen)
	require.Equal(t, 3, pages, "2 + 2 + 1")

	_, err := svc.Search(ctx, string(make([]byte, 201)), cataloguerepo.Filter{Limit: 2}, nil)
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, http.StatusBadRequest, ae.HTTPStatus)
}

func TestOutline_ThroughTheCache(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	c, l := coursetest.Course(t, env.DB, uuid.New(), "Cached")
	coursetest.GoLive(t, env.DB, c.ID)
	cached := cataloguesvc.NewService(env.DB).WithCache(env.RDB)
	plain := cataloguesvc.NewService(env.DB)

	first, err := cached.Outline(ctx, c.Slug, cataloguesvc.Viewer{})
	require.NoError(t, err)
	keys, err := env.RDB.Keys(ctx, "*").Result()
	require.NoError(t, err)
	require.NotEmpty(t, keys, "the live outline was cached")
	second, err := cached.Outline(ctx, c.Slug, cataloguesvc.Viewer{UserID: &c.InstructorID})
	require.NoError(t, err)
	uncached, err := plain.Outline(ctx, c.Slug, cataloguesvc.Viewer{})
	require.NoError(t, err)
	require.Equal(t, uncached.Outline.Modules[0].Lessons[0].LessonKey, second.Outline.Modules[0].Lessons[0].LessonKey)
	require.Equal(t, l.LessonKey, first.Outline.Modules[0].Lessons[0].LessonKey)
	require.Nil(t, first.Outline.Modules[0].Lessons[0].Content, "a visitor gets no content")
	require.True(t, second.WithContent, "the owner gets the content, from the cache too")
	require.NotNil(t, second.Outline.Modules[0].Lessons[0].Content)
}

func TestFaults_PublicReadsAre503(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	c, _ := coursetest.Course(t, env.DB, uuid.New(), "Go Faults")
	coursetest.GoLive(t, env.DB, c.ID)
	student := uuid.New()
	coursetest.Enroll(t, env.DB, c.ID, student)
	fdb, faults := coursetest.Faulty(t, env.DB)
	svc := cataloguesvc.NewService(fdb)
	is503 := func(n int, err error) {
		ae, ok := apperrors.As(err)
		require.Truef(t, ok && ae.HTTPStatus == http.StatusServiceUnavailable, "call %d: %v", n, err)
	}
	for name, op := range map[string]func() error{
		"list":    func() error { _, err := svc.List(ctx, cataloguerepo.Filter{Limit: 5}, nil); return err },
		"search":  func() error { _, err := svc.Search(ctx, "faults", cataloguerepo.Filter{Limit: 5}, nil); return err },
		"outline": func() error { _, err := svc.Outline(ctx, c.Slug, cataloguesvc.Viewer{UserID: &student}); return err },
	} {
		t.Run(name, func(t *testing.T) {
			runs, err := faults.Sweep(t, op, is503)
			require.NoError(t, err)
			require.Positive(t, runs)
		})
	}
}
