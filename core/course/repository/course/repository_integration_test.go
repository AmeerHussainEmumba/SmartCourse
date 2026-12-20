//go:build integration

package course_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
)

// What this file checks: the reads no service flow reaches today (by slug, the
// database clock) and that every read reports a database error rather than
// "not found".
func TestRepository_SlugClockAndErrors(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	repo := courserepo.New(env.DB)
	c, _ := coursetest.Course(t, env.DB, uuid.New(), "By Slug")

	got, err := repo.CourseBySlug(ctx, c.Slug)
	require.NoError(t, err)
	require.Equal(t, c.ID, got.ID)
	_, err = repo.CourseBySlug(ctx, "no-such-slug")
	require.ErrorIs(t, err, courserepo.ErrNotFound)

	now, err := repo.Now(ctx)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), now, time.Minute)

	fdb, f := coursetest.Faulty(t, env.DB)
	frepo := courserepo.New(fdb)
	for name, read := range map[string]func() error{
		"by slug":     func() error { _, err := frepo.CourseBySlug(ctx, c.Slug); return err },
		"lock course": func() error { _, err := frepo.LockCourse(ctx, c.ID); return err },
		"lesson":      func() error { _, err := frepo.Lesson(ctx, uuid.New()); return err },
		"now":         func() error { _, err := frepo.Now(ctx); return err },
	} {
		f.FailAt(1)
		err := read()
		require.True(t, f.Hit(), name)
		require.Error(t, err, name)
		require.NotErrorIs(t, err, courserepo.ErrNotFound, "%s: a database error is not a missing row", name)
	}
	f.FailAt(0)
}
