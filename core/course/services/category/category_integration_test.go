//go:build integration

package category_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
)

func TestCategories_SeedCreateAndDelete(t *testing.T) {
	env := coursetest.Setup(t)
	ctx := context.Background()
	svc := categorysvc.NewService(env.DB)

	list, err := svc.List(ctx)
	require.NoError(t, err)
	var names []string
	for _, c := range list {
		names = append(names, c.Name)
	}
	require.Equal(t, []string{"Engineering", "FineArts", "Medical", "Misc"}, names)

	law, err := svc.Create(ctx, "  Law  ")
	require.NoError(t, err)
	require.Equal(t, "Law", law.Name, "the name is trimmed")
	for _, dup := range []string{"law", "LAW ", " Law"} {
		_, err := svc.Create(ctx, dup)
		require.ErrorIs(t, err, domain.ErrCategoryExists, dup)
	}
	_, err = svc.Create(ctx, "   ")
	require.Error(t, err)

	// A course in Law moves to Misc when Law is deleted.
	course, _ := coursetest.Course(t, env.DB, uuid.New(), "Contracts")
	require.NoError(t, env.DB.Exec(`UPDATE courses SET category_id = ? WHERE id = ?`, law.ID, course.ID).Error)
	require.NoError(t, svc.Delete(ctx, law.ID))
	var cat string
	require.NoError(t, env.DB.Raw(`SELECT category_id FROM courses WHERE id = ?`, course.ID).Scan(&cat).Error)
	require.Equal(t, coursetest.Misc.String(), cat)

	require.ErrorIs(t, svc.Delete(ctx, coursetest.Misc), domain.ErrFallbackCategory)
	require.ErrorIs(t, svc.Delete(ctx, uuid.New()), domain.ErrCategoryNotFound)
}
