//go:build integration

// What this file checks: a failure of any database call of the category
// delete's deciding step is returned and leaves the category, its courses and
// flow_results as they were; the public calls answer 503 on a failed read or
// write; the step refuses without authorization entries, for a nil actor, and
// returns Redis errors for a retry rather than refusing.
package category_test

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

func TestFaults_StepDeleteWritesNothingOnAFailedCall(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	cat, err := e.svc.Create(ctx, "Doomed")
	require.NoError(t, err)
	c, _ := coursetest.Course(t, e.DB, uuid.New(), "In Doomed")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET category_id = ? WHERE id = ?`, cat.ID, c.ID).Error)

	fdb, faults := coursetest.Faulty(t, e.DB)
	svc := categorysvc.NewService(fdb).WithEntries(authtest.Entries(e.RDB))
	in := courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: cat.ID}
	f := step.Flow{Key: "del/1", WorkflowID: "delete-cat", Step: courseflow.ActivityDeleteCategory}
	tables := []string{"categories", "courses", "flow_results"}
	before := coursetest.Snapshot(t, e.DB, tables...)
	err, runs := faults.Sweep(t, func() error {
		_, err := svc.StepDelete(ctx, f, in)
		return err
	}, func(n int, err error) {
		require.Truef(t, errors.Is(err, coursetest.ErrInjected) || errors.Is(err, context.Canceled), "call %d: %v", n, err)
		require.Equalf(t, before, coursetest.Snapshot(t, e.DB, tables...), "call %d failed but something was written", n)
	})
	require.NoError(t, err)
	require.Greater(t, runs, 4)
	require.False(t, categoryExists(t, e, cat.ID))
	var moved uuid.UUID
	require.NoError(t, e.DB.Raw(`SELECT category_id FROM courses WHERE id = ?`, c.ID).Row().Scan(&moved))
	require.Equal(t, coursetest.Misc, moved, "the course moved to the fallback")
}

func TestFaults_PublicCallsAre503(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	fdb, faults := coursetest.Faulty(t, e.DB)
	svc := categorysvc.NewService(fdb)
	is503 := func(n int, err error) {
		status, _ := code(t, err)
		require.Equalf(t, http.StatusServiceUnavailable, status, "call %d", n)
	}
	err, _ := faults.Sweep(t, func() error { _, err := svc.List(ctx); return err }, is503)
	require.NoError(t, err)
	err, _ = faults.Sweep(t, func() error { _, err := svc.Create(ctx, "Fresh"); return err }, is503)
	require.NoError(t, err)
	cat, err := e.svc.Create(ctx, "To delete")
	require.NoError(t, err)
	faults.FailAt(1)
	is503(1, svc.Delete(ctx, e.admin, cat.ID))
	faults.FailAt(0)

	// Without a runner, or with no actor, the delete cannot run: 503.
	status, _ := code(t, svc.Delete(ctx, e.admin, cat.ID))
	require.Equal(t, http.StatusServiceUnavailable, status)
	status, _ = code(t, e.svc.Delete(ctx, uuid.Nil, cat.ID))
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.True(t, categoryExists(t, e, cat.ID))
}

type downEntries struct{}

func (downEntries) ReadUser(context.Context, uuid.UUID) (auth.UserEntry, bool, error) {
	return auth.UserEntry{}, false, errors.New("redis: connection refused")
}

func TestStepDelete_AuthorizationEntries(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	cat, err := e.svc.Create(ctx, "Kept")
	require.NoError(t, err)
	f := func(k string) step.Flow { return step.Flow{Key: k, WorkflowID: "w-" + k, Step: "delete"} }

	_, err = categorysvc.NewService(e.DB).StepDelete(ctx, f("a"), courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: cat.ID})
	require.ErrorContains(t, err, "no authorization entries configured")

	_, err = e.svc.StepDelete(ctx, f("b"), courseflow.DeleteCategoryInput{ActorID: uuid.Nil, CategoryID: cat.ID})
	require.ErrorIs(t, err, categorysvc.ErrNotAuthorized)

	_, err = categorysvc.NewService(e.DB).WithEntries(downEntries{}).StepDelete(ctx, f("c"), courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: cat.ID})
	require.ErrorContains(t, err, "connection refused")
	_, isApp := apperrors.As(err)
	require.False(t, isApp, "Redis down is retried, not a refusal")

	// The step checks the category again: missing is 404, Misc is 409.
	_, err = e.svc.StepDelete(ctx, f("d"), courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: uuid.New()})
	require.ErrorIs(t, err, domain.ErrCategoryNotFound)
	_, err = e.svc.StepDelete(ctx, f("e"), courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: coursetest.Misc})
	require.ErrorIs(t, err, domain.ErrFallbackCategory)
	require.True(t, categoryExists(t, e, cat.ID))
}
