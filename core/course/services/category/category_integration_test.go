//go:build integration

package category_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	categoryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/category"
	categorysvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/category"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
)

type catEnv struct {
	coursetest.Env
	svc    *categorysvc.Service
	runner *eventflowtest.Inline
	admin  uuid.UUID
}

// setup is a category service whose delete runs its deciding step in process
// (eventflowtest.Inline), with an active admin signed in.
func setup(t *testing.T) catEnv {
	t.Helper()
	env := coursetest.Setup(t)
	svc := categorysvc.NewService(env.DB).WithEntries(authtest.Entries(env.RDB))
	runner := eventflowtest.NewInline().On(courseflow.DeleteCategoryWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
		var in courseflow.DeleteCategoryInput
		if err := json.Unmarshal(raw, &in); err != nil {
			return eventflow.Outcome{}, err
		}
		ev, err := svc.StepDelete(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(struct{}{}, ev)
	})
	svc.WithRunner(runner)
	admin := uuid.New()
	authtest.Token(t, env.RDB, admin, "admin")
	return catEnv{Env: env, svc: svc, runner: runner, admin: admin}
}

func code(t *testing.T, err error) (int, string) {
	t.Helper()
	var ae *apperrors.AppError
	require.True(t, errors.As(err, &ae), "want an AppError, got %v", err)
	return ae.HTTPStatus, ae.Code
}

func categoryExists(t *testing.T, e catEnv, id uuid.UUID) bool {
	var n int
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM categories WHERE id = ?`, id).Scan(&n).Error)
	return n == 1
}

func TestCategories_SeedCreateAndDelete(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	svc := e.svc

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

	// A course in Law moves to Misc when Law is deleted, and the delete is
	// described as course.category_deleted with the admin as its actor.
	course, _ := coursetest.Course(t, e.DB, uuid.New(), "Contracts")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET category_id = ? WHERE id = ?`, law.ID, course.ID).Error)
	require.NoError(t, svc.Delete(ctx, e.admin, law.ID))
	var cat string
	require.NoError(t, e.DB.Raw(`SELECT category_id FROM courses WHERE id = ?`, course.ID).Scan(&cat).Error)
	require.Equal(t, coursetest.Misc.String(), cat)
	require.False(t, categoryExists(t, e, law.ID))

	evs := e.runner.Events()
	require.Len(t, evs, 1)
	ev := evs[0]
	require.Equal(t, categorysvc.EventCategoryDeleted, ev.EventType)
	require.Equal(t, categorysvc.AggregateCategory, ev.AggregateType)
	require.Equal(t, law.ID, ev.AggregateID)
	require.NotNil(t, ev.ActorID)
	require.Equal(t, e.admin, *ev.ActorID)
	require.NotZero(t, ev.Seq)
	eventstest.RequireConforms(t, ev.EventType, ev.Payload)
	require.JSONEq(t, `{"category_id":"`+law.ID.String()+`"}`, string(ev.Payload))

	// The answers of today: Misc is 409, an unknown id 404; neither starts a
	// run nor describes an event.
	status, c := code(t, svc.Delete(ctx, e.admin, coursetest.Misc))
	require.Equal(t, http.StatusConflict, status)
	require.Equal(t, "fallback_category", c)
	status, c = code(t, svc.Delete(ctx, e.admin, uuid.New()))
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, "category_not_found", c)
	status, _ = code(t, svc.Delete(ctx, e.admin, law.ID))
	require.Equal(t, http.StatusNotFound, status, "a second delete of the same category")
	require.Len(t, e.runner.Events(), 1)
}

// The deciding step re-reads the admin's entry: an admin demoted, suspended or
// signed out everywhere since the request is refused and nothing changes.
func TestCategoryDelete_AdminNoLongerAuthorized(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	for name, prepare := range map[string]func(uuid.UUID){
		"demoted":   func(id uuid.UUID) { authtest.Token(t, e.RDB, id, "instructor") },
		"suspended": func(id uuid.UUID) { authtest.TokenWithStatus(t, e.RDB, id, "admin", "suspended") },
		"no entry":  func(uuid.UUID) {},
	} {
		t.Run(name, func(t *testing.T) {
			cat, err := e.svc.Create(ctx, "Cat "+name)
			require.NoError(t, err)
			actor := uuid.New()
			prepare(actor)
			status, c := code(t, e.svc.Delete(ctx, actor, cat.ID))
			require.Equal(t, http.StatusConflict, status)
			require.Equal(t, "not_authorized", c)
			require.True(t, categoryExists(t, e, cat.ID))
		})
	}
	require.Empty(t, e.runner.Events())
}

// The step is stored: a retried call (the activity's acknowledgement lost)
// returns the first answer and the same event, though the category is gone.
func TestCategoryDelete_StepRetryReturnsTheFirstAnswer(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	cat, err := e.svc.Create(ctx, "Retried")
	require.NoError(t, err)
	wf := courseflow.DeleteCategoryWorkflowID(cat.ID, uuid.New())
	f := step.Flow{Key: wf + "/1", WorkflowID: wf, Step: courseflow.ActivityDeleteCategory}
	in := courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: cat.ID}
	first, err := e.svc.StepDelete(ctx, f, in)
	require.NoError(t, err)
	again, err := e.svc.StepDelete(ctx, f, in)
	require.NoError(t, err)
	require.Equal(t, first.EventID, again.EventID)
	require.Equal(t, first.Seq, again.Seq)
	require.False(t, categoryExists(t, e, cat.ID))

	// The step checks the fallback and a missing category itself, whatever
	// the API checked before the start.
	_, err = e.svc.StepDelete(ctx, step.NewFlow(), courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: coursetest.Misc})
	require.ErrorIs(t, err, domain.ErrFallbackCategory)
	_, err = e.svc.StepDelete(ctx, step.NewFlow(), courseflow.DeleteCategoryInput{ActorID: e.admin, CategoryID: uuid.New()})
	require.ErrorIs(t, err, domain.ErrCategoryNotFound)
}

// stillRunning is a runner whose workflow does not answer in time.
type stillRunning struct{ started int }

func (r *stillRunning) Run(context.Context, string, string, any) (json.RawMessage, error) {
	r.started++
	return nil, eventflow.ErrStillRunning
}

// Like a role change: a workflow that has not answered in about 5 seconds is
// a 503 (it finishes on its own); with no runner the delete is a 503 too.
func TestCategoryDelete_SlowOrNoWorkflowIs503(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	cat, err := e.svc.Create(ctx, "Slow")
	require.NoError(t, err)

	r := &stillRunning{}
	slow := categorysvc.NewService(e.DB).WithEntries(authtest.Entries(e.RDB)).WithRunner(r)
	status, c := code(t, slow.Delete(ctx, e.admin, cat.ID))
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.Equal(t, "temporarily_unavailable", c)
	require.Equal(t, 1, r.started)

	status, _ = code(t, categorysvc.NewService(e.DB).Delete(ctx, e.admin, cat.ID))
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.True(t, categoryExists(t, e, cat.ID))
}

// MoveCourses locks the category's course rows in id order, in their own
// statement, before it updates them: while another transaction holds the
// highest-id course, the move waits there already holding every lower id
// (an UPDATE alone would lock in heap order). The lowest-id row is rewritten
// last so heap order and id order differ.
func TestCategoryDelete_MoveCoursesLocksInIDOrder(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	cat, err := e.svc.Create(ctx, "Ordered")
	require.NoError(t, err)
	var ids []uuid.UUID
	for _, title := range []string{"One", "Two", "Three"} {
		c, _ := coursetest.Course(t, e.DB, uuid.New(), title)
		ids = append(ids, c.ID)
	}
	require.NoError(t, e.DB.Exec(`UPDATE courses SET category_id = ? WHERE id IN ?`, cat.ID, ids).Error)
	var sorted []uuid.UUID
	require.NoError(t, e.DB.Raw(`SELECT id FROM courses WHERE category_id = ? ORDER BY id`, cat.ID).Scan(&sorted).Error)
	require.Len(t, sorted, 3)
	lowest, highest := sorted[0], sorted[2]
	require.NoError(t, e.DB.Exec(`UPDATE courses SET updated_at = now() WHERE id = ?`, lowest).Error)

	holder := e.DB.Begin()
	require.NoError(t, holder.Exec(`SELECT 1 FROM courses WHERE id = ? FOR UPDATE`, highest).Error)

	mover := e.DB.Begin()
	done := make(chan error, 1)
	go func() { done <- categoryrepo.New(mover).MoveCourses(ctx, cat.ID) }()

	// Wait until the move is blocked on the held row.
	require.Eventually(t, func() bool {
		var n int
		_ = e.DB.Raw(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'SELECT id FROM courses WHERE category_id%'`).Scan(&n).Error
		return n == 1
	}, 30*time.Second, 20*time.Millisecond, "the move should wait on the held course in its locking statement")

	probe := e.DB.Begin()
	err = probe.Exec(`SELECT 1 FROM courses WHERE id = ? FOR UPDATE NOWAIT`, lowest).Error
	require.Error(t, err, "the lowest id is already locked by the move")
	probe.Rollback()

	require.NoError(t, holder.Commit().Error)
	require.NoError(t, <-done)
	require.NoError(t, mover.Commit().Error)
	var moved int
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM courses WHERE id IN ? AND category_id = ?`, ids, coursetest.Misc).Scan(&moved).Error)
	require.Equal(t, 3, moved)
}
