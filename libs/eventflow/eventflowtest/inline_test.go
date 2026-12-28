package eventflowtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Both runners are what a public API holds.
var (
	_ eventflow.Async  = eventflow.TemporalRunner{}
	_ eventflow.Async  = (*eventflowtest.Inline)(nil)
	_ eventflow.Runner = (*eventflowtest.Inline)(nil)
)

const wf = "test-workflow"

// counting returns a step that answers with fn and counts its calls.
func counting(calls *int32, fn func(in json.RawMessage) (eventflow.Outcome, error)) eventflowtest.Step {
	return func(_ context.Context, _ step.Flow, in json.RawMessage) (eventflow.Outcome, error) {
		atomic.AddInt32(calls, 1)
		return fn(in)
	}
}

func okStep(calls *int32) eventflowtest.Step {
	return counting(calls, func(in json.RawMessage) (eventflow.Outcome, error) {
		return eventflow.Outcome{Result: in, Event: &eventflow.EventInput{EventID: uuid.New(), EventType: "thing.done"}}, nil
	})
}

func TestStartRecordsCompletion(t *testing.T) {
	var calls int32
	in := eventflowtest.NewInline().On(wf, okStep(&calls))
	ctx := context.Background()

	st, err := in.Lookup(ctx, "id-1")
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowNotFound, st.State)

	require.NoError(t, in.Start(ctx, wf, "id-1", map[string]string{"a": "b"}))
	st, err = in.Lookup(ctx, "id-1")
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowCompleted, st.State)
	require.Nil(t, st.Rejection)
	require.Len(t, in.Events(), 1)
	require.EqualValues(t, 1, calls)
}

func TestCompletedIDIsJoinedNotRerun(t *testing.T) {
	var calls int32
	in := eventflowtest.NewInline().On(wf, okStep(&calls))
	ctx := context.Background()

	require.NoError(t, in.Start(ctx, wf, "id-1", 1))
	require.NoError(t, in.Start(ctx, wf, "id-1", 1))
	require.NoError(t, in.Start(ctx, wf, "id-1", 1, eventflow.RetryFailedRuns()))
	require.EqualValues(t, 1, calls)
	require.Len(t, in.Events(), 1)
}

func TestRejectionIsLookupsNotStarts(t *testing.T) {
	var calls int32
	refusal := apperrors.New(http.StatusConflict, "course_full", "the course is full")
	in := eventflowtest.NewInline().On(wf, counting(&calls, func(json.RawMessage) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, refusal
	}))
	ctx := context.Background()

	require.NoError(t, in.Start(ctx, wf, "id-1", nil))
	st, err := in.Lookup(ctx, "id-1")
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowRejected, st.State)
	require.NotNil(t, st.Rejection)
	require.Equal(t, "course_full", st.Rejection.Code)
	require.Equal(t, http.StatusConflict, st.Rejection.HTTPStatus)
	require.Equal(t, "the course is full", st.Rejection.Message)
	require.Empty(t, in.Events())

	// Without RetryFailedRuns the refusal stands and nothing runs.
	require.NoError(t, in.Start(ctx, wf, "id-1", nil))
	require.EqualValues(t, 1, calls)
}

func TestRetryFailedRunsRerunsARejectedID(t *testing.T) {
	var calls int32
	var refuse atomic.Bool
	refuse.Store(true)
	in := eventflowtest.NewInline().On(wf, counting(&calls, func(json.RawMessage) (eventflow.Outcome, error) {
		if refuse.Load() {
			return eventflow.Outcome{}, apperrors.New(http.StatusConflict, "name_pending", "no name yet")
		}
		return eventflow.Outcome{}, nil
	}))
	ctx := context.Background()

	require.NoError(t, in.Start(ctx, wf, "id-1", nil, eventflow.RetryFailedRuns()))
	st, _ := in.Lookup(ctx, "id-1")
	require.Equal(t, eventflow.FlowRejected, st.State)

	refuse.Store(false)
	require.NoError(t, in.Start(ctx, wf, "id-1", nil, eventflow.RetryFailedRuns()))
	st, _ = in.Lookup(ctx, "id-1")
	require.Equal(t, eventflow.FlowCompleted, st.State)
	require.Nil(t, st.Rejection)
	require.EqualValues(t, 2, calls)
}

func TestNonRejectionErrorIsReturnedAndNotRecorded(t *testing.T) {
	var calls int32
	boom := errors.New("database down")
	in := eventflowtest.NewInline().On(wf, counting(&calls, func(json.RawMessage) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, boom
	}))
	ctx := context.Background()

	err := in.Start(ctx, wf, "id-1", nil)
	require.Error(t, err)
	var app *apperrors.AppError
	require.ErrorAs(t, err, &app)
	require.GreaterOrEqual(t, app.HTTPStatus, 500)

	st, err := in.Lookup(ctx, "id-1")
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowNotFound, st.State)

	// Nothing was kept, so a plain repeat runs again.
	require.Error(t, in.Start(ctx, wf, "id-1", nil))
	require.EqualValues(t, 2, calls)
}

func TestUnregisteredWorkflowIsAnError(t *testing.T) {
	in := eventflowtest.NewInline()
	require.Error(t, in.Start(context.Background(), "nope", "id-1", nil))
}

func TestMemoRoundTrip(t *testing.T) {
	var calls int32
	in := eventflowtest.NewInline().On(wf, okStep(&calls))
	ctx := context.Background()
	student := uuid.New()

	require.NoError(t, in.Start(ctx, wf, "id-1", nil, eventflow.WithMemo(map[string]any{
		"student_id": student.String(),
		"count":      3,
		"id":         student,
	})))
	st, err := in.Lookup(ctx, "id-1")
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"student_id": student.String(),
		"count":      "3",
		"id":         student.String(),
	}, st.Memo)
}

func TestHoldReleaseAndFail(t *testing.T) {
	var calls int32
	in := eventflowtest.NewInline().On(wf, okStep(&calls))
	ctx := context.Background()
	in.Hold(wf)

	require.NoError(t, in.Start(ctx, wf, "id-1", nil, eventflow.WithMemo(map[string]any{"k": "v"})))
	st, _ := in.Lookup(ctx, "id-1")
	require.Equal(t, eventflow.FlowRunning, st.State)
	require.Equal(t, "v", st.Memo["k"])
	require.EqualValues(t, 0, calls)

	// A second start joins the running run, even with RetryFailedRuns.
	require.NoError(t, in.Start(ctx, wf, "id-1", nil, eventflow.RetryFailedRuns()))
	require.EqualValues(t, 0, calls)

	require.NoError(t, in.Release("id-1"))
	st, _ = in.Lookup(ctx, "id-1")
	require.Equal(t, eventflow.FlowCompleted, st.State)
	require.EqualValues(t, 1, calls)
	require.Len(t, in.Events(), 1)

	// Release of a run that is not held is an error.
	require.Error(t, in.Release("id-1"))
	require.Error(t, in.Release("unknown"))

	// Fail ends a held run as failed; RetryFailedRuns starts it again (still held).
	require.NoError(t, in.Start(ctx, wf, "id-2", nil))
	in.Fail("id-2")
	st, _ = in.Lookup(ctx, "id-2")
	require.Equal(t, eventflow.FlowFailed, st.State)
	require.Error(t, in.Release("id-2"))

	require.NoError(t, in.Start(ctx, wf, "id-2", nil))
	st, _ = in.Lookup(ctx, "id-2")
	require.Equal(t, eventflow.FlowFailed, st.State, "without RetryFailedRuns a failed run stands")

	require.NoError(t, in.Start(ctx, wf, "id-2", nil, eventflow.RetryFailedRuns()))
	st, _ = in.Lookup(ctx, "id-2")
	require.Equal(t, eventflow.FlowRunning, st.State)
	require.NoError(t, in.Release("id-2"))
	st, _ = in.Lookup(ctx, "id-2")
	require.Equal(t, eventflow.FlowCompleted, st.State)

	// Fail of an unknown id does nothing.
	in.Fail("unknown")
	st, _ = in.Lookup(ctx, "unknown")
	require.Equal(t, eventflow.FlowNotFound, st.State)
}

func TestReleasedRejectionIsRecorded(t *testing.T) {
	var calls int32
	in := eventflowtest.NewInline().On(wf, counting(&calls, func(json.RawMessage) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, apperrors.New(http.StatusForbidden, "not_authorized", "no")
	}))
	ctx := context.Background()
	in.Hold(wf)
	require.NoError(t, in.Start(ctx, wf, "id-1", nil))
	require.NoError(t, in.Release("id-1"), "a rejection is not Release's error")
	st, _ := in.Lookup(ctx, "id-1")
	require.Equal(t, eventflow.FlowRejected, st.State)
	require.Equal(t, "not_authorized", st.Rejection.Code)
}

func TestRunStillRejectsSynchronously(t *testing.T) {
	in := eventflowtest.NewInline().On(wf, func(context.Context, step.Flow, json.RawMessage) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, apperrors.New(http.StatusConflict, "already_enrolled", "dup")
	})
	_, err := in.Run(context.Background(), wf, "id-1", nil)
	var app *apperrors.AppError
	require.ErrorAs(t, err, &app)
	require.Equal(t, "already_enrolled", app.Code)
}
