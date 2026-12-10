package eventflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

func changeFlow(ctx workflow.Context, in struct{ Name string }) (json.RawMessage, error) {
	return eventflow.Change(ctx, "DoChange", in)
}

func newChangeEnv(t *testing.T, pub *fakePub, do func(context.Context, struct{ Name string }) (eventflow.Outcome, error)) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &eventflow.Activities{Pub: pub}
	env.RegisterActivityWithOptions(a.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	env.RegisterActivityWithOptions(do, activity.RegisterOptions{Name: "DoChange"})
	env.RegisterWorkflow(changeFlow)
	return env
}

// A change returns its result to the caller and its event goes to a detached
// publish.
func TestChange_ReturnsTheResultAndHandsOffTheEvent(t *testing.T) {
	pub := &fakePub{}
	ev := input()
	env := newChangeEnv(t, pub, func(_ context.Context, in struct{ Name string }) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(map[string]string{"hello": in.Name}, &ev)
	})
	env.ExecuteWorkflow(changeFlow, struct{ Name string }{"ann"})
	require.NoError(t, env.GetWorkflowError())
	var out json.RawMessage
	require.NoError(t, env.GetWorkflowResult(&out))
	require.JSONEq(t, `{"hello":"ann"}`, string(out))
	require.Equal(t, 1, pub.n())
}

// A change that did nothing has no event and publishes nothing.
func TestChange_NoEventPublishesNothing(t *testing.T) {
	pub := &fakePub{}
	env := newChangeEnv(t, pub, func(context.Context, struct{ Name string }) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(nil, nil)
	})
	env.ExecuteWorkflow(changeFlow, struct{ Name string }{"x"})
	require.NoError(t, env.GetWorkflowError())
	require.Zero(t, pub.n())
}

// A rejection crosses Temporal intact: same status, code and message, and it is
// not retried.
func TestChange_ARejectionIsNotRetriedAndDecodesToTheSameAppError(t *testing.T) {
	pub := &fakePub{}
	var calls int
	env := newChangeEnv(t, pub, func(context.Context, struct{ Name string }) (eventflow.Outcome, error) {
		calls++
		return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusConflict, "course_full", "This course has reached its enrollment limit."))
	})
	env.ExecuteWorkflow(changeFlow, struct{ Name string }{"x"})
	err := env.GetWorkflowError()
	require.Error(t, err)
	require.Equal(t, 1, calls)
	got := eventflow.Decode(err)
	var ae *apperrors.AppError
	require.ErrorAs(t, got, &ae)
	require.Equal(t, http.StatusConflict, ae.HTTPStatus)
	require.Equal(t, "course_full", ae.Code)
	require.Equal(t, "This course has reached its enrollment limit.", ae.Message)
	require.Zero(t, pub.n())
}

// An infrastructure error is retried, and the caller's answer is whatever the
// retry returns.
func TestChange_AnInfrastructureErrorIsRetried(t *testing.T) {
	pub := &fakePub{}
	var calls int
	env := newChangeEnv(t, pub, func(context.Context, struct{ Name string }) (eventflow.Outcome, error) {
		calls++
		if calls < 4 {
			return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrInternal.Wrap(errors.New("connection reset")))
		}
		return eventflow.NewOutcome("ok", nil)
	})
	env.ExecuteWorkflow(changeFlow, struct{ Name string }{"x"})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 4, calls)
}

func TestDecode_AnythingElseIsUnavailable(t *testing.T) {
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(errors.New("deadline")), &ae)
	require.Equal(t, http.StatusServiceUnavailable, ae.HTTPStatus)
	require.NoError(t, eventflow.Decode(nil))
}
