package flowstate_test

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/services/flowstate"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// What this file checks: each FlowState maps to the request the status reads
// answer (none for not found and completed), and Of reads a lookup error as
// no request (the resource's own state still answers) and reports a
// completed run.

func TestRequest_EachState(t *testing.T) {
	refusal := apperrors.New(http.StatusConflict, "course_full", "This course is full.")
	for _, c := range []struct {
		name string
		st   eventflow.FlowStatus
		want *domain.Request
	}{
		{"not found", eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil},
		{"completed", eventflow.FlowStatus{State: eventflow.FlowCompleted}, nil},
		{"running", eventflow.FlowStatus{State: eventflow.FlowRunning}, &domain.Request{Action: "enroll", State: domain.RequestPending}},
		{"rejected", eventflow.FlowStatus{State: eventflow.FlowRejected, Rejection: refusal},
			&domain.Request{Action: "enroll", State: domain.RequestRejected, Reason: "course_full", Message: "This course is full."}},
		{"rejected without the refusal", eventflow.FlowStatus{State: eventflow.FlowRejected}, &domain.Request{Action: "enroll", State: domain.RequestRejected}},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, flowstate.Request("enroll", c.st))
		})
	}

	failed := flowstate.Request("withdraw", eventflow.FlowStatus{State: eventflow.FlowFailed})
	require.NotNil(t, failed)
	require.Equal(t, "withdraw", failed.Action)
	require.Equal(t, domain.RequestFailed, failed.State)
	require.Equal(t, flowstate.CodeWorkflowFailed, failed.Reason)
	require.Equal(t, "workflow_failed", failed.Reason)
	require.NotEmpty(t, failed.Message)
	require.NotContains(t, failed.Message, "Nothing was changed", "a workflow can fail after its step committed")
}

type looker struct {
	st  eventflow.FlowStatus
	err error
	ids []string
}

func (l *looker) Lookup(_ context.Context, id string) (eventflow.FlowStatus, error) {
	l.ids = append(l.ids, id)
	return l.st, l.err
}

func TestOf_LooksUpAndReportsCompleted(t *testing.T) {
	ctx := context.Background()
	l := &looker{st: eventflow.FlowStatus{State: eventflow.FlowRunning}}
	req, completed := flowstate.Of(ctx, l, "remove", "remove-1")
	require.Equal(t, &domain.Request{Action: "remove", State: domain.RequestPending}, req)
	require.False(t, completed)
	require.Equal(t, []string{"remove-1"}, l.ids)

	l.st = eventflow.FlowStatus{State: eventflow.FlowCompleted}
	req, completed = flowstate.Of(ctx, l, "remove", "remove-1")
	require.Nil(t, req)
	require.True(t, completed)

	l.st = eventflow.FlowStatus{State: eventflow.FlowNotFound}
	req, completed = flowstate.Of(ctx, l, "remove", "remove-1")
	require.Nil(t, req)
	require.False(t, completed)
}

func TestOf_ALookupErrorIsNoRequest(t *testing.T) {
	l := &looker{st: eventflow.FlowStatus{State: eventflow.FlowRunning}, err: errors.New("temporal down")}
	req, completed := flowstate.Of(context.Background(), l, "delete", "category-delete-x")
	require.Nil(t, req)
	require.False(t, completed)
}

func TestOf_NoLookerIsNoRequest(t *testing.T) {
	req, completed := flowstate.Of(context.Background(), nil, "delete", "category-delete-x")
	require.Nil(t, req)
	require.False(t, completed)
}
