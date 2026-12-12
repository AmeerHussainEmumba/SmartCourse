package eventflow_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// What this file checks: Accept starts a flow and returns without waiting for it
// (the 202 flows of ADR-0038), and Lookup reports how a started flow stands, so
// the API can answer a status read without a row.

// Accept starts the run with the id, the memo and the same reuse policies as Run,
// and never asks for the result.
func TestAccept_StartsWithMemoAndDoesNotWait(t *testing.T) {
	c := mocks.NewClient(t)
	var opts client.StartWorkflowOptions
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).
		Run(func(args mock.Arguments) { opts = args.Get(1).(client.StartWorkflowOptions) }).
		Return(mocks.NewWorkflowRun(t), nil) // a run whose Get is never set up: calling it fails the test

	err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Accept(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{}, map[string]any{"student_id": "s1"})

	require.NoError(t, err)
	require.Equal(t, "enroll-1", opts.ID)
	require.Equal(t, "q", opts.TaskQueue)
	require.Equal(t, map[string]any{"student_id": "s1"}, opts.Memo)
	require.Equal(t, enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, opts.WorkflowIDReusePolicy)
	require.Equal(t, enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, opts.WorkflowIDConflictPolicy)
}

// An id that already ran or runs is not an error: the first start stands.
func TestAccept_AnIDThatAlreadyStartedIsNotAnError(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).Return(nil, alreadyStarted())

	require.NoError(t, eventflow.TemporalRunner{Client: c, Queue: "q"}.Accept(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{}, nil))
}

// Temporal unreachable: the caller gets a 503 and nothing was started.
func TestAccept_StartFailureIsA503(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).Return(nil, errors.New("connection refused"))

	err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Accept(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{}, nil)

	var app *apperrors.AppError
	require.ErrorAs(t, err, &app)
	require.Equal(t, http.StatusServiceUnavailable, app.HTTPStatus)
}

// The start is bounded: a Temporal that does not answer cannot hold the request.
func TestAccept_StartIsBoundedByStartTimeout(t *testing.T) {
	c := mocks.NewClient(t)
	var deadline time.Time
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).
		Run(func(args mock.Arguments) { deadline, _ = args.Get(0).(context.Context).Deadline() }).
		Return(mocks.NewWorkflowRun(t), nil)

	require.NoError(t, eventflow.TemporalRunner{Client: c, Queue: "q"}.Accept(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{}, nil))

	require.False(t, deadline.IsZero(), "the start must carry a deadline")
	require.LessOrEqual(t, time.Until(deadline), eventflow.StartTimeout)
}

func described(status enumspb.WorkflowExecutionStatus, memo map[string]string) *workflowservice.DescribeWorkflowExecutionResponse {
	fields := map[string]*commonpb.Payload{}
	for k, v := range memo {
		p, _ := converter.GetDefaultDataConverter().ToPayload(v)
		fields[k] = p
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: status, Memo: &commonpb.Memo{Fields: fields}},
	}
}

func lookup(t *testing.T, resp *workflowservice.DescribeWorkflowExecutionResponse, descErr error, runErr error) (eventflow.FlowStatus, error) {
	t.Helper()
	c := mocks.NewClient(t)
	c.On("DescribeWorkflowExecution", mock.Anything, "enroll-1", "").Return(resp, descErr)
	if runErr != nil {
		run := mocks.NewWorkflowRun(t)
		run.On("Get", mock.Anything, mock.Anything).Return(runErr)
		c.On("GetWorkflow", mock.Anything, "enroll-1", "").Return(run)
	}
	return eventflow.TemporalRunner{Client: c, Queue: "q"}.Lookup(context.Background(), "enroll-1")
}

func TestLookup_NoSuchWorkflowIsNotFound(t *testing.T) {
	st, err := lookup(t, nil, serviceerror.NewNotFound("workflow not found"), nil)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowNotFound, st.State)
}

func TestLookup_RunningCarriesTheMemo(t *testing.T) {
	st, err := lookup(t, described(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, map[string]string{"student_id": "s1"}), nil, nil)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowRunning, st.State)
	require.Equal(t, "s1", st.Memo["student_id"])
}

func TestLookup_CompletedIsCompleted(t *testing.T) {
	st, err := lookup(t, described(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, nil), nil, nil)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowCompleted, st.State)
}

// A run that ended by refusing the request reports the refusal with its status and
// stable code, exactly as the handler would have answered it.
func TestLookup_FailedWithARejectionIsRejectedWithItsCode(t *testing.T) {
	rejection := temporal.NewNonRetryableApplicationError("This course has reached its enrollment limit.", eventflow.AppErrorType, nil, http.StatusConflict, "course_full")
	st, err := lookup(t, described(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, nil), nil, rejection)
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowRejected, st.State)
	require.NotNil(t, st.Rejection)
	require.Equal(t, http.StatusConflict, st.Rejection.HTTPStatus)
	require.Equal(t, "course_full", st.Rejection.Code)
}

// Any other end is "failed": no message or code of the failure leaks out.
func TestLookup_OtherEndsAreFailed(t *testing.T) {
	st, err := lookup(t, described(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, nil), nil, errors.New("boom"))
	require.NoError(t, err)
	require.Equal(t, eventflow.FlowFailed, st.State)
	require.Nil(t, st.Rejection)

	for _, s := range []enumspb.WorkflowExecutionStatus{
		enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
	} {
		st, err := lookup(t, described(s, nil), nil, nil)
		require.NoError(t, err)
		require.Equal(t, eventflow.FlowFailed, st.State, s.String())
	}
}

// Temporal cannot be asked: an error, not a guess.
func TestLookup_TemporalUnreachableIsAnError(t *testing.T) {
	_, err := lookup(t, nil, errors.New("connection refused"), nil)
	require.Error(t, err)
}
