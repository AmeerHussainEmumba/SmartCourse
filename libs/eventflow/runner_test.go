package eventflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// runResult makes a mock run whose Get fills the result pointer.
func runResult(t *testing.T, result string) *mocks.WorkflowRun {
	t.Helper()
	run := mocks.NewWorkflowRun(t)
	run.On("Get", mock.Anything, mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		*args.Get(1).(*json.RawMessage) = json.RawMessage(result)
	})
	return run
}

func alreadyStarted() error {
	return serviceerror.NewWorkflowExecutionAlreadyStarted("started", "request-id", "run-id")
}

// The request id has never run: it starts, and Run answers with the result. The
// start asks for REJECT_DUPLICATE so a finished run of the id is never redone.
func TestRun_NewIDStartsAndAnswers(t *testing.T) {
	c := mocks.NewClient(t)
	var opts client.StartWorkflowOptions
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).
		Run(func(args mock.Arguments) { opts = args.Get(1).(client.StartWorkflowOptions) }).
		Return(runResult(t, `{"ok":1}`), nil)

	out, err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Run(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{})
	require.NoError(t, err)
	require.JSONEq(t, `{"ok":1}`, string(out))
	require.Equal(t, "enroll-1", opts.ID)
	require.Equal(t, "q", opts.TaskQueue)
	require.Equal(t, enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, opts.WorkflowIDReusePolicy)
	require.Equal(t, enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, opts.WorkflowIDConflictPolicy)
	c.AssertNotCalled(t, "GetWorkflow", mock.Anything, mock.Anything, mock.Anything)
}

// The same request retried after its run finished (the first answer was lost, or
// the wait timed out and the workflow completed afterwards): Run reads the latest
// run of that id and returns the original success; it does not start a second run.
func TestRun_FinishedRunOfSameIDReturnsTheOriginalResult(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).
		Return(nil, alreadyStarted())
	c.On("GetWorkflow", mock.Anything, "enroll-1", "").Return(runResult(t, `{"enrollment":"e1"}`))

	out, err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Run(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{})
	require.NoError(t, err)
	require.JSONEq(t, `{"enrollment":"e1"}`, string(out))
}

// A finished run that ended by rejecting the request answers with that rejection
// again (status and code intact), not with a new evaluation of the request.
func TestRun_FinishedRunOfSameIDReturnsTheOriginalRejection(t *testing.T) {
	rejected := temporal.NewNonRetryableApplicationError("course is full", eventflow.AppErrorType, nil, http.StatusConflict, "course_full")
	run := mocks.NewWorkflowRun(t)
	run.On("Get", mock.Anything, mock.Anything).Return(rejected)
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).
		Return(nil, alreadyStarted())
	c.On("GetWorkflow", mock.Anything, "enroll-1", "").Return(run)

	_, err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Run(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{})
	var ae *apperrors.AppError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusConflict, ae.HTTPStatus)
	require.Equal(t, "course_full", ae.Code)
}

// Starting fails for any other reason (Temporal unreachable): a 503, no lookup.
func TestRun_StartFailureIsA503(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).
		Return(nil, errors.New("connection refused"))

	_, err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Run(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{})
	var ae *apperrors.AppError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusServiceUnavailable, ae.HTTPStatus)
}

// With no worker polling the workflow never answers. The wait ends at
// ResultTimeout with a 503, and nothing is cancelled or terminated: the workflow
// stays queued, so the same request retried later collects its answer.
func TestRun_NoAnswerWithinResultTimeoutIs503AndLeavesTheWorkflowRunning(t *testing.T) {
	run := mocks.NewWorkflowRun(t)
	run.On("Get", mock.Anything, mock.Anything).Return(context.DeadlineExceeded).
		Run(func(args mock.Arguments) { <-args.Get(0).(context.Context).Done() }) // blocks like a workflow no worker runs
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "EnrollWorkflow", mock.Anything).Return(run, nil)

	began := time.Now()
	_, err := eventflow.TemporalRunner{Client: c, Queue: "q", ResultTimeout: 150 * time.Millisecond}.
		Run(context.Background(), "EnrollWorkflow", "enroll-1", struct{}{})
	took := time.Since(began)

	var ae *apperrors.AppError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusServiceUnavailable, ae.HTTPStatus)
	require.GreaterOrEqual(t, took, 100*time.Millisecond, "the wait must last until the bound")
	require.Less(t, took, 3*time.Second, "the wait must end at the bound, not hang")
	c.AssertNotCalled(t, "CancelWorkflow", mock.Anything, mock.Anything, mock.Anything)
	c.AssertNotCalled(t, "TerminateWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

// The default bound sits below the HTTP write timeout (30 s) so the caller never
// meets a connection the server cut.
func TestDefaultResultTimeout_IsBelowTheHTTPWriteTimeout(t *testing.T) {
	require.Less(t, eventflow.DefaultResultTimeout, 30*time.Second)
	require.Greater(t, eventflow.DefaultResultTimeout, eventflow.StartTimeout)
}

// Start with RetryFailedRuns asks for ALLOW_DUPLICATE_FAILED_ONLY: a run of the id that closed
// without completing may start again, a running one is attached to (USE_EXISTING).
func TestStart_RetryFailedRuns_AllowsARestartAfterAFailedRunOnly(t *testing.T) {
	c := mocks.NewClient(t)
	var opts client.StartWorkflowOptions
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "ActivateUserWorkflow", mock.Anything).
		Run(func(args mock.Arguments) { opts = args.Get(1).(client.StartWorkflowOptions) }).
		Return(mocks.NewWorkflowRun(t), nil).Once() // Get is never called: nobody waits

	err := eventflow.TemporalRunner{Client: c, Queue: "identity-flows"}.Start(context.Background(), "ActivateUserWorkflow", "activate-1", struct{}{}, eventflow.RetryFailedRuns())

	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY, opts.WorkflowIDReusePolicy)
	require.Equal(t, enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, opts.WorkflowIDConflictPolicy)
	require.Equal(t, "activate-1", opts.ID)
}

// A completed run of the id is refused as already started; the work is done, so
// that is not an error.
func TestStart_RetryFailedRuns_ACompletedRunIsNotAnError(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "ActivateUserWorkflow", mock.Anything).Return(nil, alreadyStarted()).Once()

	require.NoError(t, eventflow.TemporalRunner{Client: c, Queue: "q"}.Start(context.Background(), "ActivateUserWorkflow", "activate-1", struct{}{}, eventflow.RetryFailedRuns()))
}

// With Temporal unreachable the start is bounded and the error is a 503, so the
// request that wanted the flow answers quickly.
func TestStart_RetryFailedRuns_TemporalUnreachableIsA503Within_StartTimeout(t *testing.T) {
	c := mocks.NewClient(t)
	var deadline time.Time
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "ActivateUserWorkflow", mock.Anything).
		Run(func(args mock.Arguments) {
			dl, ok := args.Get(0).(context.Context).Deadline()
			require.True(t, ok, "the start must carry a deadline")
			deadline = dl
		}).
		Return(nil, errors.New("connection refused")).Once()

	before := time.Now()
	err := eventflow.TemporalRunner{Client: c, Queue: "q"}.Start(context.Background(), "ActivateUserWorkflow", "activate-1", struct{}{}, eventflow.RetryFailedRuns())

	var ae *apperrors.AppError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusServiceUnavailable, ae.HTTPStatus)
	require.LessOrEqual(t, deadline.Sub(before), eventflow.StartTimeout+time.Second)
}
