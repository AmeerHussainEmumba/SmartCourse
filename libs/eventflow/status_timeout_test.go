package eventflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/mocks"
)

// What this file checks: a status read answers within LookupTimeout when Temporal
// does not (the caller then answers from the row), and a failed run's error is
// read from the run that was described, not from a later run of the same id.

// blockUntilDone stands in for an unreachable frontend: the SDK call returns only
// when its context ends.
func blockUntilDone(args mock.Arguments) {
	<-args.Get(0).(context.Context).Done()
}

func TestLookup_AnUnansweredDescribeEndsAtTheLookupTimeout(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("DescribeWorkflowExecution", mock.Anything, "enroll-1", "").
		Run(blockUntilDone).
		Return((*workflowservice.DescribeWorkflowExecutionResponse)(nil), context.DeadlineExceeded)
	r := TemporalRunner{Client: c, LookupTimeout: 50 * time.Millisecond}

	start := time.Now()
	_, err := r.Lookup(context.Background(), "enroll-1")

	require.Error(t, err)
	require.Less(t, time.Since(start), time.Second, "the read must not wait for Temporal past its bound")
}

func TestLookup_TheDefaultBoundIsShortAndApplies(t *testing.T) {
	require.Equal(t, 2*time.Second, DefaultLookupTimeout)
	require.Equal(t, DefaultLookupTimeout, TemporalRunner{}.lookupTimeout())
	require.Less(t, DefaultLookupTimeout, DefaultResultTimeout)
}

func failedRun(c *mocks.Client, runID string) {
	c.On("DescribeWorkflowExecution", mock.Anything, "enroll-1", "").Return(&workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Execution: &commonpb.WorkflowExecution{WorkflowId: "enroll-1", RunId: runID},
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		},
	}, nil)
}

func TestLookup_AFailedRunsErrorIsReadFromTheDescribedRun(t *testing.T) {
	c := mocks.NewClient(t)
	failedRun(c, "run-1")
	run := mocks.NewWorkflowRun(t)
	run.On("Get", mock.Anything, nil).Return(errors.New("activity failed"))
	c.On("GetWorkflow", mock.Anything, "enroll-1", "run-1").Return(run) // not "" (the latest run)
	r := TemporalRunner{Client: c}

	st, err := r.Lookup(context.Background(), "enroll-1")

	require.NoError(t, err)
	require.Equal(t, FlowFailed, st.State)
}

func TestLookup_AnUnansweredResultReadEndsAtTheLookupTimeout(t *testing.T) {
	c := mocks.NewClient(t)
	failedRun(c, "run-1")
	run := mocks.NewWorkflowRun(t)
	run.On("Get", mock.Anything, nil).Run(blockUntilDone).Return(context.DeadlineExceeded)
	c.On("GetWorkflow", mock.Anything, "enroll-1", "run-1").Return(run)
	r := TemporalRunner{Client: c, LookupTimeout: 50 * time.Millisecond}

	start := time.Now()
	_, err := r.Lookup(context.Background(), "enroll-1")

	require.Error(t, err, "a result read cut short is not a failed run")
	require.Less(t, time.Since(start), time.Second)
}
