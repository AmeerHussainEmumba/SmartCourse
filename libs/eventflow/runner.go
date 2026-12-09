package eventflow

import (
	"context"
	"encoding/json"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

// Runner starts a flow and waits for its answer. TemporalRunner is the real one;
// tests substitute a runner that runs the database step in process.
type Runner interface {
	// Run starts workflowName with in under workflowID and returns its result.
	// Starting a workflow that is already running under the same id attaches to it,
	// so a retried request gets the answer of the first. The error is already a
	// handler-ready error (see Decode).
	Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error)
}

// TemporalRunner runs flows on a Temporal client and task queue.
type TemporalRunner struct {
	Client client.Client
	Queue  string
}

// Run implements Runner.
func (r TemporalRunner) Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error) {
	run, err := r.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                r.Queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
	}, workflowName, in)
	if err != nil {
		return nil, Decode(fmt.Errorf("start %s: %w", workflowName, err))
	}
	var out json.RawMessage
	if err := run.Get(ctx, &out); err != nil {
		return nil, Decode(err)
	}
	return out, nil
}
