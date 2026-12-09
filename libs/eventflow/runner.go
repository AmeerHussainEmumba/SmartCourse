package eventflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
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

// StartTimeout bounds starting a workflow, so a request fails fast (503) when
// Temporal cannot be reached.
const StartTimeout = 5 * time.Second

// TemporalRunner runs flows on a Temporal client and task queue.
type TemporalRunner struct {
	Client client.Client
	Queue  string
	// Actor (optional) names the authenticated user behind the request in ctx. The
	// flow's events carry it as actor_id (see ActorPropagator).
	Actor func(ctx context.Context) (uuid.UUID, bool)
}

// Run implements Runner.
func (r TemporalRunner) Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error) {
	// Starting is bounded on its own: with Temporal unreachable the client would
	// otherwise retry for as long as the request lives. The wait for the result
	// is bounded by the caller's context only.
	if r.Actor != nil {
		if id, ok := r.Actor(ctx); ok {
			ctx = WithActor(ctx, id)
		}
	}
	sctx, cancel := context.WithTimeout(ctx, StartTimeout)
	defer cancel()
	run, err := r.Client.ExecuteWorkflow(sctx, client.StartWorkflowOptions{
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

// Starter starts a flow nobody waits on (a flow a Kafka consumer starts and moves
// on from). Starting an id that is already running or has run attaches to it, so
// a redelivered event starts nothing new.
type Starter interface {
	Start(ctx context.Context, workflowName, workflowID string, in any) error
}

// Start implements Starter. The error is handler-ready (see Decode).
func (r TemporalRunner) Start(ctx context.Context, workflowName, workflowID string, in any) error {
	_, err := r.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                r.Queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, workflowName, in)
	if err != nil {
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &already) {
			return nil // a finished run of this id: the event was handled
		}
		return Decode(fmt.Errorf("start %s: %w", workflowName, err))
	}
	return nil
}
