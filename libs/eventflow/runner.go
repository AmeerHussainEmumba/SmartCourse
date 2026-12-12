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
	"go.temporal.io/sdk/converter"
)

// Runner starts a flow and waits for its answer. TemporalRunner is the real one;
// tests substitute a runner that runs the database step in process.
type Runner interface {
	// Run starts workflowName with in under workflowID and returns its result.
	// A workflow already running under the same id is attached to, and so is a
	// run of that id that has already finished: a retried request (the same
	// Idempotency-Key) gets the answer of the first, success or rejection, and
	// never runs the change twice. The error is already a handler-ready error
	// (see Decode).
	Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error)
}

// Dispatcher is a Runner that can also start a flow for a caller that does not
// wait for it: the API answers 202 and the client reads the outcome from a status
// resource (ADR-0038).
type Dispatcher interface {
	Runner
	// Accept starts workflowName as workflowID and returns once Temporal has
	// accepted the start, bounded by StartTimeout (503 when Temporal cannot be
	// reached). memo is stored with the run and can be read back with Lookup.
	// Starting an id that already ran or is running attaches to it and returns nil.
	Accept(ctx context.Context, workflowName, workflowID string, in any, memo map[string]any) error
}

// StartTimeout bounds starting a workflow, so a request fails fast (503) when
// Temporal cannot be reached.
const StartTimeout = 5 * time.Second

// DefaultResultTimeout is how long Run waits for the answer of a workflow it
// started or attached to. It is below the API's HTTP write timeout (30 s by
// default, HTTP_WRITE_TIMEOUT), so the caller gets a 503 from us and not a
// connection the server cut. A workflow that has not answered by then (no worker
// is polling, or it is overloaded) keeps running: only the wait ends, and the
// client retries with the same Idempotency-Key to collect the answer.
const DefaultResultTimeout = 20 * time.Second

// TemporalRunner runs flows on a Temporal client and task queue.
type TemporalRunner struct {
	Client client.Client
	Queue  string
	// Actor (optional) names the authenticated user behind the request in ctx. The
	// flow's events carry it as actor_id (see ActorPropagator).
	Actor func(ctx context.Context) (uuid.UUID, bool)
	// ResultTimeout (optional) bounds the wait for the workflow's answer; zero
	// means DefaultResultTimeout. Ending the wait never cancels the workflow.
	ResultTimeout time.Duration
	// Converter (optional) decodes the memo Lookup reads; nil means the SDK's
	// default converter. Set it to the client's converter when the client has a
	// payload codec, or the memo cannot be read.
	Converter converter.DataConverter
}

func (r TemporalRunner) resultTimeout() time.Duration {
	if r.ResultTimeout > 0 {
		return r.ResultTimeout
	}
	return DefaultResultTimeout
}

// Run implements Runner.
//
// The workflow id names the request. Starting uses WORKFLOW_ID_REUSE_POLICY
// REJECT_DUPLICATE with the USE_EXISTING conflict policy: an id that is running
// returns that run, and an id that has finished is refused as already started, in
// which case Run reads the result of its latest run (the original success, or the
// original rejection) instead of starting a second run that would redo the change
// and answer differently ("already enrolled" for the request that just enrolled).
// A request without an Idempotency-Key has a fresh id and is unaffected. How long
// a finished id replays is the Temporal namespace's retention; the HTTP
// idempotency table (libs/idempotency) is the other layer and only stores 2xx.
func (r TemporalRunner) Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error) {
	// Starting is bounded on its own: with Temporal unreachable the client would
	// otherwise retry for as long as the request lives. The wait for the result
	// has its own bound too (ResultTimeout), so a dead worker is a 503, not a
	// hang until the client gives up.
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
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, workflowName, in)
	if err != nil {
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if !errors.As(err, &already) {
			return nil, Decode(fmt.Errorf("start %s: %w", workflowName, err))
		}
		run = r.Client.GetWorkflow(ctx, workflowID, "") // the latest run of this id
	}
	rctx, rcancel := context.WithTimeout(ctx, r.resultTimeout())
	defer rcancel()
	var out json.RawMessage
	if err := run.Get(rctx, &out); err != nil {
		return nil, Decode(err)
	}
	return out, nil
}

// Accept implements Dispatcher.
func (r TemporalRunner) Accept(ctx context.Context, workflowName, workflowID string, in any, memo map[string]any) error {
	if r.Actor != nil {
		if id, ok := r.Actor(ctx); ok {
			ctx = WithActor(ctx, id)
		}
	}
	sctx, cancel := context.WithTimeout(ctx, StartTimeout)
	defer cancel()
	_, err := r.Client.ExecuteWorkflow(sctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                r.Queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Memo:                     memo,
	}, workflowName, in)
	if err != nil {
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &already) {
			return nil // the id has run: the first start stands
		}
		return Decode(fmt.Errorf("start %s: %w", workflowName, err))
	}
	return nil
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

// RetryStarter starts a flow that must end up done even when an earlier run of the
// same id closed without completing (failed, terminated, timed out). A run that
// is still running is attached to, and a run that completed is not repeated, so
// starting the same id again and again is safe. The activation of a pending user
// is such a flow (ADR-0038): the API starts it, and a sweeper starts it again for
// every user still pending. TemporalRunner and eventflowtest.Inline implement it.
type RetryStarter interface {
	StartRetrying(ctx context.Context, workflowName, workflowID string, in any) error
}

// StartRetrying implements RetryStarter. The start is bounded by StartTimeout, so
// a caller answers 503 quickly when Temporal cannot be reached. The error is
// handler-ready (see Decode).
func (r TemporalRunner) StartRetrying(ctx context.Context, workflowName, workflowID string, in any) error {
	sctx, cancel := context.WithTimeout(ctx, StartTimeout)
	defer cancel()
	_, err := r.Client.ExecuteWorkflow(sctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                r.Queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		// A failed, terminated or timed-out run of this id may be started again; a
		// completed one may not.
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
	}, workflowName, in)
	if err != nil {
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &already) {
			return nil // a completed run of this id: the work is done
		}
		return Decode(fmt.Errorf("start %s: %w", workflowName, err))
	}
	return nil
}
