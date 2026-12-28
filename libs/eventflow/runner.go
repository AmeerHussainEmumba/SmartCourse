package eventflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"go.temporal.io/sdk/converter"
)

// Runner starts a flow and waits for its answer. TemporalRunner is the real one;
// tests substitute a runner that runs the database step in process.
//
// No public API waits any more (owner decision 2026-12-28: every call that
// starts a workflow answers 202 at once and the client polls a status read, see
// Async). The one caller left is the identity-admin CLI's first-admin
// bootstrap, an operator command that must print the outcome.
type Runner interface {
	// Run starts workflowName with in under workflowID and returns its result.
	// A workflow already running under the same id is attached to, and so is a
	// run of that id that has already finished: a retried request (the same
	// Idempotency-Key) gets the answer of the first, success or rejection, and
	// never runs the change twice. The error is already a handler-ready error
	// (see Decode).
	Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error)
}

// Starter starts a flow for a caller that does not wait for it: the API answers
// 202 and the client reads the outcome from a status resource (ADR-0038), a Kafka
// consumer starts a flow and moves on, a sweeper starts a flow again.
type Starter interface {
	// Start starts workflowName as workflowID and returns once Temporal has
	// accepted the start, bounded by StartTimeout (503 when Temporal cannot be
	// reached). Starting an id that is running, or one that has already run to
	// the end, attaches to it and returns nil: a redelivered event or a retried
	// request starts nothing new. The error is handler-ready (see Decode).
	Start(ctx context.Context, workflowName, workflowID string, in any, opts ...StartOption) error
}

// Flows is what a service holds to run its flows: wait for one (Runner) or start
// one without waiting (Starter). TemporalRunner and eventflowtest.Inline implement it.
type Flows interface {
	Runner
	Starter
}

// Looker reads how a flow started with Start stands (Lookup), for the status
// read a 202 points at. It never starts or changes anything.
type Looker interface {
	Lookup(ctx context.Context, workflowID string) (FlowStatus, error)
}

// Async is what a public API holds: start a flow without waiting (Starter) and
// read how it stands (Looker). The API answers 202 with the id of the thing
// being changed and a Location; the status read answers pending while the flow
// runs, then the final state, or rejected with the refusal's code. A refusal
// leaves no row, so the read takes it from Temporal (Lookup) for as long as the
// namespace keeps the closed run (its retention). TemporalRunner and
// eventflowtest.Inline implement it.
type Async interface {
	Starter
	Looker
}

// StartOption adjusts Start.
type StartOption func(*startOptions)

type startOptions struct {
	memo        map[string]any
	retryFailed bool
	timeout     time.Duration
}

// WithExecutionTimeout ends the run (timed out) after d, whatever it is doing.
func WithExecutionTimeout(d time.Duration) StartOption {
	return func(o *startOptions) { o.timeout = d }
}

// WithMemo stores memo with the run, readable later with Lookup (the status
// resource of the 202 flows keeps the caller's id there).
func WithMemo(memo map[string]any) StartOption {
	return func(o *startOptions) { o.memo = memo }
}

// RetryFailedRuns lets a run of the id that closed without completing (failed,
// terminated, timed out) be started again; a run that completed is still not
// repeated. For flows that must end up done, such as the activation of a pending
// user, which the API starts and a sweeper starts again (ADR-0038). Without it a
// finished run of the id, whatever its outcome, stands.
func RetryFailedRuns() StartOption {
	return func(o *startOptions) { o.retryFailed = true }
}

// StartTimeout bounds starting a workflow, so a request fails fast (503) when
// Temporal cannot be reached.
const StartTimeout = 5 * time.Second

// DefaultResultTimeout is how long Run waits for the answer of a workflow it
// started or attached to. A workflow that has not answered by then (no worker is
// polling, or it is overloaded) keeps running: only the wait ends. Only the
// identity-admin bootstrap waits (see Runner); the public APIs answer 202 and
// never wait.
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
	// LookupTimeout (optional) bounds one Lookup; zero means DefaultLookupTimeout.
	LookupTimeout time.Duration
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
		if rctx.Err() != nil && ctx.Err() == nil {
			// Our wait ended, not the caller's: the workflow keeps running.
			return nil, ErrStillRunning
		}
		return nil, Decode(err)
	}
	return out, nil
}

// ErrStillRunning is Run's answer when the workflow did not finish within
// ResultTimeout. The workflow keeps running; a caller can tell it apart with
// errors.Is, anyone else answers it as the 503 it is.
//
// Its code is the standard temporarily_unavailable, so clients see the same
// 503 they always did; the variable is what tells it apart in code.
var ErrStillRunning = apperrors.New(http.StatusServiceUnavailable, "temporarily_unavailable", "This is taking longer than usual; it will finish shortly.")

// StartSettings is what a list of StartOptions asks for, for implementations of
// Starter other than TemporalRunner (in-process runners, test fakes).
type StartSettings struct {
	Memo             map[string]any
	RetryFailed      bool
	ExecutionTimeout time.Duration
}

// ResolveStartOptions applies opts and returns what they ask for.
func ResolveStartOptions(opts ...StartOption) StartSettings {
	var o startOptions
	for _, opt := range opts {
		opt(&o)
	}
	return StartSettings{Memo: o.memo, RetryFailed: o.retryFailed, ExecutionTimeout: o.timeout}
}

// Start implements Starter.
func (r TemporalRunner) Start(ctx context.Context, workflowName, workflowID string, in any, opts ...StartOption) error {
	var o startOptions
	for _, opt := range opts {
		opt(&o)
	}
	if r.Actor != nil {
		if id, ok := r.Actor(ctx); ok {
			ctx = WithActor(ctx, id)
		}
	}
	reuse := enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
	if o.retryFailed {
		reuse = enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY
	}
	sctx, cancel := context.WithTimeout(ctx, StartTimeout)
	defer cancel()
	_, err := r.Client.ExecuteWorkflow(sctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                r.Queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIDReusePolicy:    reuse,
		Memo:                     o.memo,
		WorkflowExecutionTimeout: o.timeout,
	}, workflowName, in)
	if err != nil {
		var already *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &already) {
			return nil // the id has run to the end: the first start stands
		}
		return Decode(fmt.Errorf("start %s: %w", workflowName, err))
	}
	return nil
}
