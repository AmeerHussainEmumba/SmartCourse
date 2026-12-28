// Package eventflowtest runs a flow without Temporal, for the integration tests
// of a service that starts flows (an HTTP handler test, a consumer test).
package eventflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// Step is the database step of one workflow, as its activity wrapper would run it.
type Step func(ctx context.Context, f step.Flow, in json.RawMessage) (eventflow.Outcome, error)

// Inline is an eventflow.Runner and eventflow.Async that runs each workflow's
// database step in process and records the event it returns instead of
// publishing it. A rejection comes back exactly as TemporalRunner returns it
// (eventflow.Fail then Decode), so a test sees the same *AppError a handler
// would answer with.
//
// Start runs the flow to its end before it returns and keeps the outcome, which
// Lookup reports like TemporalRunner.Lookup: completed, or rejected with the
// refusal (Start itself returns nil for a rejection, as Temporal's start does).
// Hold keeps the runs of a workflow open (Lookup answers running) until Release,
// so a test can read the pending state of a status read.
type Inline struct {
	mu       sync.Mutex
	steps    map[string]Step
	events   []eventflow.EventInput
	ran      map[string]bool
	outcomes map[string]*outcome
	held     map[string]bool
}

type outcome struct {
	state     eventflow.FlowState
	result    json.RawMessage
	rejection *apperrors.AppError
	memo      map[string]string
	// a held run: what Release runs
	name string
	in   any
	ctx  context.Context
}

// NewInline returns an Inline with no steps.
func NewInline() *Inline {
	return &Inline{steps: map[string]Step{}, ran: map[string]bool{}, outcomes: map[string]*outcome{}, held: map[string]bool{}}
}

// On registers the database step of workflowName and returns i for chaining.
func (i *Inline) On(workflowName string, s Step) *Inline {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.steps[workflowName] = s
	return i
}

// Run implements eventflow.Runner. The workflow id is the Flow's key and id, so a
// repeat with the same id returns the stored result like a retried activity.
func (i *Inline) Run(ctx context.Context, workflowName, workflowID string, in any) (json.RawMessage, error) {
	i.mu.Lock()
	fn, ok := i.steps[workflowName]
	i.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("eventflowtest: no step registered for %s", workflowName)
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	out, err := fn(ctx, step.Flow{Key: workflowID, WorkflowID: workflowID, Step: workflowName}, raw)
	if err != nil {
		return nil, eventflow.Decode(eventflow.Fail(err))
	}
	// A workflow id that has run before attaches to that run in Temporal (USE_EXISTING),
	// so its events are recorded once, however often the id is started.
	i.mu.Lock()
	defer i.mu.Unlock()
	if !i.ran[workflowID] {
		i.ran[workflowID] = true
		if out.Event != nil {
			i.events = append(i.events, *out.Event)
		}
		i.events = append(i.events, out.Events...)
	}
	return out.Result, nil
}

// Events returns the events the flows have produced so far, in order.
func (i *Inline) Events() []eventflow.EventInput {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]eventflow.EventInput(nil), i.events...)
}

// Reset forgets the recorded events.
func (i *Inline) Reset() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.events = nil
}

// Hold keeps every later start of workflowName open: Lookup answers running
// until Release runs it.
func (i *Inline) Hold(workflowName string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.held[workflowName] = true
}

// Release runs the held run workflowID to its end, as a worker that picks it
// up would.
func (i *Inline) Release(workflowID string) error {
	i.mu.Lock()
	o, ok := i.outcomes[workflowID]
	i.mu.Unlock()
	if !ok || o.state != eventflow.FlowRunning || o.name == "" {
		return fmt.Errorf("eventflowtest: %s is not held", workflowID)
	}
	return i.finish(o.ctx, o.name, workflowID, o.in, o)
}

// Start implements eventflow.Starter by running the flow to its end in process
// (unless its workflow is held) and keeping the outcome for Lookup. Like
// Temporal: an id that is running, or has completed, is joined and nothing runs
// again; an id that closed rejected stands, unless RetryFailedRuns is given,
// which runs it again. A rejection is not Start's error (the status read shows
// it); an error that is not a rejection, which Temporal would retry, is
// returned so the test sees it.
func (i *Inline) Start(ctx context.Context, workflowName, workflowID string, in any, opts ...eventflow.StartOption) error {
	set := eventflow.ResolveStartOptions(opts...)
	memo := map[string]string{}
	for k, v := range set.Memo {
		memo[k] = fmt.Sprint(v)
	}
	i.mu.Lock()
	if o, ok := i.outcomes[workflowID]; ok {
		again := set.RetryFailed && (o.state == eventflow.FlowRejected || o.state == eventflow.FlowFailed)
		if !again {
			i.mu.Unlock()
			return nil
		}
	}
	o := &outcome{state: eventflow.FlowRunning, memo: memo}
	i.outcomes[workflowID] = o
	if i.held[workflowName] {
		o.name, o.in, o.ctx = workflowName, in, context.WithoutCancel(ctx)
		i.mu.Unlock()
		return nil
	}
	i.mu.Unlock()
	return i.finish(ctx, workflowName, workflowID, in, o)
}

func (i *Inline) finish(ctx context.Context, workflowName, workflowID string, in any, o *outcome) error {
	out, err := i.Run(ctx, workflowName, workflowID, in)
	i.mu.Lock()
	defer i.mu.Unlock()
	o.name, o.in, o.ctx = "", nil, nil
	var app *apperrors.AppError
	switch {
	case err == nil:
		o.state, o.result = eventflow.FlowCompleted, out
	case errors.As(err, &app) && app.HTTPStatus < 500:
		o.state, o.rejection = eventflow.FlowRejected, app
	default:
		delete(i.outcomes, workflowID)
		return err
	}
	return nil
}

// Lookup implements eventflow.Looker from the outcomes Start kept.
func (i *Inline) Lookup(_ context.Context, workflowID string) (eventflow.FlowStatus, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	o, ok := i.outcomes[workflowID]
	if !ok {
		return eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil
	}
	return eventflow.FlowStatus{State: o.state, Memo: o.memo, Rejection: o.rejection}, nil
}

// Fail marks workflowID as ended without completing (failed, terminated, timed
// out), for a test of the status read's failed state.
func (i *Inline) Fail(workflowID string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if o, ok := i.outcomes[workflowID]; ok {
		o.state, o.name, o.in, o.ctx = eventflow.FlowFailed, "", nil, nil
	}
}

// Record adds ev to the recorded events, for a step that runs several database
// changes under one workflow and so produces more than the one event its Outcome
// can carry. Events recorded by the step come before the one it returns.
func (i *Inline) Record(ev eventflow.EventInput) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.events = append(i.events, ev)
}
