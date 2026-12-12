// Package eventflowtest runs a flow without Temporal, for the integration tests
// of a service that starts flows (an HTTP handler test, a consumer test).
package eventflowtest

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Step is the database step of one workflow, as its activity wrapper would run it.
type Step func(ctx context.Context, f eventflow.Flow, in json.RawMessage) (eventflow.Outcome, error)

// Inline is an eventflow.Runner that runs each workflow's database step in
// process and records the event it returns instead of publishing it. A rejection
// comes back exactly as TemporalRunner returns it (eventflow.Fail then Decode),
// so a test sees the same *AppError a handler would answer with.
type Inline struct {
	mu     sync.Mutex
	steps  map[string]Step
	events []eventflow.EventInput
	ran    map[string]bool
}

// NewInline returns an Inline with no steps.
func NewInline() *Inline { return &Inline{steps: map[string]Step{}, ran: map[string]bool{}} }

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
	step, ok := i.steps[workflowName]
	i.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("eventflowtest: no step registered for %s", workflowName)
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	out, err := step(ctx, eventflow.Flow{Key: workflowID, WorkflowID: workflowID}, raw)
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

// Start implements eventflow.Starter by running the flow to completion in process.
func (i *Inline) Start(ctx context.Context, workflowName, workflowID string, in any) error {
	_, err := i.Run(ctx, workflowName, workflowID, in)
	return err
}

// StartRetrying implements eventflow.RetryStarter the same way: the flow runs to
// completion in process, and a repeat of the same id returns the stored result.
func (i *Inline) StartRetrying(ctx context.Context, workflowName, workflowID string, in any) error {
	return i.Start(ctx, workflowName, workflowID, in)
}

// Accept implements eventflow.Dispatcher by running the flow to completion in
// process, so a test sees at once what the real flow would end with: a rejection
// comes back as the error, which the real API only shows later through the status
// resource.
func (i *Inline) Accept(ctx context.Context, workflowName, workflowID string, in any, _ map[string]any) error {
	_, err := i.Run(ctx, workflowName, workflowID, in)
	return err
}

// Record adds ev to the recorded events, for a step that runs several database
// changes under one workflow and so produces more than the one event its Outcome
// can carry. Events recorded by the step come before the one it returns.
func (i *Inline) Record(ev eventflow.EventInput) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.events = append(i.events, ev)
}
