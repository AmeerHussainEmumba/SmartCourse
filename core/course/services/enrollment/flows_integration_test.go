//go:build integration

package enrollment_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// inProcess is course-api's eventflow.Async in process: Start runs the flow's
// step at once, as the orchestrator would, and records the answer for Lookup.
// Like Temporal: an id that is running or has completed is joined (nothing
// runs again); an id that closed rejected or failed stands, unless
// RetryFailedRuns is given, which runs it again. A rejection is not Start's
// error (the status read shows it); any other error leaves the run open and
// retrying in Temporal, so it is returned and not kept. hold keeps later starts
// of a workflow running (Lookup answers running) until release.
type inProcess struct {
	svc     *enrollmentsvc.Service
	mu      sync.Mutex
	events  []eventflow.EventInput
	runs    map[string]*runAnswer
	held    map[string]bool
	lookErr error
	starts  []string // the ids Start was called with, in order
}

type runAnswer struct {
	state eventflow.FlowState
	out   json.RawMessage
	err   error // the step's own refusal, for the tests' helpers
	memo  map[string]string
	retry bool // the last start asked for RetryFailedRuns
	// a held run: what release runs
	name string
	in   any
	ctx  context.Context
}

func newInProcess(svc *enrollmentsvc.Service) *inProcess {
	return &inProcess{svc: svc, runs: map[string]*runAnswer{}, held: map[string]bool{}}
}

func (p *inProcess) Start(ctx context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	set := eventflow.ResolveStartOptions(opts...)
	memo := map[string]string{}
	for k, v := range set.Memo {
		memo[k] = fmt.Sprint(v)
	}
	p.mu.Lock()
	p.starts = append(p.starts, id)
	if a, ok := p.runs[id]; ok {
		again := set.RetryFailed && (a.state == eventflow.FlowRejected || a.state == eventflow.FlowFailed)
		if !again {
			p.mu.Unlock()
			return nil
		}
	}
	a := &runAnswer{state: eventflow.FlowRunning, memo: memo, retry: set.RetryFailed}
	p.runs[id] = a
	if p.held[name] {
		a.name, a.in, a.ctx = name, in, context.WithoutCancel(ctx)
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()
	return p.finish(ctx, name, id, in, a)
}

// hold keeps every later start of the workflow name running until release.
func (p *inProcess) hold(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.held[name] = true
}

// release stops holding the workflow of the held run id and runs it to its
// end, as a worker that picks it up would.
func (p *inProcess) release(t *testing.T, id string) {
	t.Helper()
	p.mu.Lock()
	a, ok := p.runs[id]
	if !ok || a.name == "" {
		p.mu.Unlock()
		t.Fatalf("%s is not held", id)
	}
	delete(p.held, a.name)
	name, in, ctx := a.name, a.in, a.ctx
	a.name, a.in, a.ctx = "", nil, nil
	p.mu.Unlock()
	require.NoError(t, p.finish(ctx, name, id, in, a))
}

// fail marks id as ended without deciding (terminated, timed out).
func (p *inProcess) fail(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a, ok := p.runs[id]; ok {
		a.state, a.name, a.in, a.ctx = eventflow.FlowFailed, "", nil, nil
	}
}

func (p *inProcess) finish(ctx context.Context, name, id string, in any, a *runAnswer) error {
	res, evs, err := p.step(ctx, name, id, in)
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case err == nil:
		a.state, a.err = eventflow.FlowCompleted, nil
		a.out, _ = json.Marshal(res)
		p.events = append(p.events, evs...)
	case eventflow.IsRejection(eventflow.Fail(err)):
		a.state, a.err = eventflow.FlowRejected, err
	default:
		delete(p.runs, id)
		return err
	}
	return nil
}

func (p *inProcess) step(ctx context.Context, name, id string, in any) (any, []eventflow.EventInput, error) {
	f := step.Flow{Key: id + "/1", WorkflowID: id, Step: name}
	var evs []eventflow.EventInput
	one := func(ev *eventflow.EventInput) {
		if ev != nil {
			evs = append(evs, *ev)
		}
	}
	switch v := in.(type) {
	case courseflow.EnrollInput:
		res, ev, err := p.svc.StepEnroll(eventflow.WithActor(ctx, v.StudentID), f, v)
		one(ev)
		return res, evs, err
	case courseflow.WithdrawInput:
		res, ev, err := p.svc.StepWithdraw(ctx, f, v)
		one(ev)
		return res, evs, err
	case courseflow.CompleteInput:
		return p.svc.StepComplete(ctx, f, v)
	}
	return nil, nil, fmt.Errorf("unexpected input %T", in)
}

func (p *inProcess) Lookup(_ context.Context, id string) (eventflow.FlowStatus, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lookErr != nil {
		return eventflow.FlowStatus{}, p.lookErr
	}
	a, ok := p.runs[id]
	if !ok {
		return eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil
	}
	st := eventflow.FlowStatus{State: a.state, Memo: a.memo}
	if a.state == eventflow.FlowRejected {
		st.Rejection, _ = apperrors.As(a.err)
	}
	return st, nil
}

// answer is how the run id stands: its result once completed and the step's
// own refusal once rejected (both nil while it runs or when it never ran).
func (p *inProcess) answer(id string) (json.RawMessage, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a, ok := p.runs[id]
	if !ok {
		return nil, nil
	}
	return a.out, a.err
}

// run is the recorded run id (nil if never started).
func (p *inProcess) run(id string) *runAnswer {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.runs[id]
}

func (p *inProcess) types() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, e := range p.events {
		out = append(out, e.EventType)
	}
	return out
}

// enroll is POST /enrollments followed by the outcome: the enroll's refusal
// comes back as the step's own error, so the tests can check it.
func (e env) enroll(ctx context.Context, student, course uuid.UUID, key string) (enrollmentsvc.Accepted, error) {
	got, err := e.svc.Enroll(ctx, student, course, key)
	if err != nil {
		return got, err
	}
	_, err = e.runner.answer(courseflow.EnrollWorkflowID(got.EnrollmentID))
	return got, err
}

// withdraw is Withdraw with the withdrawal's refusal as its error.
func (e env) withdraw(ctx context.Context, student, id uuid.UUID) (uuid.UUID, error) {
	got, err := e.svc.Withdraw(ctx, student, id)
	if err != nil {
		return got, err
	}
	_, err = e.runner.answer(courseflow.WithdrawWorkflowID(got))
	return got, err
}

// remove is Remove with the removal's refusal as its error.
func (e env) remove(ctx context.Context, instructor, course, student uuid.UUID) (uuid.UUID, error) {
	got, err := e.svc.Remove(ctx, instructor, course, student)
	if err != nil {
		return got, err
	}
	_, err = e.runner.answer(courseflow.RemoveWorkflowID(got))
	return got, err
}

// complete is CompleteLesson with, for the last lesson, the completion's
// answer (its certificate) or its refusal as the error.
func (e env) complete(ctx context.Context, student, id, lesson uuid.UUID) (enrollmentsvc.LessonAccepted, courseflow.Completed, error) {
	got, err := e.svc.CompleteLesson(ctx, student, id, lesson)
	if err != nil || got.Status != enrollmentsvc.LessonCompleting {
		return got, courseflow.Completed{}, err
	}
	raw, err := e.runner.answer(courseflow.CompleteWorkflowID(got.EnrollmentID, lesson))
	var done courseflow.Completed
	if err == nil && len(raw) > 0 {
		err = json.Unmarshal(raw, &done)
	}
	return got, done, err
}
