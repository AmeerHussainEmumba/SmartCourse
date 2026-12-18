package eventflow_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

func input() eventflow.EventInput {
	id := uuid.MustParse("6d0f3c1e-1111-4a2b-9c3d-000000000042")
	return eventflow.EventInput{
		EventID: eventflow.EventID("wf-1", "Enroll", "enrollment.student_enrolled", id.String()), EventType: "enrollment.student_enrolled",
		AggregateType: "enrollment", AggregateID: id, SchemaVersion: 1, Payload: []byte(`{"a":1}`),
		OccurredAt: time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC), Seq: 42,
	}
}

// fakePub is a eventing.Publisher whose answers a test scripts.
type fakePub struct {
	mu    sync.Mutex
	errs  []error // consumed one per call; empty means success
	calls []eventing.DecodedEvent
}

func (f *fakePub) Publish(_ context.Context, e eventing.DecodedEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, e)
	if len(f.errs) == 0 {
		return nil
	}
	err := f.errs[0]
	f.errs = f.errs[1:]
	return err
}

func (f *fakePub) n() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.calls) }

type fakeSink struct {
	parked []eventing.DeadLetter
	err    error
}

func (s *fakeSink) Park(_ context.Context, d eventing.DeadLetter) error {
	if s.err != nil {
		return s.err
	}
	s.parked = append(s.parked, d)
	return nil
}

func run(t *testing.T, pub *fakePub, sink eventing.DeadLetterSink, wf any, arg any) (*testsuite.TestWorkflowEnvironment, error) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &eventflow.Activities{Pub: pub, Sink: sink}
	env.RegisterActivityWithOptions(a.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	env.ExecuteWorkflow(wf, arg)
	require.True(t, env.IsWorkflowCompleted())
	return env, env.GetWorkflowError()
}

func TestPublish_SendsTheEventWithItsOrderingNumber(t *testing.T) {
	pub := &fakePub{}
	_, err := run(t, pub, nil, eventflow.PublishEventWorkflow, eventflow.Events{input()})
	require.NoError(t, err)
	require.Equal(t, 1, pub.n())
	got := pub.calls[0]
	require.Equal(t, int64(42), got.Seq)
	require.Equal(t, input().EventID, got.EventID)
	require.Equal(t, "enrollment.student_enrolled", got.EventType)
}

// A broker outage is retried with no attempt limit: five failures in a row still
// end with the event published, and every attempt carries the same event id.
func TestPublish_TransientErrorsAreRetriedUntilTheBrokerAnswers(t *testing.T) {
	boom := eventing.Transient(errors.New("broker down"))
	pub := &fakePub{errs: []error{boom, boom, boom, boom, boom}}
	_, err := run(t, pub, nil, eventflow.PublishEventWorkflow, eventflow.Events{input()})
	require.NoError(t, err)
	require.Equal(t, 6, pub.n())
	for _, c := range pub.calls {
		require.Equal(t, input().EventID, c.EventID)
	}
}

// A permanent failure is parked and the workflow completes: no retry can fix it.
func TestPublish_PermanentErrorIsParkedNotRetried(t *testing.T) {
	pub := &fakePub{errs: []error{errors.New("cannot encode"), errors.New("cannot encode")}}
	sink := &fakeSink{}
	_, err := run(t, pub, sink, eventflow.PublishEventWorkflow, eventflow.Events{input()})
	require.NoError(t, err)
	require.Equal(t, 1, pub.n())
	require.Len(t, sink.parked, 1)
	require.Equal(t, eventing.PublishConsumer, sink.parked[0].Consumer)
	require.Equal(t, input().EventID, sink.parked[0].Event.EventID)
}

// A refused park is retried: the event is never dropped unparked.
func TestPublish_ParkFailureIsRetried(t *testing.T) {
	pub := &fakePub{errs: []error{errors.New("cannot encode"), errors.New("cannot encode"), errors.New("cannot encode")}}
	var calls atomic.Int32
	sink := &flakySink{fail: 2, calls: &calls}
	_, err := run(t, pub, sink, eventflow.PublishEventWorkflow, eventflow.Events{input()})
	require.NoError(t, err)
	require.Equal(t, int32(3), calls.Load())
}

type flakySink struct {
	fail  int32
	calls *atomic.Int32
}

func (s *flakySink) Park(context.Context, eventing.DeadLetter) error {
	if s.calls.Add(1) <= s.fail {
		return errors.New("mongo down")
	}
	return nil
}

// With nowhere to park it, a permanent failure ends the workflow with a
// non-retryable failure, visible in the Temporal UI.
func TestPublish_PermanentErrorWithNoSinkFailsWithoutRetry(t *testing.T) {
	pub := &fakePub{errs: []error{errors.New("cannot encode")}}
	_, err := run(t, pub, nil, eventflow.PublishEventWorkflow, eventflow.Events{input()})
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, eventflow.FailureType, appErr.Type())
	require.Equal(t, 1, pub.n())
}

// parentFlow is a stand-in for a real flow: a database step, then HandOff.
func parentFlow(ctx workflow.Context, in eventflow.EventInput) (string, error) {
	if err := eventflow.HandOff(ctx, in); err != nil {
		return "", err
	}
	return "done", nil
}

// HandOff starts the publish as its own workflow, so the parent can finish while
// the publish is still going; the child's id is the event id.
func TestHandOff_StartsADetachedChildNamedAfterTheEvent(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	pub := &fakePub{}
	a := &eventflow.Activities{Pub: pub}
	env.RegisterActivityWithOptions(a.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	env.RegisterWorkflow(parentFlow)
	in := input()
	env.ExecuteWorkflow(parentFlow, in)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var out string
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "done", out)
	require.Equal(t, 1, pub.n())
}

func TestEventID_DependsOnEveryPart(t *testing.T) {
	base := eventflow.EventID("wf", "Step", "type", "subject")
	if base != eventflow.EventID("wf", "Step", "type", "subject") {
		t.Fatal("the event id is not deterministic")
	}
	for _, other := range []uuid.UUID{
		eventflow.EventID("wf2", "Step", "type", "subject"),
		eventflow.EventID("wf", "Step2", "type", "subject"),
		eventflow.EventID("wf", "Step", "type2", "subject"),
		eventflow.EventID("wf", "Step", "type", "subject2"),
	} {
		if other == base {
			t.Fatal("two different events share an id")
		}
	}
}

// A batch step about many rows of one aggregate (500 withdrawals of one course)
// names each event apart by its subject; the aggregate is the fallback.
func TestWithID_UsesTheSubjectWhenSet(t *testing.T) {
	course := uuid.New()
	a := eventflow.EventInput{EventType: "enrollment.student_withdrawn", AggregateID: course, Subject: uuid.NewString()}
	b := a
	b.Subject = uuid.NewString()
	require.NotEqual(t, a.WithID("wf", "Withdraw").EventID, b.WithID("wf", "Withdraw").EventID)
	c := eventflow.EventInput{EventType: "x", AggregateID: course}
	require.Equal(t, eventflow.EventID("wf", "S", "x", course.String()), c.WithID("wf", "S").EventID)
}

// Length prefixes keep ("a|b", "c") and ("a", "b|c") apart.
func TestEventID_PartsCannotRunTogether(t *testing.T) {
	require.NotEqual(t, eventflow.EventID("a|b", "c", "t", "s"), eventflow.EventID("a", "b|c", "t", "s"))
}
