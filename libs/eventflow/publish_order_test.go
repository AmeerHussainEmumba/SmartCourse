package eventflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// eventOfType is input() as another event of the same step.
func eventOfType(t string) eventflow.EventInput {
	ev := input()
	ev.EventType = t
	ev.EventID = eventflow.EventID("wf-1", "CompleteLesson", t, ev.AggregateID.String())
	return ev
}

func publishedTypes(p *fakePub) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, c := range p.calls {
		out = append(out, c.EventType)
	}
	return out
}

// orderEnv registers the publish workflow and activity and records every child
// workflow the parent starts.
func orderEnv(t *testing.T, pub *fakePub, sink eventing.DeadLetterSink) (*testsuite.TestWorkflowEnvironment, *[]string) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &eventflow.Activities{Pub: pub, Sink: sink}
	env.RegisterActivityWithOptions(a.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	var children []string
	env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
		children = append(children, info.WorkflowExecution.ID)
	})
	return env, &children
}

// One step's outcome goes to ONE detached publish, named after its first event,
// which publishes the events in the order the step returned them, each only
// after the one before it was acknowledged (a broker outage on the first holds
// the others back).
func TestChange_OneDetachedPublishPerOutcomeInOrder(t *testing.T) {
	transient := eventing.Transient(errors.New("broker down"))
	pub := &fakePub{errs: []error{transient, transient}}
	first, second, third := eventOfType("enrollment.lesson_completed"), eventOfType("enrollment.course_completed"), eventOfType("certificate.issued")
	env, children := orderEnv(t, pub, nil)
	env.RegisterActivityWithOptions(func(context.Context, struct{ Name string }) (eventflow.Outcome, error) {
		o, err := eventflow.NewOutcome(map[string]bool{"ok": true}, &first)
		o.Events = []eventflow.EventInput{second, third}
		return o, err
	}, activity.RegisterOptions{Name: "DoChange"})
	env.RegisterWorkflow(changeFlow)

	env.ExecuteWorkflow(changeFlow, struct{ Name string }{"x"})
	require.NoError(t, env.GetWorkflowError())
	var out json.RawMessage
	require.NoError(t, env.GetWorkflowResult(&out))
	require.JSONEq(t, `{"ok":true}`, string(out))

	require.Equal(t, []string{"event-" + first.EventID.String()}, *children, "one publish workflow per outcome, named after its first event")
	require.Equal(t, []string{
		first.EventType, first.EventType, first.EventType, // two transient failures, then acknowledged
		second.EventType, third.EventType,
	}, publishedTypes(pub))
}

// bootstrapFlow stands in for a workflow whose two steps must reach Kafka in step
// order: it hands both outcomes to one publish.
func bootstrapFlow(ctx workflow.Context) error {
	a, err := eventflow.RunStep(ctx, "Activate", nil)
	if err != nil {
		return err
	}
	b, err := eventflow.RunStep(ctx, "Promote", nil)
	if err != nil {
		return err
	}
	return eventflow.HandOffOutcomes(ctx, a, b)
}

func TestHandOffOutcomes_TwoStepsOnePublishInStepOrder(t *testing.T) {
	pub := &fakePub{}
	activated, promoted := eventOfType("identity.user_activated"), eventOfType("identity.user_role_changed")
	env, children := orderEnv(t, pub, nil)
	env.RegisterActivityWithOptions(func(context.Context) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(nil, &activated)
	}, activity.RegisterOptions{Name: "Activate"})
	env.RegisterActivityWithOptions(func(context.Context) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(nil, &promoted)
	}, activity.RegisterOptions{Name: "Promote"})
	env.RegisterWorkflow(bootstrapFlow)

	env.ExecuteWorkflow(bootstrapFlow)
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{"event-" + activated.EventID.String()}, *children)
	require.Equal(t, []string{activated.EventType, promoted.EventType}, publishedTypes(pub))
}

// An outcome with no events starts no publish workflow.
func TestHandOffAll_NoEventsNoChild(t *testing.T) {
	pub := &fakePub{}
	env, children := orderEnv(t, pub, nil)
	env.RegisterActivityWithOptions(func(context.Context, struct{ Name string }) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(nil, nil)
	}, activity.RegisterOptions{Name: "DoChange"})
	env.RegisterWorkflow(changeFlow)
	env.ExecuteWorkflow(changeFlow, struct{ Name string }{"x"})
	require.NoError(t, env.GetWorkflowError())
	require.Empty(t, *children)
	require.Zero(t, pub.n())
}

// An event that can never be published and has nowhere to be parked fails the
// publish workflow there: the events after it are not published out of order.
func TestPublishEventWorkflow_StopsAtAnUnpublishableEvent(t *testing.T) {
	pub := &fakePub{errs: []error{errors.New("record rejected")}}
	env, _ := orderEnv(t, pub, nil)
	env.ExecuteWorkflow(eventflow.PublishEventWorkflow, eventflow.Events{eventOfType("a.first"), eventOfType("a.second")})
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{"a.first"}, publishedTypes(pub))
}

// A parked event counts as done, so the rest of the outcome still goes out.
func TestPublishEventWorkflow_ContinuesAfterAParkedEvent(t *testing.T) {
	pub := &fakePub{errs: []error{errors.New("record rejected")}}
	sink := &fakeSink{}
	env, _ := orderEnv(t, pub, sink)
	env.ExecuteWorkflow(eventflow.PublishEventWorkflow, eventflow.Events{eventOfType("a.first"), eventOfType("a.second")})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{"a.first", "a.second"}, publishedTypes(pub))
	require.Len(t, sink.parked, 1)
}

// The input of a publish started before one publish carried a whole outcome (a
// lone event) still decodes, as a list of one.
func TestEvents_DecodesALoneEvent(t *testing.T) {
	ev := input()
	one, err := json.Marshal(ev)
	require.NoError(t, err)
	var got eventflow.Events
	require.NoError(t, json.Unmarshal(one, &got))
	require.Len(t, got, 1)
	require.Equal(t, ev.EventID, got[0].EventID)

	many, err := json.Marshal(eventflow.Events{ev, eventOfType("x.y")})
	require.NoError(t, err)
	got = nil
	require.NoError(t, json.Unmarshal(many, &got))
	require.Len(t, got, 2)
	require.NotEqual(t, uuid.Nil, got[1].EventID)
}

// twiceHandedOff hands the same outcome off twice, as a new run of the same
// parent id does while the first run's publish is still retrying: the second
// start finds the child id running.
func twiceHandedOff(ctx workflow.Context, evs []eventflow.EventInput) error {
	if err := eventflow.HandOffAll(ctx, evs); err != nil {
		return err
	}
	return eventflow.HandOffAll(ctx, evs)
}

// A publish already running under the child id counts as handed off: the
// second start returns nil, and the events go out once (from the first child).
func TestHandOffAll_ChildAlreadyRunningIsSuccess(t *testing.T) {
	transient := eventing.Transient(errors.New("broker down"))
	pub := &fakePub{errs: []error{transient, transient, transient}}
	ev := eventOfType("identity.user_activated")
	env, children := orderEnv(t, pub, nil)
	env.RegisterWorkflow(twiceHandedOff)

	env.ExecuteWorkflow(twiceHandedOff, []eventflow.EventInput{ev})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{"event-" + ev.EventID.String()}, *children, "the second start joined the running child")
	// The event went out once: three refused attempts and one acknowledged, all
	// from the one child. A second publish would add calls.
	require.Equal(t, 4, pub.n())
	pub.mu.Lock()
	defer pub.mu.Unlock()
	for _, c := range pub.calls {
		require.Equal(t, ev.EventID, c.EventID)
	}
	require.Empty(t, pub.errs, "every refusal was consumed before the acknowledged attempt")
}
