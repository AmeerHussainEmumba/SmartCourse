// Replay (determinism) tests for the registration workflows. Temporal's test
// environment does not expose the history it generates and no Temporal server is
// available to this module's tests, so the histories are BUILT here, event by
// event, the way a server records them (same approach and caveat as
// core/course/publishflow/replay_test.go: hand-built, not recorded). The SDK's
// replayer then re-executes the workflow against them and fails on nondeterminism.
//
// ADR-0038 replaced RegisterUserWorkflow (input: email, password hash...) with
// ActivateUserWorkflow (input: the user id). The old workflow name and its
// activity are not registered any more: registrations last seconds, so there is
// nothing to drain, and no hash-bearing code is kept for a replay that cannot
// happen. TestReplay_AnOldRegisterActivityIsNotProduced shows the workflow no
// longer schedules the old activity.
package identity_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

const queue = "identity-flows"

type historyBuilder struct {
	t      *testing.T
	events []*historypb.HistoryEvent
	now    time.Time
	dc     converter.DataConverter
}

func newBuilder(t *testing.T) *historyBuilder {
	return &historyBuilder{t: t, now: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC), dc: converter.GetDefaultDataConverter()}
}

func (b *historyBuilder) add(typ enumspb.EventType, attrs func(*historypb.HistoryEvent)) int64 {
	b.now = b.now.Add(time.Millisecond)
	ev := &historypb.HistoryEvent{EventId: int64(len(b.events) + 1), EventTime: timestamppb.New(b.now), EventType: typ}
	attrs(ev)
	b.events = append(b.events, ev)
	return ev.EventId
}

func (b *historyBuilder) payloads(args ...any) *commonpb.Payloads {
	p, err := b.dc.ToPayloads(args...)
	if err != nil {
		b.t.Fatalf("encode payloads: %v", err)
	}
	return p
}

func (b *historyBuilder) started(workflowType string, in any) {
	b.add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
			WorkflowType: &commonpb.WorkflowType{Name: workflowType},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: queue},
			Input:        b.payloads(in),
			Attempt:      1,
		}}
	})
}

func (b *historyBuilder) workflowTask() int64 {
	sched := b.add(enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{
			TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, StartToCloseTimeout: durationpb.New(10 * time.Second), Attempt: 1,
		}}
	})
	started := b.add(enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{ScheduledEventId: sched}}
	})
	return b.add(enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: sched, StartedEventId: started}}
	})
}

func (b *historyBuilder) schedule(wftCompleted int64, name string, args ...any) int64 {
	return b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
			ActivityId:                   strconv.Itoa(len(b.events) + 1),
			ActivityType:                 &commonpb.ActivityType{Name: name},
			TaskQueue:                    &taskqueuepb.TaskQueue{Name: queue},
			Input:                        b.payloads(args...),
			StartToCloseTimeout:          durationpb.New(15 * time.Second),
			WorkflowTaskCompletedEventId: wftCompleted,
		}}
	})
}

func (b *historyBuilder) complete(scheduled int64, result *commonpb.Payloads) {
	started := b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
	})
	b.add(enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: started, Result: result}}
	})
}

// handOff records eventflow.HandOffAll of evs: one detached child workflow,
// named after the first event, is initiated and then started.
func (b *historyBuilder) handOff(wftCompleted int64, evs ...eventflow.EventInput) {
	childID := "event-" + evs[0].EventID.String()
	initiated := b.add(enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes{StartChildWorkflowExecutionInitiatedEventAttributes: &historypb.StartChildWorkflowExecutionInitiatedEventAttributes{
			Namespace:                    "default",
			WorkflowId:                   childID,
			WorkflowType:                 &commonpb.WorkflowType{Name: eventflow.PublishEventWorkflowName},
			TaskQueue:                    &taskqueuepb.TaskQueue{Name: queue},
			Input:                        b.payloads(eventflow.Events(evs)),
			ParentClosePolicy:            enumspb.PARENT_CLOSE_POLICY_ABANDON,
			WorkflowTaskCompletedEventId: wftCompleted,
		}}
	})
	b.add(enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes{ChildWorkflowExecutionStartedEventAttributes: &historypb.ChildWorkflowExecutionStartedEventAttributes{
			Namespace: "default", InitiatedEventId: initiated,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: childID, RunId: uuid.NewString()},
			WorkflowType:      &commonpb.WorkflowType{Name: eventflow.PublishEventWorkflowName},
		}}
	})
}

func (b *historyBuilder) completeWorkflow(wftCompleted int64, result *commonpb.Payloads) {
	b.add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, func(e *historypb.HistoryEvent) {
		e.Attributes = &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: wftCompleted, Result: result}}
	})
}

func replayEvent(typ string, id uuid.UUID) eventflow.EventInput {
	return eventflow.EventInput{
		EventID: eventflow.EventID(id.String(), "Step", typ, id.String()), EventType: typ, AggregateType: "user", AggregateID: id, SchemaVersion: 1,
		Payload: []byte(`{}`), OccurredAt: time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC), Seq: 1,
	}
}

// outcome is what a database activity of eventflow stores: its result and the
// events it describes.
func outcome(b *historyBuilder, result any, evs ...eventflow.EventInput) *commonpb.Payloads {
	o, err := eventflow.NewOutcome(result, &evs[0])
	if err != nil {
		b.t.Fatal(err)
	}
	return b.payloads(o)
}

func activateHistory(t *testing.T, activityName string) *historypb.History {
	b := newBuilder(t)
	in := identityflow.ActivateInput{UserID: uuid.New()}
	b.started(identityflow.ActivateWorkflowName, in)
	ev := replayEvent("identity.user_registered", in.UserID)

	w1 := b.workflowTask()
	s := b.schedule(w1, activityName, in)
	b.complete(s, outcome(b, map[string]string{"user_id": in.UserID.String()}, ev))
	w2 := b.workflowTask()
	b.handOff(w2, ev)
	w3 := b.workflowTask()
	b.completeWorkflow(w3, b.payloads(map[string]string{"user_id": in.UserID.String()}))
	return &historypb.History{Events: b.events}
}

func bootstrapHistory(t *testing.T) *historypb.History {
	b := newBuilder(t)
	in := identityflow.BootstrapInput{UserID: uuid.New()}
	b.started(identityflow.BootstrapAdminWorkflowName, in)
	reg := replayEvent("identity.user_registered", in.UserID)
	role := replayEvent("identity.user_role_changed", in.UserID)

	w1 := b.workflowTask()
	s1 := b.schedule(w1, identityflow.ActivityActivateUser, identityflow.ActivateInput(in))
	b.complete(s1, outcome(b, map[string]string{"user_id": in.UserID.String()}, reg))
	w2 := b.workflowTask()
	s2 := b.schedule(w2, identityflow.ActivityChangeRole, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
	b.complete(s2, outcome(b, identityflow.RoleChanged{TokenVersion: 2}, role))
	w4 := b.workflowTask()
	b.handOff(w4, reg, role)
	w5 := b.workflowTask()
	s3 := b.schedule(w5, identityflow.ActivitySetSessionVersion, identityflow.TokenVersionInput{UserID: in.UserID, Version: 2})
	b.complete(s3, nil)
	w6 := b.workflowTask()
	b.completeWorkflow(w6, b.payloads(identityflow.RoleChanged{TokenVersion: 2}))
	return &historypb.History{Events: b.events}
}

func replay(t *testing.T, h *historypb.History) error {
	t.Helper()
	r := worker.NewWorkflowReplayer()
	identity.Register(r)
	return r.ReplayWorkflowHistory(nil, h)
}

func requireNondeterminism(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("replay accepted %s", what)
	}
	if !strings.Contains(err.Error(), "TMPRL1100") {
		t.Fatalf("replay of %s failed, but not as nondeterminism: %v", what, err)
	}
}

func TestReplay_ActivateUser_IsDeterministic(t *testing.T) {
	if err := replay(t, activateHistory(t, identityflow.ActivityActivateUser)); err != nil {
		t.Fatalf("replay of the activation history: %v", err)
	}
}

func TestReplay_BootstrapAdmin_IsDeterministic(t *testing.T) {
	if err := replay(t, bootstrapHistory(t)); err != nil {
		t.Fatalf("replay of the bootstrap history: %v", err)
	}
}

// The replayer can fail, and the old registration step is gone: a history that
// schedules RegisterUser (the activity of the workflow ADR-0038 replaced) does not
// match what ActivateUserWorkflow schedules.
func TestReplay_AnOldRegisterActivityIsNotProduced(t *testing.T) {
	requireNondeterminism(t, replay(t, activateHistory(t, "RegisterUser")), "a history that schedules the old RegisterUser activity")
}
