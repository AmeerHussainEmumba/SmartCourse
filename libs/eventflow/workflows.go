package eventflow

import (
	"bytes"
	"encoding/json"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// PublishRetry is the retry policy of the publish activity: no attempt limit,
// because a broker outage has no known end and the event must survive it, with a
// delay that starts at one second, doubles and stops growing at 30 seconds
// (the ceiling the removed relay used), so the backlog drains within about 30 seconds of
// Kafka coming back. Temporal records no history event per failed attempt, so
// a long outage does not grow the workflow's history.
var PublishRetry = &temporal.RetryPolicy{
	InitialInterval:        time.Second,
	BackoffCoefficient:     2,
	MaximumInterval:        30 * time.Second,
	MaximumAttempts:        0,
	NonRetryableErrorTypes: []string{FailureType},
}

// publishOptions are the activity options of one publish attempt: a produce
// timeout that fails a hung connection fast so the next attempt can start.
func publishOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{TaskQueue: publishActivityQueue, StartToCloseTimeout: 30 * time.Second, RetryPolicy: PublishRetry}
}

// publishActivityQueue is the task queue the publish activity is scheduled on;
// empty means the queue of the workflow calling it.
var publishActivityQueue string

// SetPublishActivityQueue makes every publish activity run on queue, served by a
// worker of its own with its own concurrency cap, so a Kafka outage (publish
// attempts that each hold a slot until the produce times out) cannot take the slots
// of the steps that change the database (ADR-0039). The orchestrator sets it once
// at start-up, before it serves any workflow. The name is part of what a running
// workflow has scheduled: change it only after a drain.
func SetPublishActivityQueue(queue string) { publishActivityQueue = queue }

// Events is the input of PublishEventWorkflow: the events of one outcome, in the
// order they must reach Kafka. It also decodes a lone EventInput, the input of a
// run started before a publish carried a whole outcome, as a list of one.
type Events []EventInput

// UnmarshalJSON accepts a JSON array of events or a single event object.
func (e *Events) UnmarshalJSON(b []byte) error {
	if t := bytes.TrimLeft(b, " \t\r\n"); len(t) > 0 && t[0] == '{' {
		var one EventInput
		if err := json.Unmarshal(b, &one); err != nil {
			return err
		}
		*e = Events{one}
		return nil
	}
	var many []EventInput
	if err := json.Unmarshal(b, &many); err != nil {
		return err
	}
	*e = many
	return nil
}

// PublishEventWorkflow publishes the events of one outcome, one after another in
// the given order: each publish retries without limit (PublishRetry) and the next
// starts only once it has succeeded, so a consumer never sees course_completed
// after certificate_issued or user_role_changed before user_activated. It is
// what HandOff and HandOffAll start; a workflow that is already asynchronous can
// call Publish directly.
func PublishEventWorkflow(ctx workflow.Context, in Events) error {
	for _, ev := range in {
		if err := Publish(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

// Publish runs the publish activity with the unlimited retry policy.
func Publish(ctx workflow.Context, in EventInput) error {
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, publishOptions()), ActivityPublishEvent, in).Get(ctx, nil)
}

// HandOff gives the single event in to a detached PublishEventWorkflow; it is
// HandOffAll of one event. Use HandOffAll (or HandOffOutcomes) when a step
// returned several events, never HandOff in a loop: separate publish workflows
// run in parallel and can reach Kafka in any order.
func HandOff(ctx workflow.Context, in EventInput) error {
	return HandOffAll(ctx, []EventInput{in})
}

// HandOffAll gives evs, the events of one outcome, to ONE detached
// PublishEventWorkflow that publishes them in order, and returns once Temporal
// has started it. The child outlives the calling workflow (parent close policy
// abandon), so the caller can finish, and a request that is waiting on it can
// answer, while the publish is still retrying. The child's id is "event-" + the
// first event's id (deterministic, as event ids are). A replay of the parent
// joins the child it started. A new run of the same parent id (a restart with
// RetryFailedRuns, a sweeper) starting it while the first child is still
// retrying gets "already started", which is success here: that child publishes
// the same events. If the first child has already finished, the new run starts
// another publish of the same event ids, which the keyed consumers absorb. No
// events, no child.
func HandOffAll(ctx workflow.Context, evs []EventInput) error {
	if len(evs) == 0 {
		return nil
	}
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        "event-" + evs[0].EventID.String(),
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	f := workflow.ExecuteChildWorkflow(cctx, PublishEventWorkflowName, Events(evs))
	if err := f.GetChildWorkflowExecution().Get(ctx, nil); err != nil && !temporal.IsWorkflowExecutionAlreadyStartedError(err) {
		return err
	}
	return nil
}

// HandOffOutcomes hands every event of outs, outcome by outcome and each
// outcome's Event first, to one detached publish (HandOffAll). A workflow whose
// steps must reach Kafka in step order (bootstrap admin: user_activated, then
// user_role_changed) runs the steps with RunStep and hands their outcomes off
// together.
func HandOffOutcomes(ctx workflow.Context, outs ...Outcome) error {
	var evs []EventInput
	for _, o := range outs {
		evs = append(evs, o.all()...)
	}
	return HandOffAll(ctx, evs)
}
