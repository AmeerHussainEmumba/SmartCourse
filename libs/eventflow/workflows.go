package eventflow

import (
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// PublishRetry is the retry policy of the publish activity: no attempt limit,
// because a broker outage has no known end and the event must survive it, with a
// delay that starts at one second, doubles and stops growing at 30 seconds
// (the relay's own ceiling), so the backlog drains within about 30 seconds of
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

// PublishEventWorkflow publishes one event and nothing else. It is what HandOff
// starts; a workflow that is already asynchronous can call Publish directly.
func PublishEventWorkflow(ctx workflow.Context, in EventInput) error {
	return Publish(ctx, in)
}

// Publish runs the publish activity with the unlimited retry policy.
func Publish(ctx workflow.Context, in EventInput) error {
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, publishOptions()), ActivityPublishEvent, in).Get(ctx, nil)
}

// HandOff gives in to a detached PublishEventWorkflow and returns once Temporal
// has started it. The child outlives the calling workflow (parent close policy
// abandon), so the caller can finish, and a request that is waiting on it can
// answer, while the publish is still retrying. The child's id is the event id,
// so the same event is never handed off twice.
func HandOff(ctx workflow.Context, in EventInput) error {
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        "event-" + in.EventID.String(),
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	f := workflow.ExecuteChildWorkflow(cctx, PublishEventWorkflowName, in)
	return f.GetChildWorkflowExecution().Get(ctx, nil)
}
