package eventflow

import (
	"encoding/json"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Outcome is what an activity that changes the database returns: the service's
// own result (for the caller waiting on the workflow, as JSON) and the event to
// publish, nil when the call changed nothing and so has no event.
type Outcome struct {
	Result json.RawMessage
	Event  *EventInput
	// Events are further events the same transaction produced (a lesson that
	// completes a course produces two); each is published like Event.
	Events []EventInput
}

// All lists every event of the outcome, Event first.
func (o Outcome) All() []EventInput { return o.all() }

// all lists every event of the outcome, Event first.
func (o Outcome) all() []EventInput {
	var evs []EventInput
	if o.Event != nil {
		evs = append(evs, *o.Event)
	}
	return append(evs, o.Events...)
}

// NewOutcome marshals result into an Outcome. result may be nil.
func NewOutcome(result any, ev *EventInput) (Outcome, error) {
	o := Outcome{Event: ev}
	if result == nil {
		return o, nil
	}
	b, err := json.Marshal(result)
	if err != nil {
		return Outcome{}, err
	}
	o.Result = b
	return o, nil
}

// ChangeRetry is the retry policy of a database activity a client is polling
// for (the status read of a 202): a quick, capped backoff and no attempt limit,
// because the activity is safe to repeat (Run returns a retry its own committed
// result) and giving up on a change that may have committed would lose its
// event. A rejection of the request (an AppError below 500, see Fail) is never
// retried: it ends the run, and the status read shows it.
var ChangeRetry = &temporal.RetryPolicy{
	InitialInterval:        500 * time.Millisecond,
	BackoffCoefficient:     2,
	MaximumInterval:        10 * time.Second,
	NonRetryableErrorTypes: []string{AppErrorType},
}

// Change runs the database activity activityName with in, hands the events it
// returns (if any), in order, to one detached publish, and returns the
// activity's result. It is the whole body of a synchronous flow: the workflow
// finishes as soon as the change has committed and the publish has been started,
// so the request waiting on it never waits for Kafka.
func Change(ctx workflow.Context, activityName string, in any) (json.RawMessage, error) {
	out, err := RunStep(ctx, activityName, in)
	if err != nil {
		return nil, err
	}
	if err := HandOffOutcomes(ctx, out); err != nil {
		return nil, err
	}
	return out.Result, nil
}

// RunStep runs the database activity activityName with in, with Change's options,
// and returns its outcome without publishing anything. A workflow that runs
// several steps whose events must reach Kafka in step order hands their outcomes
// to HandOffOutcomes together.
func RunStep(ctx workflow.Context, activityName string, in any) (Outcome, error) {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 15 * time.Second, RetryPolicy: ChangeRetry})
	var out Outcome
	if err := workflow.ExecuteActivity(actx, activityName, in).Get(ctx, &out); err != nil {
		return Outcome{}, err
	}
	return out, nil
}

// ChangeAsync is Change for a flow nobody waits on (a consumer-started flow): it
// publishes the event inside the workflow instead of handing it off.
func ChangeAsync(ctx workflow.Context, activityName string, in any) (json.RawMessage, error) {
	out, err := RunStep(ctx, activityName, in)
	if err != nil {
		return nil, err
	}
	for _, ev := range out.all() {
		if err := Publish(ctx, ev); err != nil {
			return nil, err
		}
	}
	return out.Result, nil
}
