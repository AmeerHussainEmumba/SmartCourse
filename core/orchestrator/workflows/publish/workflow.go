// Package publish is the course publish workflow (sequence doc, flows 7 and 8),
// run by the orchestrator. Every step is an activity that calls one step on
// course's internal API; the workflow only orders them, records a failure with
// Release, and hands the events to detached publishes. It never sees course
// content: its input and every step's are ids.
package publish

import (
	"encoding/json"
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

func opts(attempts int32) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 30 * time.Second, MaximumAttempts: attempts,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	}
}

// Attempts per step. A rejection (a 4xx from the step: the draft is invalid,
// the run no longer owns the draft, the instructor may not publish) is never
// retried. VerifyAssets retries a missing asset a few times (an upload may
// still be finishing); Promote and Release retry long, since they end the run.
const (
	attemptsStep    = 5
	attemptsAssets  = 3
	attemptsPromote = 10
	attemptsRelease = 0 // unlimited, within the run's execution timeout
)

// PublishCourseWorkflow runs Start, Validate, then VerifyAssets beside
// BuildOutline (the first failure cancels the other), then Promote, and hands
// course_published to a detached publish. Any failure runs Release (the draft
// is unlocked with the failed step and reason; the live version is untouched)
// and hands publish_failed off.
func PublishCourseWorkflow(ctx workflow.Context, in publishflow.Input) (publishflow.Promoted, error) {
	run := func(name string, attempts int32) error {
		_, err := exec(ctx, name, attempts, in)
		return err
	}
	if err := run(publishflow.ActivityStart, attemptsStep); err != nil {
		return publishflow.Promoted{}, fail(ctx, in, publishflow.ActivityStart, err)
	}
	if err := run(publishflow.ActivityValidate, attemptsStep); err != nil {
		return publishflow.Promoted{}, fail(ctx, in, publishflow.ActivityValidate, err)
	}
	if step, err := pair(ctx, in); err != nil {
		return publishflow.Promoted{}, fail(ctx, in, step, err)
	}
	out, err := exec(ctx, publishflow.ActivityPromote, attemptsPromote, in)
	if err != nil {
		return publishflow.Promoted{}, fail(ctx, in, publishflow.ActivityPromote, err)
	}
	var res publishflow.Promoted
	if len(out.Result) > 0 {
		if err := json.Unmarshal(out.Result, &res); err != nil {
			return publishflow.Promoted{}, err
		}
	}
	if err := handOff(ctx, out); err != nil {
		return res, err
	}
	return res, nil
}

func exec(ctx workflow.Context, name string, attempts int32, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts(attempts)), name, in).Get(ctx, &out)
	return out, err
}

// pair runs VerifyAssets and BuildOutline at once; the first failure cancels
// the other and is returned with its step.
func pair(ctx workflow.Context, in publishflow.Input) (string, error) {
	pctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	names := []string{publishflow.ActivityVerifyAssets, publishflow.ActivityBuildOutline}
	attempts := []int32{attemptsAssets, attemptsStep}
	sel := workflow.NewSelector(ctx)
	var failedStep string
	var first error
	for i, name := range names {
		o := opts(attempts[i])
		o.WaitForCancellation = true
		f := workflow.ExecuteActivity(workflow.WithActivityOptions(pctx, o), name, in)
		sel.AddFuture(f, func(f workflow.Future) {
			if err := f.Get(ctx, nil); err != nil && first == nil {
				first, failedStep = err, name
				cancel()
			}
		})
	}
	for range names {
		sel.Select(ctx)
	}
	return failedStep, first
}

// fail runs Release for the failed step and hands publish_failed off, then
// returns the original error. Release runs on a disconnected context, so a
// cancelled run still unlocks the draft.
func fail(ctx workflow.Context, in publishflow.Input, step string, cause error) error {
	rctx, _ := workflow.NewDisconnectedContext(ctx)
	out, err := exec(rctx, publishflow.ActivityRelease, attemptsRelease, publishflow.ReleaseInput{
		CourseID: in.CourseID, VersionID: in.VersionID, WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID,
		Step: step, Reason: Reason(cause),
	})
	if err == nil {
		err = handOff(rctx, out)
	}
	if err != nil {
		workflow.GetLogger(ctx).Error("publish release failed; the stale-publish job will release the draft", "error", err)
	}
	return cause
}

func handOff(ctx workflow.Context, out eventflow.Outcome) error {
	for _, ev := range out.All() {
		if err := eventflow.HandOff(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

// maxReason bounds a recorded reason.
const maxReason = 200

// Reason is the instructor-facing reason of a failure: the message the course
// service gave for a rejection or a step failure, a fixed text otherwise (an
// internal error's text never reaches the instructor).
func Reason(cause error) string {
	var appErr *temporal.ApplicationError
	if errors.As(cause, &appErr) && (appErr.Type() == eventflow.AppErrorType || appErr.Type() == publishflow.FailureType) {
		if m := appErr.Message(); m != "" && len(m) <= maxReason {
			return m
		}
	}
	var timeout *temporal.TimeoutError
	switch {
	case errors.As(cause, &timeout):
		return "the step took too long"
	case temporal.IsCanceledError(cause):
		return "the publish was cancelled"
	}
	return "an internal error"
}

// ReleasePublishWorkflow is the release of a publish run that is gone (the
// stale-publish job starts it): the Release step, then publish_failed.
func ReleasePublishWorkflow(ctx workflow.Context, in publishflow.ReleaseInput) (publishflow.Released, error) {
	out, err := exec(ctx, publishflow.ActivityRelease, attemptsRelease, in)
	if err != nil {
		return publishflow.Released{}, err
	}
	var res publishflow.Released
	if len(out.Result) > 0 {
		if err := json.Unmarshal(out.Result, &res); err != nil {
			return res, err
		}
	}
	return res, handOff(ctx, out)
}
