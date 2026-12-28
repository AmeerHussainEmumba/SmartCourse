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

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	courseflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

func opts(attempts int32) workflow.ActivityOptions {
	return optsFrom(attempts, time.Second)
}

func optsFrom(attempts int32, first time.Duration) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: first, BackoffCoefficient: 2, MaximumInterval: 30 * time.Second, MaximumAttempts: attempts,
			NonRetryableErrorTypes: []string{eventflow.AppErrorType},
		},
	}
}

// Attempts per step. A rejection (a 4xx from the step: the draft is invalid,
// the run no longer owns the draft, the instructor may not publish) is never
// retried. VerifyAssets retries a missing asset a few times (an upload may
// still be finishing: 2, 4, 8 and 16 s apart); Promote and Release retry
// without limit, since they end the run. Worst case before Promote is about
// 4 minutes, well inside publishflow.Timeout (the deadline to begin Promote).
// RefreshCache, after Promote, gets 10 tries (about 2.5 minutes): giving up
// costs only a cold cache, never a wrong answer (see PublishCourseWorkflow).
const (
	attemptsStep    = 5
	attemptsAssets  = 5
	attemptsPromote = 0 // unlimited
	attemptsCache   = 10
	attemptsRelease = 0 // unlimited
)

// PublishCourseWorkflow runs Start, Validate, then VerifyAssets beside
// BuildOutline (the first failure cancels the other), then Promote. After
// Promote it runs RefreshCache beside the hand-off of course_published to a
// detached publish. Any failure before or in Promote runs Release (the draft
// is unlocked with the failed step and reason; the live version is untouched)
// and hands publish_failed off. A RefreshCache failure is logged only: the
// course is live and its event handed off.
//
// The run has no execution timeout (course-api starts it without one). A
// timeout could close the run after Promote committed and before
// course_published was handed off: the course would be live with no event,
// and nothing would recover it (the release job only sees drafts). Refusing
// Promote near the timeout would not close that gap: a commit whose answer is
// lost is retried past any margin, and the hand-off itself needs a workflow
// task after the commit. So the bound is a deadline checked here, before
// Promote begins (in.PromoteBy, the claim plus publishflow.Timeout): a run
// that reaches it is released instead. Once Promote has begun nothing stops
// the run, so a committed Promote is always handed off. A Promote that
// retries past ReleaseAfter (course-api down) races the release job under the
// draft lock: either Promote commits and the release changes nothing, or the
// release wins and Promote is refused as superseded.
//
// Drain before deploy: this changes the workflow's commands (no GetVersion
// gate; nothing is deployed yet).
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
	// A cancel that came while the pair ran is not always an error of the
	// pair: an activity that completes after the cancel request is recorded
	// as completed. Check before the point of no return.
	if err := ctx.Err(); err != nil {
		return publishflow.Promoted{}, fail(ctx, in, publishflow.ActivityPromote, err)
	}
	if !workflow.Now(ctx).Before(deadline(ctx, in)) {
		return publishflow.Promoted{}, fail(ctx, in, publishflow.ActivityPromote, errTooLate)
	}
	// The point of no return: Promote may commit, so it and the hand-off of its
	// event run on a disconnected context (a cancel cannot cut them off), and
	// Promote is retried without limit; a retry after a commit gets the stored
	// result and event back (flow_results). Only a rejection (no commit: the
	// run lost the draft, the instructor may not publish) is released.
	pctx, _ := workflow.NewDisconnectedContext(ctx)
	out, err := exec(pctx, publishflow.ActivityPromote, attemptsPromote, in)
	if err != nil {
		return publishflow.Promoted{}, fail(ctx, in, publishflow.ActivityPromote, err)
	}
	var res publishflow.Promoted
	var resErr error
	if len(out.Result) > 0 {
		resErr = json.Unmarshal(out.Result, &res)
	}
	// After the commit, RefreshCache runs beside the hand-off of
	// course_published (and the recheck). The hand-off never waits for it, so
	// a cache that cannot be refreshed never holds back or loses the event.
	// Search needs no step: it reads the live version's generated column, so
	// Promote's commit already updated it.
	var cache workflow.Future
	if resErr == nil {
		cache = workflow.ExecuteActivity(workflow.WithActivityOptions(pctx, opts(attemptsCache)), publishflow.ActivityRefreshCache, publishflow.CacheInput{
			CourseID: in.CourseID, VersionID: in.VersionID, PreviousVersionID: res.PreviousVersionID,
		})
	}
	if err := handOff(pctx, out); err != nil {
		return publishflow.Promoted{}, err
	}
	if resErr != nil {
		return publishflow.Promoted{}, resErr
	}
	if res.RemovedLessons {
		// Students who had done every lesson but the removed ones are now done:
		// a detached recheck completes them in batches.
		cctx := workflow.WithChildOptions(pctx, workflow.ChildWorkflowOptions{
			WorkflowID:        courseflow.RecheckWorkflowID(workflow.GetInfo(ctx).WorkflowExecution.ID),
			ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
			// Per run: the recheck's retry passes are runs of their own.
			WorkflowRunTimeout: courseflow.RecheckRunTimeout,
		})
		f := workflow.ExecuteChildWorkflow(cctx, courseflow.RecheckWorkflowName, courseflow.RecheckInput{CourseID: in.CourseID})
		if err := f.GetChildWorkflowExecution().Get(pctx, nil); err != nil {
			// The course is live; the publish succeeded. A student the recheck
			// would have completed is completed by their next lesson click.
			workflow.GetLogger(ctx).Error("recheck not started after a publish that removed lessons", "error", err)
		}
	}
	if err := cache.Get(pctx, nil); err != nil {
		// The course is live and its event handed off; the publish succeeded.
		// The catalogue reads the cache by version id and falls back to
		// Postgres on a miss, so the first reader warms the new key; the old
		// key is never read again and expires (outlinecache.TTL).
		workflow.GetLogger(ctx).Error("outline cache not refreshed after a publish", "error", err)
	}
	return res, nil
}

// errTooLate is the failure of a run that reached its deadline before
// Promote; its message is shown to the instructor.
var errTooLate = temporal.NewNonRetryableApplicationError("the publish did not finish in time", publishflow.FailureType, nil)

// deadline is when the run may no longer begin Promote: in.PromoteBy, or the
// run's start plus publishflow.Timeout when the input has none.
func deadline(ctx workflow.Context, in publishflow.Input) time.Time {
	if !in.PromoteBy.IsZero() {
		return in.PromoteBy
	}
	return workflow.GetInfo(ctx).WorkflowStartTime.Add(publishflow.Timeout)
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
	firstWait := []time.Duration{2 * time.Second, time.Second}
	for i, name := range names {
		o := optsFrom(attempts[i], firstWait[i])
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
	return eventflow.HandOffOutcomes(ctx, out)
}

// maxReason bounds a recorded reason.
const maxReason = 200

// shownCodes are the rejections whose message is written for the instructor.
var shownCodes = map[string]bool{
	"publish_invalid": true, "instructor_not_authorized": true, "course_archived": true, "publish_superseded": true,
}

// Reason is the instructor-facing reason of a failure: the message of a step
// failure (fixed vocabulary from the course service) or of a rejection whose
// code is in shownCodes; a fixed text otherwise, so no other text (a
// validation detail, an internal error) reaches the instructor.
func Reason(cause error) string {
	var appErr *temporal.ApplicationError
	if errors.As(cause, &appErr) {
		shown := appErr.Type() == publishflow.FailureType
		if appErr.Type() == eventflow.AppErrorType {
			var status int
			var code string
			shown = appErr.Details(&status, &code) == nil && shownCodes[code]
		}
		if m := appErr.Message(); shown && m != "" && len(m) <= maxReason {
			return m
		}
		if appErr.Type() == eventflow.AppErrorType {
			return "the publish was refused"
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
