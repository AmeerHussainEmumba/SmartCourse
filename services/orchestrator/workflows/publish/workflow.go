// The course publishing workflow (ADR-0009, ADR-0025, ADR-0036, ADR-0039). It
// holds only the deterministic orchestration: the activity graph, the retry
// policies and the failure semantics. It calls every activity BY NAME (the
// names are in libs/contracts/publishflow) and imports no service code and no
// database. It runs in orchestrator-worker; each activity is an HTTP call to
// course-api's internal API, so the workflow never reaches a database.
//
// Determinism: the workflow function reads no clock, random source, environment
// or network, starts no goroutine and iterates no map; everything it does goes
// through the workflow package. Keep it so, and never rename a workflow or
// activity name or a DTO's JSON field without a versioning plan: running
// workflows replay against this code (see README, "Wire format").
package publish

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Retry counts below mirror RFC §7.4's activity table. RFC §21's D1
// ("Retry counts and backoff curves... settled by observed failure
// patterns") flags these as provisional starting points, not tuned final
// values — expect them to change once there's real publish traffic to
// observe.
var (
	noRetry     = &temporal.RetryPolicy{MaximumAttempts: 1}
	retry3x     = &temporal.RetryPolicy{MaximumAttempts: 3}
	retry5x     = &temporal.RetryPolicy{MaximumAttempts: 5}
	defaultOpts = workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}
)

// withRetry is the activity options for policy. The activities run on the
// workflow's own task queue, so no queue is set here.
func withRetry(policy *temporal.RetryPolicy) workflow.ActivityOptions {
	opts := defaultOpts
	opts.RetryPolicy = policy
	return opts
}

// PublishCourseWorkflow implements RFC §7.4's actvity graph:
//
//	ValidateMetadata -> {VerifyAssets, ComputeMetadata} -> BuildOutline -> {IndexSearch, WarmCache} -> PromoteAndPublish
//
// PromoteAndPublish is deliberately last and un-parallelized (RFC §7.4:
// "the only one whose effect students can observe" — everything before it
// operates on the draft or on derived stores students never see directly).
// On any activity's final failure, MarkPublishFailed records the error, then
// CleanupFailedPublish removes what the failed attempt left in the derived
// stores (its search-index row and its cache key), and the workflow returns the
// original error. Nothing before PromoteAndPublish touches the live version, so
// the cleanup never has to undo a visible change; it only leaves nothing behind
// (the leftovers were invisible, see cleanupFailedPublish).
//
// In each parallel pair the first failure wins: the sibling is cancelled and
// waited for before the failure path runs (runPair), so it can never write after
// the cleanup. That behaviour is behind workflow.GetVersion (cancelSiblingsVersion);
// a workflow that started before it keeps the old path, in which the sibling runs on.
//
// Registered under WorkflowName (see Register), which is also the
// string course.Service.Publish passes to client.ExecuteWorkflow: the two sides
// agree on the contract's constant instead of each hardcoding the name.
func PublishCourseWorkflow(ctx workflow.Context, in publishflow.PublishWorkflowInput) error {
	// A workflow that started before the sibling cancel existed replays the old
	// path (see cancelSiblings).
	cancelOnFailure := workflow.GetVersion(ctx, cancelSiblingsVersion, workflow.DefaultVersion, 1) != workflow.DefaultVersion

	validateCtx := workflow.WithActivityOptions(ctx, withRetry(noRetry))
	if err := workflow.ExecuteActivity(validateCtx, publishflow.ActivityValidateMetadata, in.VersionID).Get(ctx, nil); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}

	if cancelOnFailure {
		if err := runPair(ctx, [2]*temporal.RetryPolicy{retry3x, retry3x}, [2]string{publishflow.ActivityVerifyAssets, publishflow.ActivityComputeMetadata}, [2][]any{{in.VersionID}, {in.VersionID}}); err != nil {
			return failPublish(ctx, in.VersionID, err)
		}
	} else {
		verifyCtx := workflow.WithActivityOptions(ctx, withRetry(retry3x))
		verifyFuture := workflow.ExecuteActivity(verifyCtx, publishflow.ActivityVerifyAssets, in.VersionID)
		computeFuture := workflow.ExecuteActivity(verifyCtx, publishflow.ActivityComputeMetadata, in.VersionID)
		if err := verifyFuture.Get(ctx, nil); err != nil {
			return failPublish(ctx, in.VersionID, err)
		}
		if err := computeFuture.Get(ctx, nil); err != nil {
			return failPublish(ctx, in.VersionID, err)
		}
	}

	outlineCtx := workflow.WithActivityOptions(ctx, withRetry(retry3x))
	var outline publishflow.PublishOutline
	if err := workflow.ExecuteActivity(outlineCtx, publishflow.ActivityBuildOutline, in.CourseID, in.VersionID).Get(ctx, &outline); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}

	if cancelOnFailure {
		if err := runPair(ctx, [2]*temporal.RetryPolicy{retry5x, retry3x}, [2]string{publishflow.ActivityIndexSearch, publishflow.ActivityWarmCache}, [2][]any{{outline}, {outline}}); err != nil {
			return failPublish(ctx, in.VersionID, err)
		}
	} else {
		indexCtx := workflow.WithActivityOptions(ctx, withRetry(retry5x))
		indexFuture := workflow.ExecuteActivity(indexCtx, publishflow.ActivityIndexSearch, outline)
		warmCtx := workflow.WithActivityOptions(ctx, withRetry(retry3x))
		warmFuture := workflow.ExecuteActivity(warmCtx, publishflow.ActivityWarmCache, outline)
		if err := indexFuture.Get(ctx, nil); err != nil {
			return failPublish(ctx, in.VersionID, err)
		}
		if err := warmFuture.Get(ctx, nil); err != nil {
			return failPublish(ctx, in.VersionID, err)
		}
	}

	promoteCtx := workflow.WithActivityOptions(ctx, withRetry(retry5x))
	var ev *eventflow.EventInput
	if err := workflow.ExecuteActivity(promoteCtx, publishflow.ActivityPromoteAndPublish, in.CourseID, in.VersionID, in.OldVersionID, in.Title).Get(ctx, &ev); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}
	// The version is live: from here the publish has succeeded, whatever happens
	// to the event. Publishing it retries without limit while Kafka is down; an
	// event that cannot be published at all is parked or shows in the Temporal UI,
	// and does not turn a promoted course into a failed publish.
	if ev != nil {
		_ = eventflow.Publish(ctx, *ev)
	}
	return nil
}

// cancelSiblingsVersion is the workflow.GetVersion change id of the sibling
// cancel in the two parallel pairs: workflows that started before it was added
// replay the old path, which lets the sibling run on after the other one failed.
const cancelSiblingsVersion = "cancel-parallel-siblings"

// runPair runs two activities concurrently and returns the FIRST failure. When one
// fails the other is cancelled, and runPair returns only after the other has ended
// (WaitForCancellation), so the caller's failure path (MarkPublishFailed, then
// CleanupFailedPublish) never runs while a sibling can still write: a cancelled
// IndexSearch or WarmCache that wrote after the cleanup would leave the very
// leftovers the cleanup removes. The error returned is the first failure's, never
// the sibling's cancellation. If both succeed, runPair returns nil.
//
// An activity is cancelled at its next heartbeat, and these do not heartbeat, so a
// sibling that is already running ends when it finishes (bounded by its
// StartToCloseTimeout); one that has not started yet is cancelled at once. Only
// the wait is cancellable here: the parent context is untouched, so the failure
// path runs normally.
func runPair(ctx workflow.Context, policies [2]*temporal.RetryPolicy, names [2]string, args [2][]any) error {
	pairCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()

	var futures [2]workflow.Future
	for i, name := range names {
		opts := withRetry(policies[i])
		opts.WaitForCancellation = true
		futures[i] = workflow.ExecuteActivity(workflow.WithActivityOptions(pairCtx, opts), name, args[i]...)
	}

	var first error
	pending := len(futures)
	sel := workflow.NewSelector(ctx)
	for _, f := range futures {
		sel.AddFuture(f, func(f workflow.Future) {
			pending--
			if err := f.Get(ctx, nil); err != nil && first == nil {
				first = err
				cancel()
			}
		})
	}
	for pending > 0 {
		sel.Select(ctx)
	}
	return first
}

// ReleaseStalePublishWorkflow releases one stale `publishing` claim to
// publish_failed and hands course.publish_failed to a detached publish, so the
// reconciler that started it can read the outcome without waiting for Kafka.
func ReleaseStalePublishWorkflow(ctx workflow.Context, in publishflow.ReleaseStaleInput) (publishflow.ReleaseStaleResult, error) {
	var ev *eventflow.EventInput
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, withRetry(retry5x)), publishflow.ActivityReleaseStalePublish, in).Get(ctx, &ev); err != nil {
		return publishflow.ReleaseStaleResult{}, err
	}
	if ev == nil {
		return publishflow.ReleaseStaleResult{}, nil
	}
	if err := eventflow.HandOff(ctx, *ev); err != nil {
		return publishflow.ReleaseStaleResult{}, err
	}
	cleanupFailedPublish(ctx, in.VersionID)
	return publishflow.ReleaseStaleResult{Released: true}, nil
}

// cleanupVersion is the workflow.GetVersion change id of the cleanup step:
// workflows that started before it was added replay without it.
const cleanupVersion = "cleanup-failed-publish"

// cleanupFailedPublish removes what a failed publish of versionID left behind:
// the search-index row IndexSearch wrote and the cache key WarmCache wrote. Both
// were invisible (search joins on the promoted version and nothing reads the
// version's cache key until it is promoted), so this is tidiness, not safety.
// The activity itself refuses to touch anything unless the version is still
// publish_failed and not the course's promoted version. It is best-effort: a
// failure here is logged by Temporal and never changes the publish outcome.
func cleanupFailedPublish(ctx workflow.Context, versionID uuid.UUID) {
	if workflow.GetVersion(ctx, cleanupVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return
	}
	cleanCtx := workflow.WithActivityOptions(ctx, withRetry(retry5x))
	_ = workflow.ExecuteActivity(cleanCtx, publishflow.ActivityCleanupFailedPublish, versionID).Get(ctx, nil)
}

// failPublish records the failure (best-effort — a failure to even write
// the failure doesn't change what caused the publish to fail) and returns
// the original error as the workflow's result.
//
// The reason stored and emitted is a bounded, fixed-vocabulary string and
// never raw error text (S-08): it ends up in course_versions.publish_error,
// in course.publish_failed (kept by analytics) and in the instructor's email.
// The activities (in the course worker) report their failures as an
// ApplicationError of type FailureType whose message is a fixed
// vocabulary reason; that message is trusted, and only that one. Any
// other cause (a timeout, a panic, an error from an older worker version,
// whose text may embed a driver or storage error, Temporal's scheduledEventID
// noise or a Go type name) maps to a fixed string by kind.
func failPublish(ctx workflow.Context, versionID uuid.UUID, cause error) error {
	reason := safeReason(cause)
	// The name of the activity whose final failure ended the publish, for
	// course.publish_failed. Empty when the cause is not an activity failure.
	var failedActivity string
	var actErr *temporal.ActivityError
	if errors.As(cause, &actErr) {
		failedActivity = actErr.ActivityType().GetName()
	}
	failCtx := workflow.WithActivityOptions(ctx, withRetry(retry5x))
	var ev *eventflow.EventInput
	if err := workflow.ExecuteActivity(failCtx, publishflow.ActivityMarkPublishFailed, versionID, reason, failedActivity).Get(ctx, &ev); err == nil && ev != nil {
		_ = eventflow.Publish(ctx, *ev)
	}
	cleanupFailedPublish(ctx, versionID)
	return cause
}

// maxReasonLength bounds a trusted activity message; the vocabulary is far
// shorter, so this only guards against a future category that is not.
const maxReasonLength = 120

// safeReason is the publish-failure reason for cause, free of raw error text.
func safeReason(cause error) string {
	var appErr *temporal.ApplicationError
	if errors.As(cause, &appErr) && appErr.Type() == publishflow.FailureType {
		if m := appErr.Message(); m != "" && len(m) <= maxReasonLength {
			return m
		}
		return "internal_error"
	}
	var timeout *temporal.TimeoutError
	if errors.As(cause, &timeout) {
		return "timeout: the step took too long"
	}
	if temporal.IsCanceledError(cause) {
		return "canceled"
	}
	return "internal_error"
}
