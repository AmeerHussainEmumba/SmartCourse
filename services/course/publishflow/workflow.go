// SmartCourse's one Temporal workflow: course publishing (ADR-0009 "Temporal
// for publishing only", ADR-0025, ADR-0036). It holds only the deterministic
// orchestration: the activity graph, the retry policies and the failure
// semantics. It calls every activity BY NAME (contract.go) and imports no
// service code and no database. The workflow and the activities run in the
// same process, course-worker, on one task queue; the activities reach the
// database through the course service, the workflow never does.
//
// Determinism: the workflow function reads no clock, random source, environment
// or network, starts no goroutine and iterates no map; everything it does goes
// through the workflow package. Keep it so, and never rename a workflow or
// activity name or a DTO's JSON field without a versioning plan: running
// workflows replay against this code (see README, "Wire format").
package publishflow

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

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
// Registered under WorkflowName (see Register), which is also the
// string course.Service.Publish passes to client.ExecuteWorkflow: the two sides
// agree on the contract's constant instead of each hardcoding the name.
func PublishCourseWorkflow(ctx workflow.Context, in PublishWorkflowInput) error {
	validateCtx := workflow.WithActivityOptions(ctx, withRetry(noRetry))
	if err := workflow.ExecuteActivity(validateCtx, ActivityValidateMetadata, in.VersionID).Get(ctx, nil); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}

	verifyCtx := workflow.WithActivityOptions(ctx, withRetry(retry3x))
	verifyFuture := workflow.ExecuteActivity(verifyCtx, ActivityVerifyAssets, in.VersionID)
	computeFuture := workflow.ExecuteActivity(verifyCtx, ActivityComputeMetadata, in.VersionID)
	if err := verifyFuture.Get(ctx, nil); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}
	if err := computeFuture.Get(ctx, nil); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}

	outlineCtx := workflow.WithActivityOptions(ctx, withRetry(retry3x))
	var outline PublishOutline
	if err := workflow.ExecuteActivity(outlineCtx, ActivityBuildOutline, in.CourseID, in.VersionID).Get(ctx, &outline); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}

	indexCtx := workflow.WithActivityOptions(ctx, withRetry(retry5x))
	indexFuture := workflow.ExecuteActivity(indexCtx, ActivityIndexSearch, outline)
	warmCtx := workflow.WithActivityOptions(ctx, withRetry(retry3x))
	warmFuture := workflow.ExecuteActivity(warmCtx, ActivityWarmCache, outline)
	if err := indexFuture.Get(ctx, nil); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}
	if err := warmFuture.Get(ctx, nil); err != nil {
		return failPublish(ctx, in.VersionID, err)
	}

	promoteCtx := workflow.WithActivityOptions(ctx, withRetry(retry5x))
	var ev *eventflow.EventInput
	if err := workflow.ExecuteActivity(promoteCtx, ActivityPromoteAndPublish, in.CourseID, in.VersionID, in.OldVersionID, in.Title).Get(ctx, &ev); err != nil {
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

// ReleaseStalePublishWorkflow releases one stale `publishing` claim to
// publish_failed and hands course.publish_failed to a detached publish, so the
// reconciler that started it can read the outcome without waiting for Kafka.
func ReleaseStalePublishWorkflow(ctx workflow.Context, in ReleaseStaleInput) (ReleaseStaleResult, error) {
	var ev *eventflow.EventInput
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, withRetry(retry5x)), ActivityReleaseStalePublish, in).Get(ctx, &ev); err != nil {
		return ReleaseStaleResult{}, err
	}
	if ev == nil {
		return ReleaseStaleResult{}, nil
	}
	if err := eventflow.HandOff(ctx, *ev); err != nil {
		return ReleaseStaleResult{}, err
	}
	cleanupFailedPublish(ctx, in.VersionID)
	return ReleaseStaleResult{Released: true}, nil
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
	_ = workflow.ExecuteActivity(cleanCtx, ActivityCleanupFailedPublish, versionID).Get(ctx, nil)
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
	if err := workflow.ExecuteActivity(failCtx, ActivityMarkPublishFailed, versionID, reason, failedActivity).Get(ctx, &ev); err == nil && ev != nil {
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
	if errors.As(cause, &appErr) && appErr.Type() == FailureType {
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
