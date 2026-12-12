// Package publishflow is the course publish workflow and what its two sides
// share: course-api starts it, course-worker runs it and its activities on one
// task queue. This file is the shared part: the workflow name, the task queue,
// the activity names and the DTOs the activities exchange.
//
// The workflow calls every activity by name and imports no database or service
// code. Names and JSON shapes here are wire format: Temporal stores them in
// workflow history, so changing one breaks workflows already running.
package publishflow

import (
	"time"

	"github.com/google/uuid"
)

// WorkflowName is the registered Temporal workflow type of the publish workflow.
// The starter passes it to client.ExecuteWorkflow and the orchestrating worker
// registers the workflow function under it.
const WorkflowName = "PublishCourseWorkflow"

// ReleaseStaleWorkflowName is the registered type of the workflow the
// stale-publish reconciler starts to release one stale claim and publish the
// resulting course.publish_failed. ActivityReleaseStalePublish is its one
// database step.
const (
	ReleaseStaleWorkflowName    = "ReleaseStalePublishWorkflow"
	ActivityReleaseStalePublish = "ReleaseStalePublish"
)

// TaskQueue is the default task queue of the publish flow: the workflow and its
// steps run on it, served by the orchestrator (ADR-0039). TEMPORAL_PUBLISH_FLOW_TASK_QUEUE
// (libs/config) overrides it per deployment. The orchestrator's Kafka publish
// activity runs on a queue of its own (TEMPORAL_PUBLISH_TASK_QUEUE).
const TaskQueue = "publish-flows"

// The activity names, as registered by the activity worker and as the workflow
// calls them. They equal the method names of the activity implementation, so a
// struct registered with RegisterActivity answers to them unchanged.
const (
	ActivityValidateMetadata  = "ValidateMetadata"
	ActivityVerifyAssets      = "VerifyAssets"
	ActivityComputeMetadata   = "ComputeMetadata"
	ActivityBuildOutline      = "BuildOutline"
	ActivityIndexSearch       = "IndexSearch"
	ActivityWarmCache         = "WarmCache"
	ActivityPromoteAndPublish = "PromoteAndPublish"
	ActivityMarkPublishFailed = "MarkPublishFailed"
	// ActivityCleanupFailedPublish removes what a failed publish left in the
	// derived stores (its search-index row and its cache key). Best-effort and
	// idempotent; the workflow never waits on its outcome.
	ActivityCleanupFailedPublish = "CleanupFailedPublish"
)

// ActivityNames lists every activity in the order of the activity graph, for a
// worker that registers them one by one and for tests that check both sides
// agree.
func ActivityNames() []string {
	return []string{
		ActivityValidateMetadata, ActivityVerifyAssets, ActivityComputeMetadata, ActivityBuildOutline,
		ActivityIndexSearch, ActivityWarmCache, ActivityPromoteAndPublish, ActivityMarkPublishFailed,
		ActivityCleanupFailedPublish,
	}
}

// FailureType is the Temporal ApplicationError type an activity uses for a
// failure whose message is already a bounded, fixed-vocabulary reason. The
// workflow trusts the message of an error of this type, and only that one, when
// it records why a publish failed.
const FailureType = "PublishFailure"

// PublishWorkflowInput is the workflow's sole parameter: plain,
// JSON-serializable data only (Temporal marshals workflow arguments).
type PublishWorkflowInput struct {
	CourseID     uuid.UUID
	VersionID    uuid.UUID
	OldVersionID *uuid.UUID
	Title        string
}

// ReleaseStaleInput is the stale claim ReleaseStalePublishWorkflow releases: the
// version, and the workflow id and claim time the reconciler read, which guard the
// release against a claim that changed since.
type ReleaseStaleInput struct {
	VersionID  uuid.UUID
	WorkflowID string
	StartedAt  *time.Time
	Reason     string
}

// ReleaseStaleResult says whether the release changed the version. False means
// the guard failed (the publish finished, failed or was claimed again meanwhile).
type ReleaseStaleResult struct{ Released bool }

// PublishOutline is BuildOutline's result and IndexSearch/WarmCache's input (RFC
// §7.4): everything about a draft needed to index it for search and warm its
// detail cache, assembled once rather than twice. DetailJSON is the
// pre-marshaled course detail response WarmCache writes verbatim into Redis, so
// a cache hit never re-serializes anything.
type PublishOutline struct {
	CourseID        uuid.UUID
	VersionID       uuid.UUID
	VersionNumber   int
	Slug            string
	Title           string
	Description     string
	InstructorName  string
	Category        *string
	Level           *string
	Tags            []string
	EnrollmentCount int
	DetailJSON      []byte
}
