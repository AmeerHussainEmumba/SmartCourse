// Package publishflow is the course publish workflow and what its two sides
// share: course-api starts it, course-worker runs it and its activities on one
// task queue. This file is the shared part: the workflow name, the task queue,
// the activity names and the DTOs the activities exchange.
//
// The workflow calls every activity by name and imports no database or service
// code. Names and JSON shapes here are wire format: Temporal stores them in
// workflow history, so changing one breaks workflows already running.
package publishflow

import "github.com/google/uuid"

// WorkflowName is the registered Temporal workflow type of the publish workflow.
// The starter passes it to client.ExecuteWorkflow and the orchestrating worker
// registers the workflow function under it.
const WorkflowName = "PublishCourseWorkflow"

// TaskQueue is the one task queue of the publish flow: the workflow and every
// activity run on it, served by course-worker. TEMPORAL_COURSE_TASK_QUEUE (libs/config)
// overrides it per deployment.
const TaskQueue = "course-flows"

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
)

// ActivityNames lists every activity in the order of the activity graph, for a
// worker that registers them one by one and for tests that check both sides
// agree.
func ActivityNames() []string {
	return []string{
		ActivityValidateMetadata, ActivityVerifyAssets, ActivityComputeMetadata, ActivityBuildOutline,
		ActivityIndexSearch, ActivityWarmCache, ActivityPromoteAndPublish, ActivityMarkPublishFailed,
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
