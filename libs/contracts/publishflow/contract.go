// Package publishflow is what the course publish workflow's two sides share:
// course-api starts the workflow and serves its steps on its internal API, the
// orchestrator runs it (ADR-0039). This file holds the workflow and activity
// names, the internal paths and the inputs.
//
// Names and JSON shapes here are wire format: Temporal stores them in workflow
// history, so changing one breaks workflows already running.
package publishflow

import (
	"time"

	"github.com/google/uuid"
)

// Workflow names.
const (
	// WorkflowName publishes a course's draft (sequence doc, flow 7).
	WorkflowName = "PublishCourseWorkflow"
	// ReleaseWorkflowName unlocks a draft whose publish workflow is gone
	// (flow 8); course-worker starts it.
	ReleaseWorkflowName = "ReleasePublishWorkflow"
)

// TaskQueue is the default queue of the publish workflows and their steps
// (TEMPORAL_PUBLISH_FLOW_TASK_QUEUE); the orchestrator polls it.
const TaskQueue = "publish-flows"

// Activity names, one per step on course's internal API.
const (
	ActivityStart        = "PublishStart"
	ActivityValidate     = "PublishValidate"
	ActivityVerifyAssets = "PublishVerifyAssets"
	ActivityBuildOutline = "PublishBuildOutline"
	ActivityPromote      = "PublishPromote"
	ActivityRefreshCache = "PublishRefreshCache"
	ActivityRelease      = "PublishRelease"
)

// ActivityNames lists every step, for registration checks.
func ActivityNames() []string {
	return []string{ActivityStart, ActivityValidate, ActivityVerifyAssets, ActivityBuildOutline, ActivityPromote, ActivityRefreshCache, ActivityRelease}
}

// Internal API paths of the steps.
const (
	PathStart        = "/internal/v1/publish/start"
	PathValidate     = "/internal/v1/publish/validate"
	PathVerifyAssets = "/internal/v1/publish/verify-assets"
	PathBuildOutline = "/internal/v1/publish/build-outline"
	PathPromote      = "/internal/v1/publish/promote"
	PathRefreshCache = "/internal/v1/publish/refresh-cache"
	PathRelease      = "/internal/v1/publish/release"
)

// FailureType is the Temporal error type of a step failure the workflow records
// as the publish's failed step and reason (a missing asset, for example).
const FailureType = "PublishFailure"

// WorkflowID names a publish run: the draft and the request. A second click
// joins the run whose id is stored on the draft; a new request after it ended
// gets a new id, so its events get new ids.
func WorkflowID(draftID, requestID uuid.UUID) string {
	return "publish-" + draftID.String() + "-" + requestID.String()
}

// ReleaseWorkflowID names the release of a publish run, so the job that finds
// a stale lock twice starts one release.
func ReleaseWorkflowID(publishWorkflowID string) string { return "release-" + publishWorkflowID }

// Timeout is how long after its claim (publish_started_at) a publish run may
// still begin Promote; Input.PromoteBy is the claim plus Timeout. It is not a
// workflow execution timeout: the run has none, so a Promote that began in
// time and committed is always followed by the hand-off of course_published,
// however long its retries take. course-worker releases a draft still locked
// ReleaseAfter after its claim; by then the run either ended, or is in a
// Promote that the release races under the draft lock (one of the two wins,
// the other changes nothing).
const (
	Timeout      = 15 * time.Minute
	ReleaseAfter = Timeout + 2*time.Minute
)

// Input is the publish workflow's input and every step's: ids, never the
// content. The step checks that the calling run (the workflow id in its
// identity headers) still owns the draft's lock.
type Input struct {
	CourseID  uuid.UUID `json:"course_id" binding:"required"`
	VersionID uuid.UUID `json:"version_id" binding:"required"`
	// PromoteBy is the claim's publish_started_at plus Timeout: the workflow
	// does not begin Promote after it (the run is released instead). Zero
	// means the run's start time plus Timeout. The steps ignore it.
	PromoteBy time.Time `json:"promote_by,omitzero"`
}

// ReleaseInput unlocks the draft of WorkflowID's run and records the failed
// step and reason.
type ReleaseInput struct {
	CourseID   uuid.UUID `json:"course_id" binding:"required"`
	VersionID  uuid.UUID `json:"version_id" binding:"required"`
	WorkflowID string    `json:"workflow_id" binding:"required"`
	Step       string    `json:"step" binding:"required,max=64"`
	Reason     string    `json:"reason" binding:"required,max=200"`
}

// CacheInput is the RefreshCache step's input: the version Promote made live
// and the live version it replaced (nil on a first publish). The step writes
// the new version's outline key and drops the old one, but only while
// VersionID is still the course's live version.
type CacheInput struct {
	CourseID          uuid.UUID  `json:"course_id" binding:"required"`
	VersionID         uuid.UUID  `json:"version_id" binding:"required"`
	PreviousVersionID *uuid.UUID `json:"previous_version_id,omitempty"`
}

// Promoted is the Promote step's result.
type Promoted struct {
	// RemovedLessons says the publish removed lessons, so the recheck of active
	// enrollments has work (redesign PR 5).
	RemovedLessons bool `json:"removed_lessons"`
	// PreviousVersionID is the live version this publish replaced (nil on a
	// first publish). RefreshCache drops its outline key.
	PreviousVersionID *uuid.UUID `json:"previous_version_id,omitempty"`
}

// Released is the Release step's result.
type Released struct {
	// Released is false when the run no longer owned the draft's lock.
	Released bool `json:"released"`
}
