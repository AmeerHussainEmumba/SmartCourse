package publishflow

import (
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// The internal API of the publish flow (ADR-0039): the steps the course service
// owns and the orchestrator calls. Each is one POST on course-api's internal
// listener, one business step, one transaction in the course schema. The activity
// names above are unchanged; an activity is now an HTTP call to the path below.
// Request and response types are here so the orchestrator never imports the
// course service.
const (
	PathValidateMetadata     = "/internal/v1/publish/validate-metadata"
	PathVerifyAssets         = "/internal/v1/publish/verify-assets"
	PathComputeMetadata      = "/internal/v1/publish/compute-metadata"
	PathBuildOutline         = "/internal/v1/publish/build-outline"
	PathIndexSearch          = "/internal/v1/publish/index-search"
	PathWarmCache            = "/internal/v1/publish/warm-cache"
	PathPromoteAndPublish    = "/internal/v1/publish/promote-and-publish"
	PathMarkPublishFailed    = "/internal/v1/publish/mark-publish-failed"
	PathCleanupFailedPublish = "/internal/v1/publish/cleanup-failed-publish"
	PathReleaseStalePublish  = "/internal/v1/publish/release-stale-publish"
)

// VersionRequest names a course version: ValidateMetadata, VerifyAssets,
// ComputeMetadata and CleanupFailedPublish take just that.
type VersionRequest struct {
	VersionID uuid.UUID `json:"version_id" binding:"required"`
}

// BuildOutlineRequest is the input of BuildOutline.
type BuildOutlineRequest struct {
	CourseID  uuid.UUID `json:"course_id" binding:"required"`
	VersionID uuid.UUID `json:"version_id" binding:"required"`
}

// PromoteRequest is the input of PromoteAndPublish.
type PromoteRequest struct {
	CourseID     uuid.UUID  `json:"course_id" binding:"required"`
	VersionID    uuid.UUID  `json:"version_id" binding:"required"`
	OldVersionID *uuid.UUID `json:"old_version_id"`
	Title        string     `json:"title"`
}

// MarkFailedRequest is the input of MarkPublishFailed.
type MarkFailedRequest struct {
	VersionID      uuid.UUID `json:"version_id" binding:"required"`
	Reason         string    `json:"reason"`
	FailedActivity string    `json:"failed_activity"`
}

// Empty is the answer of a step with nothing to return.
type Empty struct{}

// EventResponse is the answer of a step that may describe an event for the
// workflow to publish (nil: the call made no change).
type EventResponse struct {
	Event *eventflow.EventInput `json:"event"`
}
