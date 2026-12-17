package domain

import (
	"time"

	"github.com/google/uuid"
)

// EventPublishFailed is the event_type of the event published when a version ends in
// publish_failed (RFC §6.5 CoursePublishFailed).
const EventPublishFailed = "course.publish_failed"

// Bounds on the free-text fields of the event, so a pathological activity
// error cannot bloat Kafka or the permanent archive.
const (
	MaxPublishFailedReason   = 500 // characters
	MaxPublishFailedActivity = 100
)

// FailedActivityReconciler is the failed_activity of a publish the stale-publish
// reconciler released, where no workflow activity reported the failure.
const FailedActivityReconciler = "reconciler"

// PublishFailedPayload is course.v1.CoursePublishFailed (libs/events). The
// JSON names are the proto field names; TestPayloadContract_PublishFailed
// (libs/events/eventstest) keeps them in step. This module's production code
// does not import libs/events.
type PublishFailedPayload struct {
	CourseID       uuid.UUID `json:"course_id"`
	VersionID      uuid.UUID `json:"version_id"`
	VersionNumber  int       `json:"version_number"`
	Title          string    `json:"title"`
	InstructorID   uuid.UUID `json:"instructor_id"`
	FailedActivity string    `json:"failed_activity"`
	Reason         string    `json:"reason"`
	FailedAt       time.Time `json:"failed_at"`
}
