package course

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// EventPublishFailed is the event_type of the event published when a version ends in
// publish_failed (RFC §6.5 CoursePublishFailed).
const EventPublishFailed = "course.publish_failed"

// Bounds on the free-text fields of the event, so a pathological activity
// error cannot bloat Kafka or the permanent archive.
const (
	maxPublishFailedReason   = 500 // characters
	maxPublishFailedActivity = 100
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

// truncateRunes cuts s to at most n characters without splitting a UTF-8
// sequence and drops invalid bytes, so the payload stays valid for Protobuf
// string fields.
func truncateRunes(s string, n int) string {
	s = string([]rune(s)) // replaces invalid UTF-8 with U+FFFD
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}

// publishFailedEvent describes course.publish_failed for a version that has just
// moved to publish_failed. It runs on the transaction that performed the
// transition, so the transition and the event's ordering number and payload are
// one atomic fact; the workflow publishes the event afterwards (ADR-0037).
func (s *Service) publishFailedEvent(ctx context.Context, tx *gorm.DB, f step.Flow, versionID uuid.UUID, failedActivity, reason string) (eventflow.EventInput, error) {
	txRepo := s.repo.WithTx(tx)
	v, err := txRepo.GetVersionByID(ctx, versionID)
	if err != nil {
		return eventflow.EventInput{}, err
	}
	c, err := txRepo.GetCourseByID(ctx, v.CourseID)
	if err != nil {
		return eventflow.EventInput{}, err
	}
	return f.Event(ctx, tx, EventPublishFailed, "course", v.CourseID, PublishFailedPayload{
		CourseID: v.CourseID, VersionID: versionID, VersionNumber: v.VersionNumber,
		Title: v.Title, InstructorID: c.InstructorID,
		FailedActivity: truncateRunes(failedActivity, maxPublishFailedActivity),
		Reason:         truncateRunes(reason, maxPublishFailedReason),
		FailedAt:       time.Now().UTC(),
	}, nil)
}
