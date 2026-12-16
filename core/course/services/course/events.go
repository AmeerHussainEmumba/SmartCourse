package course

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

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
	return f.Event(ctx, tx, domain.EventPublishFailed, "course", v.CourseID, domain.PublishFailedPayload{
		CourseID: v.CourseID, VersionID: versionID, VersionNumber: v.VersionNumber,
		Title: v.Title, InstructorID: c.InstructorID,
		FailedActivity: truncateRunes(failedActivity, domain.MaxPublishFailedActivity),
		Reason:         truncateRunes(reason, domain.MaxPublishFailedReason),
		FailedAt:       time.Now().UTC(),
	}, nil)
}
