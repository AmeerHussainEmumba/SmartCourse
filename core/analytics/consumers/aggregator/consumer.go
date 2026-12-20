// Package aggregator is analytics' Kafka consumer (analytics-aggregator): it
// keeps the user, course and enrollment mirrors and records failed
// workflows. Keyed by last_event_seq and event ids, so there is no
// processed_events marker.
package aggregator

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	mirrorrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/mirror"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
)

const consumerName = "analytics-aggregator"

// Handlers returns the consumer's handler.
func Handlers() []delivery.Handler {
	return []delivery.Handler{delivery.NewKeyedHandler(consumerName, []string{
		"identity.user_activated", "identity.user_role_changed",
		"course.course_published", "course.course_archived", "course.course_unarchived", "course.course_deleted",
		"course.publish_failed",
		"enrollment.student_enrolled", "enrollment.student_withdrawn", "progress.course_completed",
		"resync.user_state", "resync.course_state", "resync.enrollment_state",
	}, handle)}
}

type payload struct {
	UserID       uuid.UUID  `json:"user_id"`
	Role         string     `json:"role"`
	Status       string     `json:"status"`
	CourseID     uuid.UUID  `json:"course_id"`
	InstructorID *uuid.UUID `json:"instructor_id"`
	EnrollmentID uuid.UUID  `json:"enrollment_id"`
	StudentID    uuid.UUID  `json:"student_id"`
	EnrolledAt   *time.Time `json:"enrolled_at"`
	CompletedAt  *time.Time `json:"completed_at"`
	FailedStep   string     `json:"failed_activity"`
	Reason       string     `json:"reason"`
	FailedAt     *time.Time `json:"failed_at"`
}

func handle(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
	var p payload
	if err := json.Unmarshal(evt.Payload, &p); err != nil {
		return fmt.Errorf("decode %s payload: %w", evt.EventType, err)
	}
	m := mirrorrepo.New(tx)
	if p.CourseID == uuid.Nil && evt.EventType != "identity.user_activated" && evt.EventType != "identity.user_role_changed" &&
		evt.EventType != "resync.user_state" && evt.EventType != "course.publish_failed" {
		return fmt.Errorf("%s without a course id", evt.EventType)
	}
	enrollment := func(status string) error {
		if p.EnrollmentID == uuid.Nil {
			return fmt.Errorf("%s without an enrollment id", evt.EventType)
		}
		if err := m.LockCourse(ctx, p.CourseID); err != nil {
			return err
		}
		if gone, err := m.CourseDeleted(ctx, p.CourseID); err != nil || gone {
			return err // a late event of a deleted course
		}
		e := mirrorrepo.Enrollment{
			EnrollmentID: p.EnrollmentID, CourseID: p.CourseID, StudentID: p.StudentID, Status: status,
			EnrolledAt: p.EnrolledAt, CompletedAt: p.CompletedAt,
		}
		if evt.EventType == "resync.enrollment_state" {
			// The owner's full state: it overwrites every column.
			return m.ApplyEnrollmentState(ctx, e, evt.Seq)
		}
		return m.ApplyEnrollment(ctx, e, evt.Seq)
	}
	switch evt.EventType {
	case "resync.course_state":
		if err := m.LockCourse(ctx, p.CourseID); err != nil {
			return err
		}
		if err := m.ApplyCourseState(ctx, p.CourseID, p.InstructorID, p.Status, evt.Seq); err != nil {
			return err
		}
		if p.Status == "deleted" {
			return m.DeleteCourseEnrollments(ctx, p.CourseID)
		}
		return nil
	case "resync.enrollment_state":
		return enrollment(p.Status)
	case "identity.user_activated", "identity.user_role_changed", "resync.user_state":
		if p.UserID == uuid.Nil {
			return fmt.Errorf("%s without a user id", evt.EventType)
		}
		return m.ApplyUser(ctx, p.UserID, p.Role, p.Status, evt.Seq)
	case "course.course_published":
		return m.PublishCourse(ctx, p.CourseID, p.InstructorID, evt.Seq)
	case "course.course_unarchived":
		return m.SetCourseStatus(ctx, p.CourseID, "live", evt.Seq)
	case "course.course_archived":
		return m.SetCourseStatus(ctx, p.CourseID, "archived", evt.Seq)
	case "course.course_deleted":
		if err := m.LockCourse(ctx, p.CourseID); err != nil {
			return err
		}
		if err := m.DeleteCourse(ctx, p.CourseID, evt.Seq); err != nil {
			return err
		}
		return m.DeleteCourseEnrollments(ctx, p.CourseID)
	case "course.publish_failed":
		at := evt.OccurredAt
		if p.FailedAt != nil {
			at = *p.FailedAt
		}
		var cid *uuid.UUID
		if p.CourseID != uuid.Nil {
			cid = &p.CourseID
		}
		return m.RecordFailure(ctx, evt.EventID, "publish", cid, p.FailedStep, p.Reason, at)
	case "enrollment.student_enrolled":
		return enrollment("active")
	case "enrollment.student_withdrawn":
		return enrollment("withdrawn")
	case "progress.course_completed":
		return enrollment("completed")
	}
	return nil
}
