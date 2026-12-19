// Package dispatcher is notification's Kafka consumer (notification-dispatcher):
// it keeps recipients current from identity's events and queues one delivery
// per mail an event causes. Keyed: recipients skip an event whose event_seq is
// not newer, and a delivery's primary key stops a mail being queued twice.
package dispatcher

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/domain"
	deliveryrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/delivery"
	recipientrepo "github.com/AmeerHussainEmumba/SmartCourse/core/notification/repository/recipient"
	deliveryservice "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

const consumerName = "notification-dispatcher"

// Handlers returns the consumer's handler.
func Handlers() []delivery.Handler {
	return []delivery.Handler{delivery.NewKeyedHandler(consumerName, []string{
		"identity.user_activated", "identity.user_role_changed",
		"enrollment.student_enrolled", "enrollment.student_withdrawn",
		"course.course_published", "course.publish_failed",
		"progress.course_completed", "progress.certificate_issued",
		"resync.user_state",
	}, handle)}
}

// payload holds every field any handled event may carry.
type payload struct {
	UserID       uuid.UUID `json:"user_id"`
	Email        string    `json:"email"`
	FullName     string    `json:"full_name"`
	Status       string    `json:"status"`
	StudentID    uuid.UUID `json:"student_id"`
	InstructorID uuid.UUID `json:"instructor_id"`
	Title        string    `json:"title"`
	CourseTitle  string    `json:"course_title"`
	Reason       string    `json:"reason"`
	FailedStep   string    `json:"failed_activity"`
}

func handle(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
	var p payload
	if err := json.Unmarshal(evt.Payload, &p); err != nil {
		return fmt.Errorf("decode %s payload: %w", evt.EventType, err)
	}
	queue := func(kind string, to uuid.UUID, params map[string]string) error {
		if to == uuid.Nil {
			return fmt.Errorf("%s without a recipient", evt.EventType)
		}
		// A delivery row is the mail's dedupe and is pruned after
		// deliveryservice.Retention: an event older than that (a late replay,
		// an offset reset) could mail twice, and its mail is stale anyway.
		if stale(evt.OccurredAt, time.Now()) {
			// Not silent: an admin replay of a mail event older than this
			// reports replayed, so the skip must be visible to whoever asks
			// why no mail went out.
			staleSkipped.Add(1)
			slog.WarnContext(ctx, "notification: mail not queued, the event is older than the delivery retention",
				slog.String("event_id", evt.EventID.String()), slog.String("event_type", evt.EventType),
				slog.String("kind", kind), slog.Time("occurred_at", evt.OccurredAt))
			return nil
		}
		_, _, tp := telemetry.InjectTraceContext(ctx)
		_, err := deliveryrepo.New(tx).Insert(ctx, domain.Key{EventID: evt.EventID, Kind: kind, RecipientID: to}, params, tp)
		return err
	}
	switch evt.EventType {
	case "identity.user_activated", "identity.user_role_changed", "resync.user_state":
		if p.UserID == uuid.Nil {
			return fmt.Errorf("%s without a user id", evt.EventType)
		}
		if err := recipientrepo.New(tx).Apply(ctx, domain.Recipient{UserID: p.UserID, Email: p.Email, FullName: p.FullName, Status: p.Status}, evt.Seq); err != nil {
			return err
		}
		if evt.EventType == "identity.user_activated" {
			return queue(domain.KindWelcome, p.UserID, map[string]string{})
		}
		return nil
	case "enrollment.student_enrolled":
		return queue(domain.KindEnrollmentConfirm, p.StudentID, map[string]string{"title": p.CourseTitle})
	case "enrollment.student_withdrawn":
		switch p.Reason {
		case "suspended", "user_deleted":
			return nil // the student is not active: no mail
		}
		return queue(domain.KindWithdrawn, p.StudentID, map[string]string{"title": p.CourseTitle, "reason": p.Reason})
	case "course.course_published":
		return queue(domain.KindCoursePublished, p.InstructorID, map[string]string{"title": p.Title})
	case "course.publish_failed":
		return queue(domain.KindPublishFailed, p.InstructorID, map[string]string{"title": p.Title, "failed_activity": p.FailedStep, "failure_reason": p.Reason})
	case "progress.course_completed":
		return queue(domain.KindCourseCompleted, p.StudentID, map[string]string{"title": p.CourseTitle})
	case "progress.certificate_issued":
		return queue(domain.KindCertificateIssued, p.StudentID, map[string]string{"title": p.CourseTitle})
	}
	return nil
}

// staleSkipped counts mails not queued because their event was stale.
var staleSkipped atomic.Int64

// StaleSkipped is how many mails were not queued because their event was older
// than the delivery retention (a late replay, an offset reset), since start.
func StaleSkipped() int64 { return staleSkipped.Load() }

// stale reports whether an event is too old to mail about: older than the
// delivery retention less a day, or with no usable time.
func stale(occurred, now time.Time) bool {
	return occurred.Year() < 2020 || now.Sub(occurred) > deliveryservice.Retention-24*time.Hour
}
