// Relay handler registration (RFC §6.5's consumer table, §8.4). The function has
// the libs/delivery.HandlerFunc signature; unlike the other consumers it writes
// nothing in the idempotency transaction, because the effect happens in a
// workflow started idempotently from the event id (ADR-0037).
//
// The caller (course-worker's consumer wiring) registers Handlers() alongside
// the other modules' handlers.
package certificate

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
)

const consumerName = "certificate-issuer"

// Handlers returns the certificate issuer consumer. It issues nothing itself: it
// starts IssueCertificateWorkflow, whose id comes from the incoming event's id, so
// a redelivered event attaches to the run already in flight (ADR-0037). The
// certificate, its event and the retries are the workflow's.
func Handlers(starter eventflow.Starter) []delivery.Handler {
	return []delivery.Handler{
		delivery.NewHandler(consumerName, []string{"progress.course_completed"}, handleCourseCompleted(starter)),
	}
}

// handleCourseCompleted starts the certificate workflow for one completed
// enrollment.
//
// A malformed payload is returned as an error: the consumer retries and, once
// retries run out, parks the event in failed_events. An event that decodes but
// can never produce a certificate (unknown or withdrawn enrollment) still starts
// the workflow, whose step skips it with a logged reason: retrying cannot help,
// and failing it would hold the partition for no gain. Temporal being
// unreachable is an error too, so the consumer's own retry and parking apply.
func handleCourseCompleted(starter eventflow.Starter) delivery.HandlerFunc {
	return func(ctx context.Context, _ *gorm.DB, evt eventing.DecodedEvent) error {
		var payload struct {
			EnrollmentID uuid.UUID `json:"enrollment_id"`
			StudentID    uuid.UUID `json:"student_id"`
		}
		if err := json.Unmarshal(evt.Payload, &payload); err != nil {
			return fmt.Errorf("decode progress.course_completed payload: %w", err)
		}
		if payload.EnrollmentID == uuid.Nil || payload.StudentID == uuid.Nil {
			return fmt.Errorf("progress.course_completed payload (event %s) is missing enrollment_id or student_id", evt.EventID)
		}
		if err := starter.Start(ctx, courseflow.IssueCertificateWorkflowName, courseflow.IssueCertificateWorkflowID(evt.EventID),
			courseflow.IssueCertificateInput{EnrollmentID: payload.EnrollmentID, StudentID: payload.StudentID}); err != nil {
			return fmt.Errorf("start certificate workflow: %w", err)
		}
		slog.Debug("course_completed handled", slog.String("consumer", consumerName), slog.String("event_id", evt.EventID.String()))
		return nil
	}
}
