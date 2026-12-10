package eventflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// FailureType is the ApplicationError type of a publish that can never succeed
// and could not be parked.
const FailureType = "EventPublishFailure"

// Activities publishes events. Pub is libs/eventbus's Kafka publisher; Sink
// (optional) is where an unpublishable event is parked for audit-api to list and
// replay; Metrics (optional) counts every attempt.
type Activities struct {
	Pub     eventing.Publisher
	Sink    eventing.DeadLetterSink
	Metrics *telemetry.Metrics
	Logger  *slog.Logger
}

// PublishEvent publishes in and returns nil once the broker acknowledged it, or
// once an event that can never be published has been parked. A broker problem
// returns an error that Temporal retries: the activity's retry policy has no
// attempt limit, so an outage of any length delays the event and never loses it.
//
// A permanent failure (an event the codec cannot encode, a record the broker
// rejects) is parked, with the same record the relay used to write, and counts as
// done: the workflow must not loop on an event no retry can fix. With nowhere to
// park it the activity fails without retry, which shows in the Temporal UI and
// in event_publish_total{outcome="failed"}.
func (a *Activities) PublishEvent(ctx context.Context, in EventInput) error {
	evt := eventing.DecodedEvent{
		Seq: in.Seq, EventID: in.EventID, AggregateType: in.AggregateType, AggregateID: in.AggregateID,
		EventType: in.EventType, SchemaVersion: in.SchemaVersion, Payload: in.Payload,
		OccurredAt: in.OccurredAt, ActorID: in.ActorID,
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		evt.TraceID, evt.SpanID = sc.TraceID().String(), sc.SpanID().String()
	}
	attempt := int(activity.GetInfo(ctx).Attempt)
	evt.Attempts = attempt

	err := a.Pub.Publish(ctx, evt)
	switch {
	case err == nil:
		a.count(in.EventType, telemetry.PublishSent)
		return nil
	case eventing.IsTransient(err):
		a.count(in.EventType, telemetry.PublishRetry)
		a.log().Warn("event publish will be retried", slog.String("event_type", in.EventType), slog.String("event_id", in.EventID.String()), slog.Int("attempt", attempt), slog.Any("error", err))
		return err
	}

	if a.Sink != nil {
		if perr := a.Sink.Park(ctx, eventing.DeadLetter{Event: evt, Consumer: eventing.PublishConsumer, Err: err, Attempts: attempt}); perr != nil {
			// Not parked yet: retry, so the event is never dropped unparked.
			a.count(in.EventType, telemetry.PublishRetry)
			return fmt.Errorf("park unpublishable event: %w (publish error: %v)", perr, err)
		}
		a.count(in.EventType, telemetry.PublishParked)
		a.log().Error("event could not be published and was parked", slog.String("event_type", in.EventType), slog.String("event_id", in.EventID.String()), slog.Any("error", err))
		return nil
	}
	a.count(in.EventType, telemetry.PublishFailed)
	a.log().Error("event could not be published and there is no dead-letter store", slog.String("event_type", in.EventType), slog.String("event_id", in.EventID.String()), slog.Any("error", err))
	return temporal.NewNonRetryableApplicationError(errors.Join(errors.New("event not publishable"), err).Error(), FailureType, err)
}

func (a *Activities) count(eventType string, o telemetry.PublishOutcome) {
	if a.Metrics != nil {
		a.Metrics.EventPublished(eventType, o)
	}
}

func (a *Activities) log() *slog.Logger {
	if a.Logger != nil {
		return a.Logger
	}
	return slog.Default()
}
