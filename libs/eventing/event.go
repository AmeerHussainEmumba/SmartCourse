// Package eventing is the seam between Kafka and the handlers that act on events
// (ADR-0033, ADR-0037): the decoded event, the handler a consumer runs, the
// dead-letter record and sink, the Publisher interface that libs/eventbus
// implements, and Deliver, which applies one event and its processed_events
// marker in one transaction. This package imports no Kafka client.
//
// Events are published by Temporal workflows (libs/eventflow); there is no
// outbox and no relay. The package kept the name relay until ADR-0037 removed
// the relay engine it was named for.
package eventing

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/logging"
)

// DecodedEvent is an outbox row, decoded for handler consumption.
type DecodedEvent struct {
	Seq           int64
	EventID       uuid.UUID
	AggregateType string
	AggregateID   uuid.UUID
	EventType     string
	SchemaVersion int
	Payload       json.RawMessage
	OccurredAt    time.Time
	Attempts      int
	// TraceID/SpanID are the W3C trace context the writer recorded (RFC
	// §6.4); empty when the row had none. ActorID is nil for
	// system-originated events or rows written before migration 000003.
	TraceID string
	SpanID  string
	ActorID *uuid.UUID
}

// HandlerFunc processes one event for one named consumer. It receives tx
// so the handler's effect and the processed_events idempotency marker
// commit in the same transaction (RFC §6.6) — exactly-once from the
// consumer's perspective despite the outbox's at-least-once delivery.
type HandlerFunc func(ctx context.Context, tx *gorm.DB, evt DecodedEvent) error

// Handler is one named consumer's reaction to a set of event types.
// Multiple Handlers can register for the same event type — RFC §6.5's
// consumer table shows real events read by several consumers each. The relay
// does not run them: libs/eventbus builds one Kafka consumer group per
// ConsumerName and runs the handler through Deliver.
type Handler struct {
	ConsumerName string
	EventTypes   map[string]bool
	Handle       HandlerFunc
}

func NewHandler(consumerName string, eventTypes []string, fn HandlerFunc) Handler {
	set := make(map[string]bool, len(eventTypes))
	for _, t := range eventTypes {
		set[t] = true
	}
	return Handler{ConsumerName: consumerName, EventTypes: set, Handle: fn}
}

// eventLog is the logger for a line about one event: event_id (RFC §12.4) plus
// the trace_id and span_id of the active span when the observer started one.
// The observer's context logger already carries event_id; EventLogger does not
// add it twice.
func eventLog(ctx context.Context, evt DecodedEvent) *slog.Logger {
	return logging.EventLogger(ctx, evt.EventID.String())
}
