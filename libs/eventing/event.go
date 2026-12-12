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
	"encoding/json"
	"time"

	"github.com/google/uuid"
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
