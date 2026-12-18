// Package delivery is the consumer side of libs/eventing: the handler a Kafka
// consumer group runs for an event type, and Deliver, which applies one event and
// its processed_events marker in one transaction. It is the only part of
// libs/eventing that uses a database library (gorm), so the producer side
// (libs/eventing, libs/eventbus) can be linked by a binary that has no database,
// the orchestrator (ADR-0039 guardrail 1).
package delivery

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/logging"
)

// HandlerFunc processes one event for one named consumer. It receives tx
// so the handler's effect and the processed_events idempotency marker
// commit in the same transaction (RFC §6.6) — exactly-once from the
// consumer's perspective despite the outbox's at-least-once delivery.
type HandlerFunc func(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error

// Handler is one named consumer's reaction to a set of event types.
// Multiple Handlers can register for the same event type — RFC §6.5's
// consumer table shows real events read by several consumers each. The relay
// does not run them: libs/eventbus builds one Kafka consumer group per
// ConsumerName and runs the handler through Deliver.
type Handler struct {
	ConsumerName string
	EventTypes   map[string]bool
	Handle       HandlerFunc
	// Keyed marks a handler that makes a redelivered event harmless by its own
	// keys (a mirror's last_event_seq guard, an insert ON CONFLICT DO NOTHING):
	// no processed_events marker is read or written for it (redesign: no
	// processed_events table anywhere). Consumers move to keyed handlers as
	// their services are rebuilt.
	Keyed bool
}

func NewHandler(consumerName string, eventTypes []string, fn HandlerFunc) Handler {
	set := make(map[string]bool, len(eventTypes))
	for _, t := range eventTypes {
		set[t] = true
	}
	return Handler{ConsumerName: consumerName, EventTypes: set, Handle: fn}
}

// NewKeyedHandler is NewHandler for a handler that deduplicates by its own keys
// (see Handler.Keyed).
func NewKeyedHandler(consumerName string, eventTypes []string, fn HandlerFunc) Handler {
	h := NewHandler(consumerName, eventTypes, fn)
	h.Keyed = true
	return h
}

// eventLog is the logger for a line about one event: event_id (RFC §12.4) plus
// the trace_id and span_id of the active span when the observer started one.
// The observer's context logger already carries event_id; EventLogger does not
// add it twice.
func eventLog(ctx context.Context, evt eventing.DecodedEvent) *slog.Logger {
	return logging.EventLogger(ctx, evt.EventID.String())
}

// Handles reports whether h is registered for eventType.
func (h Handler) Handles(eventType string) bool { return h.EventTypes[eventType] }

// Deliver runs h for evt on db: RFC §6.6's idempotency rule, the code path
// the Kafka consumers use. In one transaction it skips an event the consumer
// already processed, otherwise runs the handler and writes the processed_events
// marker, so a replay cannot apply twice. A handler panic is recovered and
// returned as an error (the transaction rolls back). The Kafka consumers call
// this.
func Deliver(ctx context.Context, db *gorm.DB, h Handler, evt eventing.DecodedEvent) error {
	_, err := DeliverEvent(ctx, db, h, evt)
	return err
}

// DeliverEvent is Deliver that also reports whether the consumer had already
// processed the event (duplicate), in which case the handler did not run. The
// Kafka consumers count that as the "duplicate" outcome of event_processed_total.
func DeliverEvent(ctx context.Context, db *gorm.DB, h Handler, evt eventing.DecodedEvent) (duplicate bool, err error) {
	defer func() {
		if p := recover(); p != nil {
			eventLog(ctx, evt).Error("relay handler panicked",
				slog.String("consumer", h.ConsumerName), slog.Int64("event_seq", evt.Seq),
				slog.Any("panic", p), slog.String("stack", string(debug.Stack())))
			duplicate, err = false, fmt.Errorf("handler panic: %v", p)
		}
	}()
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if h.Keyed {
			return h.Handle(ctx, tx, evt)
		}
		var already int64
		if err := tx.Raw(`SELECT count(*) FROM processed_events WHERE consumer_name = ? AND event_id = ?`,
			h.ConsumerName, evt.EventID).Scan(&already).Error; err != nil {
			return err
		}
		if already > 0 {
			duplicate = true
			return nil // this consumer has already handled this event — no-op
		}
		if err := h.Handle(ctx, tx, evt); err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO processed_events (consumer_name, event_id) VALUES (?, ?)`,
			h.ConsumerName, evt.EventID).Error
	})
	if err != nil {
		duplicate = false
	}
	return duplicate, err
}
