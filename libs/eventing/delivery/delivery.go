// Package delivery is the consumer side of libs/eventing: the handler a Kafka
// consumer group runs for an event type, and Deliver, which applies one event in
// one transaction. Every handler is idempotent by its own keys (a mirror's
// last_event_seq guard, an insert ON CONFLICT DO NOTHING, an archive keyed by
// event id): there is no processed_events table (schema redesign). It is the only part of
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

// HandlerFunc processes one event for one named consumer, in tx. Delivery is
// at least once, so a handler must make a redelivered event harmless by its
// own keys.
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
}

func NewHandler(consumerName string, eventTypes []string, fn HandlerFunc) Handler {
	set := make(map[string]bool, len(eventTypes))
	for _, t := range eventTypes {
		set[t] = true
	}
	return Handler{ConsumerName: consumerName, EventTypes: set, Handle: fn}
}

// NewKeyedHandler is NewHandler (every handler deduplicates by its own keys);
// the name stays for the consumers written while both kinds existed.
func NewKeyedHandler(consumerName string, eventTypes []string, fn HandlerFunc) Handler {
	return NewHandler(consumerName, eventTypes, fn)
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

// Deliver runs h for evt on db in one transaction. A handler panic is
// recovered and returned as an error (the transaction rolls back). The Kafka
// consumers call this.
func Deliver(ctx context.Context, db *gorm.DB, h Handler, evt eventing.DecodedEvent) error {
	_, err := DeliverEvent(ctx, db, h, evt)
	return err
}

// DeliverEvent is Deliver; duplicate is always false now that no marker is
// kept (a redelivery is absorbed by the handler's own keys). It stays for the
// consumers' outcome metrics.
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
		return h.Handle(ctx, tx, evt)
	})
	return false, err
}
