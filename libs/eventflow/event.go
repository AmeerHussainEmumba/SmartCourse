package eventflow

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

// NextSeq takes the next number from the schema's event_seq on tx. The role's
// search_path selects the service's own sequence, exactly as it selects its own
// tables. Take it inside the transaction that makes the change.
func NextSeq(ctx context.Context, tx *gorm.DB) (int64, error) {
	var n int64
	if err := tx.WithContext(ctx).Raw(`SELECT nextval('event_seq')`).Scan(&n).Error; err != nil {
		return 0, fmt.Errorf("take event_seq: %w", err)
	}
	return n, nil
}

// NewEvent describes an event for the change tx is making: it marshals payload,
// takes the ordering number and stamps the time, and leaves EventID for the
// activity layer, which alone knows the workflow id (see EventID). actor is the
// authenticated user behind the change, or nil for a system event.
func NewEvent(ctx context.Context, tx *gorm.DB, eventType, aggregateType string, aggregateID uuid.UUID, payload any, actor *uuid.UUID) (EventInput, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return EventInput{}, fmt.Errorf("marshal %s payload: %w", eventType, err)
	}
	seq, err := NextSeq(ctx, tx)
	if err != nil {
		return EventInput{}, err
	}
	return EventInput{
		EventType: eventType, AggregateType: aggregateType, AggregateID: aggregateID, SchemaVersion: 1,
		Payload: body, OccurredAt: time.Now().UTC(), Seq: seq, ActorID: actor,
	}, nil
}

// WithID returns e with its EventID set from the workflow run that produces it.
func (e EventInput) WithID(workflowID string) EventInput {
	e.EventID = EventID(workflowID, e.EventType)
	return e
}
