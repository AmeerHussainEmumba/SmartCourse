// Package step is the database side of a workflow step (ADR-0039): the Flow
// identity of one run of one step, Run (one transaction at most once per flow,
// with the result kept in flow_results), and the helpers that take the next
// event_seq and describe an event inside that transaction. A service's internal
// API endpoint uses it. It is the only part of libs/eventflow that uses a
// database library, so the orchestrator links libs/eventflow without one.
package step

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Flow is the identity of one run of one activity that changes the database.
// Key is the same on every retry of that activity; WorkflowID and Step (the
// activity's type name) name the events the activity produces (see
// eventflow.EventID). A service method receives a Flow instead of a Temporal
// context, so the service packages stay free of the SDK.
type Flow struct {
	Key        string
	WorkflowID string
	Step       string
}

// NewFlow is a Flow for a caller that is not an activity (a test, a one-off
// tool): every call is its own run and nothing is deduplicated.
func NewFlow() Flow {
	id := uuid.NewString()
	return Flow{Key: id, WorkflowID: id, Step: "direct"}
}

// PerWorkflow returns f keyed on its workflow id, its step and part instead of
// on the run: a later run of the same workflow id (started again after a
// failed, terminated or timed-out run, or continued as new) that calls the
// same step with the same part gets the result the first run stored, events
// included, so it hands off what a stopped run committed but never published.
// part tells apart the calls of one step within a workflow (a batch number);
// the caller must make it deterministic. Only for a step whose workflow id
// is never reused for a different decision.
func (f Flow) PerWorkflow(part string) Flow {
	f.Key = "workflow/" + f.WorkflowID + "/" + f.Step + "/" + part
	return f
}

// Event describes an event for the change tx is making, with the id this flow
// gives it. See NewEvent. A nil actor falls back to the user who started the
// flow (eventflow.ActorFrom), so the event keeps its actor_id.
func (f Flow) Event(ctx context.Context, tx *gorm.DB, eventType, aggregateType string, aggregateID uuid.UUID, payload any, actor *uuid.UUID) (eventflow.EventInput, error) {
	if actor == nil {
		if id, ok := eventflow.ActorFrom(ctx); ok {
			actor = &id
		}
	}
	e, err := NewEvent(ctx, tx, eventType, aggregateType, aggregateID, payload, actor)
	if err != nil {
		return eventflow.EventInput{}, err
	}
	return e.WithID(f.WorkflowID, f.Step), nil
}

// EventAbout is Event for an event whose subject is not its aggregate (see
// eventflow.EventInput.Subject): the id is built from subject, so the events of
// one step that touches many rows of one aggregate never share an id.
func (f Flow) EventAbout(ctx context.Context, tx *gorm.DB, eventType, aggregateType string, aggregateID, subject uuid.UUID, payload any, actor *uuid.UUID) (eventflow.EventInput, error) {
	if actor == nil {
		if id, ok := eventflow.ActorFrom(ctx); ok {
			actor = &id
		}
	}
	e, err := NewEvent(ctx, tx, eventType, aggregateType, aggregateID, payload, actor)
	if err != nil {
		return eventflow.EventInput{}, err
	}
	e.Subject = subject.String()
	return e.WithID(f.WorkflowID, f.Step), nil
}

// Run executes fn in one transaction at most once per Flow.Key: the first run
// stores what fn returned in flow_results in the same transaction, and every
// later run with the same key (Temporal retrying an activity whose
// acknowledgement was lost, or a second attempt racing the first after a
// timeout) returns the stored result without running fn again. An error from fn
// rolls everything back, stores nothing and is returned, so a failed attempt can
// be retried or fail the workflow as the caller decides.
//
// T must round-trip through JSON.
func Run[T any](ctx context.Context, db *gorm.DB, f Flow, fn func(tx *gorm.DB) (T, error)) (T, error) {
	var out T
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Serialise attempts of the same activity: a racing retry waits here until
		// the first attempt has committed, then finds its result.
		if err := tx.Exec(`SELECT pg_advisory_xact_lock(hashtextextended(?, 0))`, f.Key).Error; err != nil {
			return fmt.Errorf("lock flow %s: %w", f.Key, err)
		}
		var stored []byte
		switch err := tx.Raw(`SELECT result FROM flow_results WHERE key = ?`, f.Key).Row().Scan(&stored); {
		case err == nil:
			return json.Unmarshal(stored, &out)
		case !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("read flow result: %w", err)
		}
		v, err := fn(tx)
		if err != nil {
			return err
		}
		body, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("marshal flow result: %w", err)
		}
		if err := tx.Exec(`INSERT INTO flow_results (key, result) VALUES (?, ?) ON CONFLICT (key) DO NOTHING`, f.Key, body).Error; err != nil {
			return fmt.Errorf("store flow result: %w", err)
		}
		out = v
		return nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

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
// takes the ordering number and stamps the time, and leaves eventflow.EventID for the
// activity layer, which alone knows the workflow id (see eventflow.EventID). actor is the
// authenticated user behind the change, or nil for a system event.
func NewEvent(ctx context.Context, tx *gorm.DB, eventType, aggregateType string, aggregateID uuid.UUID, payload any, actor *uuid.UUID) (eventflow.EventInput, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return eventflow.EventInput{}, fmt.Errorf("marshal %s payload: %w", eventType, err)
	}
	seq, err := NextSeq(ctx, tx)
	if err != nil {
		return eventflow.EventInput{}, err
	}
	return eventflow.EventInput{
		EventType: eventType, AggregateType: aggregateType, AggregateID: aggregateID, SchemaVersion: 1,
		Payload: body, OccurredAt: time.Now().UTC(), Seq: seq, ActorID: actor,
	}, nil
}
