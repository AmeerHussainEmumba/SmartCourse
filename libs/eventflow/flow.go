package eventflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"gorm.io/gorm"
)

// Flow is the identity of one run of one activity that changes the database.
// Key is the same on every retry of that activity; WorkflowID names the event
// the activity produces (see EventID). A service method receives a Flow instead
// of a Temporal context, so the service packages stay free of the SDK.
type Flow struct {
	Key        string
	WorkflowID string
}

// FlowOf is the Flow of the activity running in ctx.
func FlowOf(ctx context.Context) Flow {
	i := activity.GetInfo(ctx)
	return Flow{
		Key:        i.WorkflowExecution.ID + "/" + i.WorkflowExecution.RunID + "/" + i.ActivityID,
		WorkflowID: i.WorkflowExecution.ID,
	}
}

// NewFlow is a Flow for a caller that is not an activity (a test, a one-off
// tool): every call is its own run and nothing is deduplicated.
func NewFlow() Flow {
	id := uuid.NewString()
	return Flow{Key: id, WorkflowID: id}
}

// Event describes an event for the change tx is making, with the id this flow
// gives it. See NewEvent. A nil actor falls back to the user who started the
// flow (ActorFrom), so the event keeps its actor_id.
func (f Flow) Event(ctx context.Context, tx *gorm.DB, eventType, aggregateType string, aggregateID uuid.UUID, payload any, actor *uuid.UUID) (EventInput, error) {
	if actor == nil {
		if id, ok := ActorFrom(ctx); ok {
			actor = &id
		}
	}
	e, err := NewEvent(ctx, tx, eventType, aggregateType, aggregateID, payload, actor)
	if err != nil {
		return EventInput{}, err
	}
	return e.WithID(f.WorkflowID), nil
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

// pruneBatch bounds one DELETE, like the other maintenance prunes.
const pruneBatch = 1000

// PruneResults deletes flow_results rows older than olderThan and returns how
// many it removed. A row is only needed while Temporal can still retry the
// activity that wrote it, so olderThan must comfortably exceed the namespace's
// workflow retention. olderThan must be positive.
func PruneResults(ctx context.Context, db *gorm.DB, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("eventflow: PruneResults retention must be positive")
	}
	cutoff := time.Now().UTC().Add(-olderThan)
	var total int64
	for {
		res := db.WithContext(ctx).Exec(`
			DELETE FROM flow_results WHERE key IN (
				SELECT key FROM flow_results WHERE created_at < ? ORDER BY created_at LIMIT ?
			)`, cutoff, pruneBatch)
		if res.Error != nil {
			return total, fmt.Errorf("prune flow_results: %w", res.Error)
		}
		total += res.RowsAffected
		if res.RowsAffected < pruneBatch {
			return total, nil
		}
		if err := ctx.Err(); err != nil {
			return total, err
		}
	}
}
