//go:build integration

// What this file checks, against real Postgres (RFC §18.2): that
// identity.user_registered and identity.user_profile_updated actually
// populate/update instructor_mirror through the registered consumer handlers
// (course.Handlers), exactly as a Kafka delivery runs them — not a direct call to
// UpsertInstructorMirror (that's instructor_mirror_integration_test.go's job),
// which would only prove the upsert works, not that handleUserRegistered /
// handleUserProfileUpdated correctly decode a real event's payload. Also checks
// that a malformed payload is treated as a genuine handler failure (the consumer
// retries it, then parks it) rather than silently succeeding with zero effect.
package course_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"gorm.io/gorm"

	courseconsumer "github.com/AmeerHussainEmumba/SmartCourse/core/course/consumers/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// handle delivers an event of eventType to every course handler registered for it,
// each in a transaction of its own as the consumer runs them, and returns the first
// error.
func handle(t *testing.T, db *gorm.DB, eventType string, aggregateID uuid.UUID, payload map[string]any, outboxID int64) error {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	evt := eventing.DecodedEvent{
		Seq: outboxID, EventID: uuid.New(), AggregateType: "user", AggregateID: aggregateID,
		EventType: eventType, SchemaVersion: 1, Payload: raw,
	}
	for _, h := range courseconsumer.Handlers() {
		if !h.EventTypes[eventType] {
			continue
		}
		if err := db.Transaction(func(tx *gorm.DB) error { return h.Handle(context.Background(), tx, evt) }); err != nil {
			return err
		}
	}
	return nil
}

func TestHandleUserRegistered_PopulatesInstructorMirror(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	userID := uuid.Must(uuid.NewV7())

	if err := handle(t, env.DB, "identity.user_registered", userID,
		map[string]any{"user_id": userID, "email": "a@example.com", "role": "instructor", "full_name": "Real Handler Name"}, 1); err != nil {
		t.Fatalf("handle identity.user_registered: %v", err)
	}
	var count int
	env.DB.Raw(`SELECT count(*) FROM instructor_mirror WHERE user_id = ? AND full_name = ?`, userID, "Real Handler Name").Row().Scan(&count)
	if count != 1 {
		t.Fatalf("instructor_mirror row for %s did not appear with the registered name", userID)
	}
}

func TestHandleUserProfileUpdated_UpdatesInstructorMirror(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	userID := uuid.Must(uuid.NewV7())

	// Seed the mirror row the way handleUserRegistered would have, at
	// last_event_id 0 — lower than the event's ordering number — so the update's
	// last_event_id guard (ADR-0024) doesn't reject it as out of order.
	if err := env.DB.Exec(`INSERT INTO instructor_mirror (user_id, full_name, last_event_id) VALUES (?, 'Old Name', 0)`, userID).Error; err != nil {
		t.Fatalf("seed instructor_mirror: %v", err)
	}
	if err := handle(t, env.DB, "identity.user_profile_updated", userID,
		map[string]any{"user_id": userID, "full_name": "Updated Via Handler"}, 5); err != nil {
		t.Fatalf("handle identity.user_profile_updated: %v", err)
	}
	var name string
	env.DB.Raw(`SELECT full_name FROM instructor_mirror WHERE user_id = ?`, userID).Row().Scan(&name)
	if name != "Updated Via Handler" {
		t.Fatalf("instructor_mirror row for %s did not reflect the profile_updated name (still %q)", userID, name)
	}
}

// TestHandleUserRegistered_MalformedPayload_FailsRatherThanSucceeding is the
// regression test for the class of bug this file exists to catch:
// instructor_mirror_integration_test.go calls UpsertInstructorMirror directly and
// would never notice if handleUserRegistered's own json.Unmarshal of a real
// event's payload were broken. A payload whose user_id isn't a valid UUID fails to
// decode into the handler's payload struct — the handler must return an error (so
// the consumer retries and then parks it), not silently succeed with no
// instructor_mirror row.
func TestHandleUserRegistered_MalformedPayload_FailsRatherThanSucceeding(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	aggID := uuid.Must(uuid.NewV7())

	if err := handle(t, env.DB, "identity.user_registered", aggID,
		map[string]any{"user_id": "not-a-uuid", "full_name": "Should Never Land"}, 1); err == nil {
		t.Fatal("a malformed payload was accepted; the handler must fail it")
	}
	var count int
	env.DB.Raw(`SELECT count(*) FROM instructor_mirror WHERE full_name = ?`, "Should Never Land").Row().Scan(&count)
	if count != 0 {
		t.Fatalf("expected no instructor_mirror row from a malformed payload, got %d", count)
	}
}
