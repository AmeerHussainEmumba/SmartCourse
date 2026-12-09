//go:build integration

// Regression guards from the second adversarial pass: attacks that HELD
// (docs/plans/week-3-findings-behaviour.md, "What held").
//
//	cd services/worker && go test -tags=integration -run TestAdversarial ./transport/
package eventbus_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// The hypothesis was that an event whose encoded record is larger than the broker
// accepts (here a 3 MiB name against the 1 MiB default) escapes
// classifyProduceError and is treated as a transient broker problem, which the
// workflow's publish step would retry for ever, blocking its flow. It does not:
// the publisher reports it as permanent (the activity then parks it) and a later,
// healthy event of the same aggregate is published.
func TestAdversarial_OversizeRecord_IsPermanentAndDoesNotBlockItsAggregate(t *testing.T) {
	s := newStack(t)
	agg := uuid.New()
	big := s.event(agg, effectType, map[string]any{"user_id": agg, "full_name": strings.Repeat("x", 3<<20)})
	err := s.publisher(5*time.Second).Publish(context.Background(), big)
	if err == nil {
		t.Fatal("the broker accepted a record far over its size limit")
	}
	if eventing.IsTransient(err) {
		t.Fatalf("an oversize record was classified as transient and would be retried for ever: %v", err)
	}
	s.write(agg, 1) // a small, healthy event of the same aggregate behind it
}
