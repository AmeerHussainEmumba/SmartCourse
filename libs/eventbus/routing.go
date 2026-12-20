// Package eventbus is the Kafka side of the event transport (ADR-0029), shared
// by every service (docs/plans/microservices-split.md §4): it encodes an outbox
// row into the framed Envelope the topics carry and produces it (the relay's
// Publisher), decodes a consumed record back into the eventing.DecodedEvent the
// handlers take, and runs one consumer group per consumer name (Consumers),
// each also reading its own retry topic. libs/eventing stays free of any Kafka
// client; this package is the only place the two meet.
//
// The relay remains the only path from an outbox to Kafka (RFC §6.2): nothing
// here reads the outbox, and the Publisher is only ever called by the eventing. A
// service wires two independent things: eventing.New(db, p)
// (it takes no handler), and NewConsumers(cfg, handlers, db) for the events
// it consumes.
package eventbus

import (
	"fmt"
	"strings"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
)

// topicByPrefix is RFC §6.5: the topic follows the event type's prefix (the
// text before the first dot), not the outbox aggregate_type. progress.* events
// (course completion, certificate) are enrollment events and share
// enrollment.events with them, keyed by the enrollment id, so each
// enrollment's events stay in order.
var topicByPrefix = map[string]string{
	"identity":   topics.Identity,
	"course":     topics.Course,
	"enrollment": topics.Enrollment,
	"progress":   topics.Enrollment,
	"resync":     topics.Resync,
}

// TopicFor returns the topic an event type is published to.
func TopicFor(eventType string) (string, error) {
	prefix, _, ok := strings.Cut(eventType, ".")
	if !ok {
		return "", fmt.Errorf("eventbus: event type %q has no <domain>. prefix", eventType)
	}
	topic, ok := topicByPrefix[prefix]
	if !ok {
		return "", fmt.Errorf("eventbus: event type %q has no topic (unknown prefix %q)", eventType, prefix)
	}
	return topic, nil
}
