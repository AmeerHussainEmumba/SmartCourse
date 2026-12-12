package eventing

import (
	"context"
	"errors"
)

// PublishConsumer is the DeadLetter.Consumer of an event the publish step gave up
// publishing (the value "relay" is kept: parked records already carry it), as opposed to a named handler's consumer.
const PublishConsumer = "relay"

// DeadLetter is an event something gave up on: the relay after its publish
// retry budget, or a Kafka consumer after its own.
type DeadLetter struct {
	Event DecodedEvent
	// Consumer is the handler's ConsumerName (the consumer group in Kafka
	// mode), or PublishConsumer when publishing itself failed.
	Consumer string
	// Err is the last error.
	Err error
	// History is the error of every attempt, in order, when the caller kept
	// them (the Kafka consumer does). Empty means only Err is known.
	History []error
	// Attempts is how many tries were made.
	Attempts int
}

// DeadLetterSink durably parks events that were given up on (RFC §6.9,
// ADR-0031). Park returns nil only once the event is stored: the caller drops
// the event only after that, and keeps it (the outbox row stays unpublished, the
// consumer's offset is still advanced but the failure is logged and counted)
// when Park fails. Park may be called again for the same event and consumer
// (a retry after a failed Park, a replay of a partially parked event), so it
// must be idempotent on (Event.EventID, Consumer).
//
// The gap this closes: with no sink the relay logs loudly, keeps the reason in
// outbox.last_error and drops the event. That default is the pre-Week-3
// behaviour, not a recommendation.
type DeadLetterSink interface {
	Park(ctx context.Context, d DeadLetter) error
}

// Publisher hands one outbox row to the event transport (ADR-0029). It returns
// nil only once the transport has durably accepted the event (for Kafka: after
// the broker's acknowledgement); the relay marks the row published only then.
//
// An error is retried against the row's attempt budget unless it is marked
// with Transient, which means the transport is unavailable rather than the
// event being bad: such a failure never consumes the budget, because an outage
// must not dead-letter good events.
type Publisher interface {
	Publish(ctx context.Context, evt DecodedEvent) error
}

type transientError struct{ err error }

func (e transientError) Error() string { return e.err.Error() }
func (e transientError) Unwrap() error { return e.err }

// Transient marks err as a transport outage: the row is retried later without
// counting an attempt. A nil err stays nil.
func Transient(err error) error {
	if err == nil {
		return nil
	}
	return transientError{err}
}

// IsTransient reports whether err was marked with Transient.
func IsTransient(err error) bool {
	var t transientError
	return errors.As(err, &t)
}
