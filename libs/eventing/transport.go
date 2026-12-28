package eventing

import (
	"context"
	"errors"
)

// PublishConsumer is the DeadLetter.Consumer of an event the publish step gave up
// publishing (the value "relay" is kept: parked records already carry it), as opposed to a named handler's consumer.
const PublishConsumer = "relay"

// DeadLetter is an event something gave up on: the publish step on an event
// that can never be published (libs/eventflow), or a Kafka consumer after its
// retry budget.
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
// the event only after that, and keeps it (the publish activity is retried, the
// consumer's offset is still advanced but the failure is logged and counted)
// when Park fails. Park may be called again for the same event and consumer
// (a retry after a failed Park, a replay of a partially parked event), so it
// must be idempotent on (Event.EventID, Consumer).
//
// With no sink configured the caller logs loudly and drops the event (the
// publish activity fails without retry, a consumer advances its offset). That
// default is not a recommendation.
type DeadLetterSink interface {
	Park(ctx context.Context, d DeadLetter) error
}

// Publisher hands one event to the event transport (ADR-0029). It returns
// nil only once the transport has durably accepted the event (for Kafka: after
// the broker's acknowledgement); the publish step (libs/eventflow) counts the
// event published only then.
//
// An error marked with Transient means the transport is unavailable rather than
// the event being bad: the publish step retries it without limit, because an
// outage must not dead-letter good events. Any other error is permanent: the
// event is parked.
type Publisher interface {
	Publish(ctx context.Context, evt DecodedEvent) error
}

type transientError struct{ err error }

func (e transientError) Error() string { return e.err.Error() }
func (e transientError) Unwrap() error { return e.err }

// Transient marks err as a transport outage: the event is retried later, never
// parked. A nil err stays nil.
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
