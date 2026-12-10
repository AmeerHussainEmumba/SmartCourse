package eventbus

import (
	"context"
	"fmt"
	"sync"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// PublisherFactory builds a publisher (topics, schema ids, producer) and the
// function that releases it.
type PublisherFactory func(ctx context.Context) (eventing.Publisher, func(), error)

// KafkaPublisherFactory is the production PublisherFactory: Prepare, then the
// producer.
func KafkaPublisherFactory(k config.KafkaConfig, tracing bool) PublisherFactory {
	return func(ctx context.Context) (eventing.Publisher, func(), error) {
		schemas, err := Prepare(ctx, k.Brokers, k.SchemaRegistryURL)
		if err != nil {
			return nil, nil, err
		}
		pub, err := NewPublisherFor(k, schemas, tracing)
		if err != nil {
			return nil, nil, err
		}
		return pub, pub.Close, nil
	}
}

// LazyPublisher is an eventing.Publisher that builds the real one on first use,
// so a worker starts while Kafka or the schema registry is down. A failed build
// is transient: the publish step retries it (without counting an attempt), and
// the next publish builds again, so events flow as soon as Kafka is back.
type LazyPublisher struct {
	// New builds the real publisher.
	New PublisherFactory

	mu       sync.Mutex
	pub      eventing.Publisher
	closePub func()
}

// Publish implements eventing.Publisher.
func (l *LazyPublisher) Publish(ctx context.Context, evt eventing.DecodedEvent) error {
	l.mu.Lock()
	if l.pub == nil {
		pub, closePub, err := l.New(ctx)
		if err != nil {
			l.mu.Unlock()
			return eventing.Transient(fmt.Errorf("kafka publisher not ready: %w", err))
		}
		l.pub, l.closePub = pub, closePub
	}
	pub := l.pub
	l.mu.Unlock()
	return pub.Publish(ctx, evt)
}

// Close releases the real publisher if it was ever built.
func (l *LazyPublisher) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closePub != nil {
		l.closePub()
	}
}
