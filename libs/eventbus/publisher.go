package eventbus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/trace"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// Publisher is the Kafka publish step (eventing.Publisher) the orchestrator's
// publish activity (libs/eventflow) calls. Publish returns nil only after the
// broker acknowledged the record (acks=all), which is the moment the event
// counts as published.
type Publisher struct {
	codec    *Codec
	producer *kafka.Producer
	tracing  bool
}

// PublisherConfig configures NewPublisher.
type PublisherConfig struct {
	Brokers []string
	// ProduceTimeout bounds one publish, retries included. Keep it below the
	// publish activity's 30 s StartToCloseTimeout (libs/eventflow) so a failed
	// publish can still be parked.
	ProduceTimeout time.Duration
	Schemas        Schemas
	// Tracing makes every publish a PRODUCER span (a child of the publish step's span
	// in ctx) and puts its traceparent in the record's traceparent header, which
	// the consumer continues from. Off, no span is started and no header added.
	Tracing bool
}

// NewPublisher builds the producer. It does not contact the brokers.
func NewPublisher(cfg PublisherConfig) (*Publisher, error) {
	p, err := kafka.NewProducer(kafka.ProducerConfig{
		Brokers:         cfg.Brokers,
		ClientID:        "smartcourse-publisher",
		DeliveryTimeout: cfg.ProduceTimeout,
	})
	if err != nil {
		return nil, err
	}
	return &Publisher{codec: NewCodec(cfg.Schemas), producer: p, tracing: cfg.Tracing}, nil
}

// Publish encodes evt and produces it, keyed by aggregate id.
//
// An unencodable event returns its error unmarked, so the publish step parks it
// (libs/eventflow). A broker problem is marked eventing.Transient and retried
// without limit: an outage must not dead-letter good events. The
// exceptions are the broker rejecting the record itself (too large, corrupt),
// which no retry can fix.
func (p *Publisher) Publish(ctx context.Context, evt eventing.DecodedEvent) error {
	msg, err := p.codec.Encode(evt)
	if err != nil {
		return err
	}
	return p.produce(ctx, msg, evt)
}

// PublishRetry produces evt to consumer's retry topic (EncodeForRetry): the
// replay path of a parked event. It returns nil only after the broker
// acknowledged the record, so a caller that marks the event replayed afterwards
// never marks one that was not sent. An event that cannot be framed returns an
// ErrUnencodable error; a broker problem is eventing.Transient as in Publish.
func (p *Publisher) PublishRetry(ctx context.Context, consumer string, schemaID uint32, evt eventing.DecodedEvent) error {
	msg, err := EncodeForRetry(consumer, schemaID, evt)
	if err != nil {
		return err
	}
	return p.produce(ctx, msg, evt)
}

func (p *Publisher) produce(ctx context.Context, msg kafka.Message, evt eventing.DecodedEvent) (err error) {
	if p.tracing {
		var span trace.Span
		ctx, span = telemetry.StartProduce(ctx, msg.Topic, evt.EventType, evt.EventID.String())
		defer func() { telemetry.EndSpan(span, err) }()
		if _, _, tp := telemetry.InjectTraceContext(ctx); tp != "" {
			msg.Headers = append(msg.Headers, kafka.Header{Key: HeaderTraceparent, Value: []byte(tp)})
		}
	}
	if _, err := p.producer.Produce(ctx, msg); err != nil {
		return classifyProduceError(err)
	}
	return nil
}

// NewPublisherFor is NewPublisher with the brokers and the produce timeout taken
// from the process configuration (KAFKA_BROKERS, KAFKA_PRODUCE_TIMEOUT).
func NewPublisherFor(k config.KafkaConfig, schemas Schemas, tracing bool) (*Publisher, error) {
	return NewPublisher(PublisherConfig{Brokers: k.Brokers, ProduceTimeout: k.ProduceTimeout, Schemas: schemas, Tracing: tracing})
}

// Close releases the producer.
func (p *Publisher) Close() { p.producer.Close() }

// rejectedByBroker are the broker's non-retriable verdicts on the record itself.
// Everything else (timeouts, leader elections, an unreachable broker, even an
// authorisation error that an operator can fix) is treated as transient, so it
// cannot dead-letter good events.
var rejectedByBroker = []*kerr.Error{
	kerr.MessageTooLarge, kerr.RecordListTooLarge, kerr.CorruptMessage, kerr.InvalidRecord, kerr.InvalidTopicException,
}

func classifyProduceError(err error) error {
	var ke *kerr.Error
	if errors.As(err, &ke) {
		for _, r := range rejectedByBroker {
			if ke == r {
				return fmt.Errorf("broker rejected the record: %w", err)
			}
		}
	}
	return eventing.Transient(err)
}
