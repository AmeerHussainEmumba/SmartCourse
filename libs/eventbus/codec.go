package eventbus

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	"strconv"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
)

// Record headers the producer sets next to the framed envelope. event_id and
// event_type duplicate envelope fields so a tool can route or dedupe without
// decoding Protobuf; event_seq has no envelope field and carries the writer's
// event_seq number the handlers use to guard against out-of-order upserts
// (analytics and course mirrors compare it with their last_event_seq).
const (
	HeaderEventID   = "event_id"
	HeaderEventType = "event_type"
	HeaderEventSeq  = "event_seq"
	// HeaderTraceparent is the Kafka record header the producer puts the W3C
	// traceparent of its produce span in and the consumer continues from.
	HeaderTraceparent = telemetry.TraceparentHeader
)

// Schemas is what encoding needs from the registry, read once at start.
type Schemas struct {
	// EnvelopeIDs maps a topic to the registry id of its envelope schema
	// (subject "<topic>-value"), written in the frame header.
	EnvelopeIDs map[string]uint32
	// PayloadVersions maps an event type to the registry version of its payload
	// subject, written in Envelope.schema_version (libs/events README).
	PayloadVersions map[string]int32
}

// Codec encodes events to Kafka messages. Decoding needs no registry state
// (the frame's schema id is carried but not required to decode), so Decode is a
// plain function.
type Codec struct {
	schemas Schemas
}

// NewCodec returns a Codec over schemas.
func NewCodec(s Schemas) *Codec { return &Codec{schemas: s} }

// ErrUnencodable marks an event that cannot become a message however often it is
// retried: an unknown event type or a payload that does not match its schema.
var ErrUnencodable = errors.New("eventbus: event cannot be encoded")

// Encode turns an event into the message the publish step produces: the topic by
// event-type prefix, the aggregate id as the partition key (per-aggregate order,
// RFC §6.5), and the registry-framed Envelope as the value. The event's JSON
// payload is parsed strictly into the Protobuf message the event type names; an
// unknown event type, a field the schema does not have, a mistyped value or a
// payload that sets none of the event's fields ({}, null ids) is an
// ErrUnencodable error.
func (c *Codec) Encode(evt eventing.DecodedEvent) (kafka.Message, error) {
	if _, ok := events.Lookup(evt.EventType); !ok {
		return kafka.Message{}, fmt.Errorf("%w: unknown event type %q", ErrUnencodable, evt.EventType)
	}
	topic, err := TopicFor(evt.EventType)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("%w: %w", ErrUnencodable, err)
	}
	schemaID, ok := c.schemas.EnvelopeIDs[topic]
	if !ok {
		return kafka.Message{}, fmt.Errorf("eventbus: no envelope schema id loaded for topic %s", topic)
	}
	version, ok := c.schemas.PayloadVersions[evt.EventType]
	if !ok {
		return kafka.Message{}, fmt.Errorf("eventbus: no schema version loaded for %s", evt.EventType)
	}
	return encodeTo(topic, schemaID, int32(version), evt)
}

// EncodeForRetry builds the record that re-delivers a stored event to one
// consumer: the same framed Envelope and headers the original producer wrote,
// addressed to the consumer's retry topic (topics.Retry(consumer)) instead of the
// event's source topic. The audit service uses it to replay a parked event
// (docs/plans/microservices-split.md §4.1): it needs no registry access, only
// what it stored when it parked the event, which is the event as the consumer
// decoded it (so evt.Payload is JSON with the proto field names, evt.SchemaVersion
// the registry version of the payload subject) and the schema id of the frame
// (eventing.Source.SchemaID). Decode of the returned record gives evt back.
//
// The record is for the named consumer only in the sense that it lands on that
// consumer's retry topic: the consumer group runs it through the same idempotent
// delivery.Deliver path as any record, so a replay of an event it already processed
// is absorbed by the handler's own keys. An event that cannot be framed is an
// ErrUnencodable error and must stay parked.
func EncodeForRetry(consumer string, schemaID uint32, evt eventing.DecodedEvent) (kafka.Message, error) {
	if consumer == "" {
		return kafka.Message{}, fmt.Errorf("%w: no consumer to retry for", ErrUnencodable)
	}
	if schemaID == 0 {
		return kafka.Message{}, fmt.Errorf("%w: no schema id stored for %s", ErrUnencodable, evt.EventID)
	}
	if evt.SchemaVersion <= 0 {
		return kafka.Message{}, fmt.Errorf("%w: no schema version stored for %s", ErrUnencodable, evt.EventID)
	}
	if _, err := TopicFor(evt.EventType); err != nil {
		return kafka.Message{}, fmt.Errorf("%w: %w", ErrUnencodable, err)
	}
	msg, err := encodeTo(topics.Retry(consumer), schemaID, int32(evt.SchemaVersion), evt)
	if err != nil {
		return kafka.Message{}, err
	}
	return msg, nil
}

// encodeTo frames evt as an Envelope with the given schema id and payload
// version and addresses it to topic, keyed by aggregate id.
func encodeTo(topic string, schemaID uint32, version int32, evt eventing.DecodedEvent) (kafka.Message, error) {
	t, ok := events.Lookup(evt.EventType)
	if !ok {
		return kafka.Message{}, fmt.Errorf("%w: unknown event type %q", ErrUnencodable, evt.EventType)
	}
	if routed, err := TopicFor(evt.EventType); err != nil {
		return kafka.Message{}, fmt.Errorf("%w: %w", ErrUnencodable, err)
	} else if routed != t.Topic {
		// The catalog and the routing table are tested to agree; this guards a
		// future edit to one of them.
		return kafka.Message{}, fmt.Errorf("%w: %s routes to %s but the catalog says %s", ErrUnencodable, evt.EventType, routed, t.Topic)
	}

	payload := t.New()
	if err := (protojson.UnmarshalOptions{}).Unmarshal(evt.Payload, payload); err != nil {
		return kafka.Message{}, fmt.Errorf("%w: payload of %s does not match %s: %w", ErrUnencodable, evt.EventType, t.Subject(), err)
	}
	// The parse above is lenient about MISSING fields, so {} (or only nulls)
	// would encode into a message of nil ids that every consumer decodes as
	// zero values (B-04). A payload that sets none of the event's fields is a
	// malformed row, not an event: refuse it here so it is parked at the
	// producer instead of producing a garbage effect downstream.
	if !hasSetField(payload) {
		return kafka.Message{}, fmt.Errorf("%w: payload of %s sets none of the fields of %s (empty payload)", ErrUnencodable, evt.EventType, t.Subject())
	}
	meta := &events.Envelope{
		EventId:       evt.EventID.String(),
		SchemaVersion: version,
		AggregateType: evt.AggregateType,
		AggregateId:   evt.AggregateID.String(),
		OccurredAt:    timestamppb.New(evt.OccurredAt),
		TraceId:       evt.TraceID,
		SpanId:        evt.SpanID,
	}
	if evt.ActorID != nil {
		meta.ActorId = evt.ActorID.String()
	}
	env, err := events.NewEnvelope(t, meta, payload)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("%w: %w", ErrUnencodable, err)
	}
	value, err := events.Encode(schemaID, env)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("%w: %w", ErrUnencodable, err)
	}
	return kafka.Message{
		Topic: topic,
		Key:   []byte(evt.AggregateID.String()),
		Value: value,
		Headers: []kafka.Header{
			{Key: HeaderEventID, Value: []byte(evt.EventID.String())},
			{Key: HeaderEventType, Value: []byte(evt.EventType)},
			{Key: HeaderEventSeq, Value: []byte(strconv.FormatInt(evt.Seq, 10))},
		},
	}, nil
}

// Decode turns a consumed record back into the eventing.DecodedEvent the handlers
// take, so the handlers get the event the writer recorded. The payload becomes JSON
// with the proto field names (snake_case), the keys the writers' payloads use.
//
// Differences from the event as written, all harmless to the handlers in this
// repository but worth knowing: SchemaVersion is the registry version of the
// payload subject, not the writer's schema_version; Attempts is 0; fields
// the producer left at their zero value are absent from the JSON; timestamps are
// UTC. A record with no event_seq header (written by something other than the
// orchestrator's publish step) decodes with Seq 0, which the mirror handlers' last_event_seq guard
// treats as older than anything already applied.
func Decode(rec kafka.Record) (eventing.DecodedEvent, error) {
	evt, _, err := DecodeFramed(rec)
	return evt, err
}

// SourceOf is the eventing.Source of rec: its Kafka coordinates and key, and the
// registry schema id of its frame (the envelope schema of the topic). The
// runner attaches it to the context of every handler call so a handler can
// record where the event came from (the audit archiver does).
func SourceOf(rec kafka.Record, schemaID uint32) eventing.Source {
	return eventing.Source{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Key: string(rec.Key), SchemaID: schemaID}
}

// RecordSource is SourceOf for a record whose frame may not decode: the schema
// id is 0 then.
func RecordSource(rec kafka.Record) eventing.Source {
	var id uint32
	if f, err := events.Decode(rec.Value); err == nil {
		id = f.SchemaID
	}
	return SourceOf(rec, id)
}

// DecodeFramed is Decode that also returns the schema id from the frame header.
func DecodeFramed(rec kafka.Record) (eventing.DecodedEvent, uint32, error) {
	var env events.Envelope
	schemaID, err := events.DecodeInto(rec.Value, &env)
	if err != nil {
		return eventing.DecodedEvent{}, 0, fmt.Errorf("eventbus: %s[%d]@%d: %w", rec.Topic, rec.Partition, rec.Offset, err)
	}
	evt, err := decodeEnvelope(rec, &env)
	return evt, schemaID, err
}

func decodeEnvelope(rec kafka.Record, env *events.Envelope) (eventing.DecodedEvent, error) {
	payload, err := events.OpenPayload(env)
	if err != nil {
		return eventing.DecodedEvent{}, fmt.Errorf("eventbus: %s[%d]@%d: %w", rec.Topic, rec.Partition, rec.Offset, err)
	}
	js, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(payload)
	if err != nil {
		return eventing.DecodedEvent{}, fmt.Errorf("eventbus: marshal payload to JSON: %w", err)
	}

	eventID, err := uuid.Parse(env.GetEventId())
	if err != nil {
		return eventing.DecodedEvent{}, fmt.Errorf("eventbus: envelope event_id %q: %w", env.GetEventId(), err)
	}
	aggregateID, err := uuid.Parse(env.GetAggregateId())
	if err != nil {
		return eventing.DecodedEvent{}, fmt.Errorf("eventbus: envelope aggregate_id %q: %w", env.GetAggregateId(), err)
	}
	evt := eventing.DecodedEvent{
		EventID:       eventID,
		AggregateType: env.GetAggregateType(),
		AggregateID:   aggregateID,
		EventType:     env.GetEventType(),
		SchemaVersion: int(env.GetSchemaVersion()),
		Payload:       json.RawMessage(js),
		OccurredAt:    env.GetOccurredAt().AsTime(),
		TraceID:       env.GetTraceId(),
		SpanID:        env.GetSpanId(),
	}
	if a := env.GetActorId(); a != "" {
		id, err := uuid.Parse(a)
		if err != nil {
			return eventing.DecodedEvent{}, fmt.Errorf("eventbus: envelope actor_id %q: %w", a, err)
		}
		evt.ActorID = &id
	}
	if v, ok := rec.Header(HeaderEventSeq); ok {
		n, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil {
			return eventing.DecodedEvent{}, fmt.Errorf("eventbus: header %s %q: %w", HeaderEventSeq, v, err)
		}
		evt.Seq = n
	}
	return evt, nil
}

// hasSetField reports whether m has at least one populated field.
func hasSetField(m proto.Message) bool {
	set := false
	m.ProtoReflect().Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool {
		set = true
		return false
	})
	return set
}
