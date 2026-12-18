// Package eventflow is how a state change reaches Kafka now that there is no
// outbox (ADR-0037): the workflow that makes the change ends by publishing the
// event, and Temporal's retries stand in for the relay.
//
// A flow has two halves. The first is a workflow activity that changes the
// database in one transaction (the service method it wraps is unchanged) and
// returns the EventInputs describing what happened. The second is HandOffAll,
// which the workflow calls next: it starts ONE PublishEventWorkflow for those
// events, a child that publishes them in order, each with unlimited,
// capped-backoff retries before the next, and outlives its parent. The parent therefore finishes as soon as the database step has, so a
// request waiting on it is never held up by Kafka, and the event is still
// guaranteed: the child's start is committed in the parent's history before the
// parent closes.
//
// Names and the JSON shape of EventInput are wire format (Temporal stores them in
// workflow history): never rename one without a versioning plan.
package eventflow

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Workflow and activity names, registered explicitly rather than by Go name.
const (
	PublishEventWorkflowName = "PublishEventWorkflow"
	ActivityPublishEvent     = "PublishEvent"
)

// eventIDNamespace is the UUIDv5 namespace of every event id minted by EventID.
var eventIDNamespace = uuid.MustParse("6f1d3c52-8a0e-4b7a-9e43-5c1a2b7d90e1")

// EventID is the id of the event of type eventType about subject that step of
// the workflow workflowID produces: UUIDv5(workflow id, step, event type,
// subject). It is deterministic, so a retried activity, a replayed workflow, a
// run continued as new and a redelivered Kafka message all name the same event,
// and a consumer's keyed insert (ON CONFLICT DO NOTHING) absorbs the duplicate.
// The subject (the row the event is about) keeps apart the events of one step
// that touches many rows, such as a batch of 500 withdrawals.
//
// Each part is length-prefixed, so no choice of parts can make two different
// tuples hash the same input. A workflow id must name one operation (an enroll
// key, a request id), never a long-lived thing like a user: one workflow id that
// emitted the same step, type and subject twice would mint one id twice.
func EventID(workflowID, step, eventType, subject string) uuid.UUID {
	var b []byte
	for _, p := range []string{workflowID, step, eventType, subject} {
		b = fmt.Appendf(b, "%d:%s|", len(p), p)
	}
	return uuid.NewSHA1(eventIDNamespace, b)
}

// EventInput is one event to publish: everything a relay used to read from an
// outbox row. The database activity fills it in the transaction that made the
// change, so OccurredAt is the commit time of the change and Seq is the number
// it took from the schema's event_seq.
type EventInput struct {
	EventID       uuid.UUID
	EventType     string
	AggregateType string
	AggregateID   uuid.UUID
	SchemaVersion int
	// Payload is the event payload as JSON; the Kafka codec turns it into
	// Protobuf (ADR-0008).
	Payload json.RawMessage
	// OccurredAt is when the state change committed, not when it is published.
	OccurredAt time.Time
	// Subject is the row the event is about when that is not the aggregate:
	// student_withdrawn is about one enrollment of the course it is keyed by, so a
	// batch of withdrawals gets one id each. Empty means the aggregate.
	Subject string `json:",omitempty"`
	// Seq is the writer's event_seq value, the ordering guard's input: a mirror
	// applies an event only if its Seq is greater than the stored one.
	Seq int64
	// ActorID is the authenticated user who caused the event, nil for a system
	// event. It is carried explicitly because the publishing activity does not
	// run in the request's context.
	ActorID *uuid.UUID
}
