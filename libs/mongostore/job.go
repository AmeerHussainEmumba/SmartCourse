package mongostore

import (
	"crypto/sha1" //nolint:gosec // a name-based UUID (RFC 4122 version 5), not a security hash
	"strings"
)

// JobConsumerPrefix starts the Consumer of a failed-event record that is a
// background job (an Asynq task that used its whole retry budget), not a Kafka
// event. A replay refuses such a record: there is no retry topic to republish
// to, and the jobs here recur on their next scheduled run.
const JobConsumerPrefix = "job:"

// JobEventType is the EventType of a job record.
const JobEventType = "asynq.job_failed"

// jobNamespace is the fixed namespace of JobEventID (random, never changed).
var jobNamespace = [16]byte{0x5c, 0x0d, 0x6a, 0x41, 0x9f, 0x2b, 0x4e, 0x77, 0x8a, 0x13, 0xd2, 0x40, 0x6e, 0x91, 0xb7, 0x35}

// IsJobConsumer reports whether consumer names a job record.
func IsJobConsumer(consumer string) bool { return strings.HasPrefix(consumer, JobConsumerPrefix) }

// JobEventID derives the record's event id (a UUID, because the audit API
// addresses records by UUID) from the queue and the Asynq task id. It is
// deterministic, so a task parked twice updates one record.
func JobEventID(queue, taskID string) string {
	return nameUUID(jobNamespace, queue+"/"+taskID)
}

// nameUUID is a name-based UUID (RFC 4122 version 5) of name in namespace.
func nameUUID(namespace [16]byte, name string) string {
	h := sha1.New() //nolint:gosec // see the import
	h.Write(namespace[:])
	h.Write([]byte(name))
	s := h.Sum(nil)[:16]
	s[6] = s[6]&0x0f | 0x50 // version 5
	s[8] = s[8]&0x3f | 0x80 // RFC 4122 variant
	const hex = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, b := range s {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hex[b>>4], hex[b&0x0f])
	}
	return string(out)
}

// JobParkInput describes an Asynq task that will not be retried again, as a
// failed-event record: Consumer is "job:<task type>", EventType is JobEventType,
// AggregateID is the task id and Payload is the task payload. attempts is the
// number of attempts made (retries performed plus the last one).
func JobParkInput(queue, taskID, taskType string, payload []byte, attempts int, errMsg string) ParkInput {
	return ParkInput{
		EventID:       JobEventID(queue, taskID),
		Consumer:      JobConsumerPrefix + taskType,
		EventType:     JobEventType,
		Topic:         queue,
		AggregateType: "asynq_job",
		AggregateID:   taskID,
		Payload:       payload,
		Attempts:      attempts,
		Err:           errMsg,
	}
}

// WorkflowConsumerPrefix starts the Consumer of a failed-event record that is a
// Temporal workflow which used its whole retry budget and parked itself
// ("workflow:<workflow type>"). Its Topic is the task queue, its Payload the
// workflow input; a replay starts the workflow again with that input.
const WorkflowConsumerPrefix = "workflow:"

// WorkflowEventType is the EventType of a workflow record.
const WorkflowEventType = "temporal.workflow_parked"

// IsWorkflowConsumer reports whether consumer names a workflow record.
func IsWorkflowConsumer(consumer string) bool {
	return strings.HasPrefix(consumer, WorkflowConsumerPrefix)
}

// WorkflowType returns the workflow type a workflow record's consumer names.
func WorkflowType(consumer string) string {
	return strings.TrimPrefix(consumer, WorkflowConsumerPrefix)
}

// WorkflowEventID derives a workflow record's event id from the workflow type
// and a key that names the parked work (for the course side of a role change:
// its workflow id and the role change's). It is deterministic, so a rerun that
// parks again updates the same record, back to parked.
func WorkflowEventID(workflowType, key string) string {
	return nameUUID(workflowNamespace, workflowType+"/"+key)
}

// workflowNamespace is the fixed namespace of WorkflowEventID (random, never changed).
var workflowNamespace = [16]byte{0x2e, 0x91, 0x47, 0xc3, 0x05, 0xda, 0x4b, 0x6f, 0x9c, 0x38, 0x71, 0xe4, 0x0b, 0x5a, 0xd6, 0x82}

// WorkflowParkInput describes a parked workflow as a failed-event record:
// Consumer is "workflow:<workflow type>", EventType is WorkflowEventType, Topic
// is the task queue, the aggregate is what the workflow works on and Payload
// is its input (JSON). attempts is the number of tries the workflow made.
func WorkflowParkInput(workflowType, key, taskQueue, aggregateType, aggregateID string, payload []byte, seq int64, attempts int, errMsg string) ParkInput {
	return ParkInput{
		EventID:       WorkflowEventID(workflowType, key),
		Consumer:      WorkflowConsumerPrefix + workflowType,
		EventType:     WorkflowEventType,
		Topic:         taskQueue,
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		Payload:       payload,
		Seq:           seq,
		Attempts:      attempts,
		Err:           errMsg,
	}
}
