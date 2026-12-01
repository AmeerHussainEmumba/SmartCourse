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
	h := sha1.New() //nolint:gosec // see the import
	h.Write(jobNamespace[:])
	h.Write([]byte(queue + "/" + taskID))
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
