package consume

import (
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

func outcomeOf(duplicate bool, err error) telemetry.Outcome {
	switch {
	case err != nil:
		return telemetry.OutcomeFailed
	case duplicate:
		return telemetry.OutcomeDuplicate
	default:
		return telemetry.OutcomeProcessed
	}
}

// consumeTraceparent is the traceparent a consumed record continues: the
// produce span's, from the record header, or when the record has none (written
// by a producer that did not trace, or with tracing off) the one rebuilt from
// the envelope's trace_id and span_id.
func consumeTraceparent(rec kafka.Record, evt eventing.DecodedEvent) string {
	if v, ok := rec.Header(eventbus.HeaderTraceparent); ok && len(v) > 0 {
		return string(v)
	}
	return telemetry.TraceparentFromIDs(evt.TraceID, evt.SpanID)
}
