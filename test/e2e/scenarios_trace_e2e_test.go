//go:build e2e

package e2e_test

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/test/e2e/harness"
)

// TestE2E_E02_OneTraceAcrossPipeline is E2, matrix row E02 (Phase 7, ADR-0032; ported to the nine-binary harness in Wave C3b).
//
// Steps:
//  1. Same stack as E01 plus Jaeger (OTLP) with tracing enabled and sampling 1.0
//     (Options.Tracing: every binary gets OTEL_EXPORTER_OTLP_ENDPOINT).
//  2. Student enrolls with a request carrying a known W3C traceparent header
//     (trace id T chosen by the test).
//  3. Wait until the enrollment notification is delivered to Mailpit.
//
// Assertions:
//   - GET Jaeger /api/traces/T returns one trace whose spans include, by
//     operation and kind: the HTTP server span for POST /enrollments (exported
//     by course-api), the Temporal client span that starts EnrollWorkflow, the
//     workflow and its Enroll activity (exported by orchestrator-worker) with
//     course-api's internal enroll span and its database spans under the activity, the detached
//     PublishEventWorkflow and its PublishEvent activity, the Kafka produce
//     span (under the activity), a Kafka consume span for each consumer
//     group that handled StudentEnrolled (analytics, notification, audit) with
//     the handler's database span under it, and the Asynq delivery job. All
//     spans share T; parent/child links form one tree (no orphan root other
//     than the HTTP span, whose parent is the span id the test put in the
//     traceparent header).
//   - An errored span is exported even when sampling is lowered (errors always
//     sampled): a second stack with the sample ratio at 0, a consumer made to
//     fail by a poison event, and the span of that failed consume in Jaeger.
//
// Deviation: the spec's "audit" consumer is the audit-archiver group, which
// writes only to MongoDB (not instrumented); the handler's Postgres span is
// therefore asserted under the analytics and notification consume spans only.
func TestE2E_E02_OneTraceAcrossPipeline(t *testing.T) {
	t.Run("one trace", func(t *testing.T) {
		s := harness.Start(t, harness.Options{Tracing: true})
		inst := s.NewInstructor(t)
		student := s.NewStudent(t)
		course := s.PublishedCourse(t, inst, 1)
		s.WaitSettled(t, time.Minute)

		const parent = "00f067aa0ba902b7"
		traceID := strings.ReplaceAll(uuid.NewString(), "-", "") // 32 hex digits, fresh per run
		resp, err := harness.DoFull("POST", s.CourseURL+"/api/v1/enrollments", student.Token,
			map[string]string{"course_id": course.ID.String()},
			map[string]string{"traceparent": "00-" + traceID + "-" + parent + "-01", "Idempotency-Key": uuid.NewString()})
		if err != nil || resp.Status != 202 {
			t.Fatalf("enroll with a traceparent: %+v (err %v), want 202", resp, err)
		}
		enrollmentID := ""
		{
			var r struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(resp.Body, &r); err != nil || r.ID == "" {
				t.Fatalf("enrollment response %s: %v", resp.Body, err)
			}
			enrollmentID = r.ID
		}
		// The 202's Location is the status read; the enroll is decided there.
		s.WaitEnrollment(t, student, uuid.MustParse(enrollmentID), "active")

		var eventID string
		harness.Eventually(t, time.Minute, "the StudentEnrolled event on its topic", func() error {
			var err error
			eventID, err = s.EventIDFor("enrollment.student_enrolled", "enrollment_id", enrollmentID)
			return err
		})

		harness.Eventually(t, 2*time.Minute, "the enrollment mail in Mailpit", func() error {
			msgs, err := s.Mailpit.MessagesToWithSubject(student.Email, "enrolled")
			if err != nil || len(msgs) != 1 {
				return harness.Errf("%d enrollment mails (err %v), want 1", len(msgs), err)
			}
			return nil
		})

		var spans []harness.Span
		var problems []string
		harness.Eventually(t, 90*time.Second, "one complete trace in Jaeger", func() error {
			var err error
			spans, err = s.Jaeger.Trace(traceID)
			if err != nil {
				return err
			}
			if problems = checkPipelineTrace(spans, traceID, eventID, parent); len(problems) > 0 {
				return harness.Errf("%d spans in the trace; missing or wrong: %s", len(spans), strings.Join(problems, "; "))
			}
			return nil
		})
		var names []string
		for _, sp := range spans {
			names = append(names, fmt.Sprintf("%s/%s[%s]", sp.Service, sp.Operation, sp.Kind()))
		}
		sort.Strings(names)
		t.Logf("trace %s holds %d spans: %v", traceID, len(spans), names)
	})

	t.Run("errors are exported at sample ratio 0", func(t *testing.T) {
		const budget = 2
		s := harness.Start(t, harness.Options{
			Tracing: true,
			WorkerEnv: map[string]string{
				"OTEL_TRACES_SAMPLER_ARG":     "0",
				"KAFKA_CONSUMER_MAX_ATTEMPTS": fmt.Sprint(budget),
				"KAFKA_CONSUMER_BACKOFF_BASE": "50ms",
				"KAFKA_CONSUMER_BACKOFF_MAX":  "100ms",
			},
		})
		inst := s.NewInstructor(t)
		student := s.NewStudent(t)
		course := s.PublishedCourse(t, inst, 1)
		enrollment := s.Enroll(t, student, course)
		s.WaitSettled(t, time.Minute)

		// The poison of E04: a completion for an enrollment analytics has never
		// seen fails the analytics consumer every time.
		payload := fmt.Sprintf(`{"enrollment_id":%q,"student_id":%q,"completed_at":%q}`,
			uuid.New(), uuid.New(), time.Now().UTC().Format(time.RFC3339))
		poisonID := s.NewEventProducer(t).Produce(t, "progress.course_completed", enrollment, payload, 1<<40)

		harness.Eventually(t, time.Minute, "the poison event to be parked", func() error {
			docs, err := s.Mongo.FailedEvents(poisonID)
			if err != nil || len(docs) != 1 {
				return harness.Errf("%d failed_events documents (err %v), want 1", len(docs), err)
			}
			return nil
		})
		harness.Eventually(t, 90*time.Second, "the failed consume span of the poison event in Jaeger", func() error {
			spans, err := s.Jaeger.FindErrored(harness.AnalyticsWorker)
			if err != nil {
				return err
			}
			for _, sp := range spans {
				if sp.Tag("smartcourse.event.id") == poisonID && sp.Kind() == "consumer" {
					return nil
				}
			}
			return harness.Errf("%d errored analytics-worker spans, none for event %s", len(spans), poisonID)
		})
	})
}

// checkPipelineTrace lists what is missing or wrong in the trace of one
// enrollment (nil when it is the complete tree). It mirrors the in-process
// worker test TestWorker_OneTraceAcrossPipeline, over spans that crossed real
// process boundaries and the real exporter.
func checkPipelineTrace(spans []harness.Span, traceID, eventID, upstreamParent string) []string {
	var bad []string
	byID := map[string]harness.Span{}
	for _, sp := range spans {
		byID[sp.SpanID] = sp
		if sp.TraceID != traceID {
			bad = append(bad, fmt.Sprintf("span %q is in trace %s", sp.Operation, sp.TraceID))
		}
	}
	descends := func(sp harness.Span, ancestor string) bool {
		for cur, n := sp, 0; cur.ParentID != "" && n < 64; n++ {
			if cur.ParentID == ancestor {
				return true
			}
			next, ok := byID[cur.ParentID]
			if !ok {
				return false
			}
			cur = next
		}
		return false
	}
	find := func(match func(harness.Span) bool) (harness.Span, bool) {
		for _, sp := range spans {
			if match(sp) {
				return sp, true
			}
		}
		return harness.Span{}, false
	}

	httpSpan, ok := find(func(sp harness.Span) bool {
		return sp.Kind() == "server" && sp.Operation == "POST /api/v1/enrollments"
	})
	if !ok {
		return append(bad, "no HTTP server span for POST /api/v1/enrollments")
	}
	if httpSpan.Service != harness.CourseAPI {
		bad = append(bad, "the HTTP span is exported by "+httpSpan.Service+", want course-api")
	}
	if httpSpan.ParentID != upstreamParent {
		bad = append(bad, fmt.Sprintf("the HTTP span's parent is %q, want the traceparent's %s", httpSpan.ParentID, upstreamParent))
	}
	// The request starts the workflow, which the worker runs (the trace context
	// travels in the Temporal headers): HTTP -> StartWorkflow (course-api) ->
	// RunWorkflow -> StartActivity -> RunActivity (course-worker) -> the
	// transaction's database spans.
	start, ok := find(func(sp harness.Span) bool {
		return sp.Operation == "StartWorkflow:EnrollWorkflow" && sp.ParentID == httpSpan.SpanID
	})
	if !ok {
		return append(bad, "no StartWorkflow:EnrollWorkflow span under the HTTP span")
	}
	if start.Service != harness.CourseAPI {
		bad = append(bad, "StartWorkflow is exported by "+start.Service+", want course-api")
	}
	runWF, ok := find(func(sp harness.Span) bool {
		return sp.Operation == "RunWorkflow:EnrollWorkflow" && sp.ParentID == start.SpanID
	})
	if !ok {
		return append(bad, "no RunWorkflow:EnrollWorkflow span under StartWorkflow")
	}
	if runWF.Service != harness.OrchestratorWorker {
		bad = append(bad, "RunWorkflow is exported by "+runWF.Service+", want orchestrator-worker")
	}
	enrollAct, ok := find(func(sp harness.Span) bool {
		return sp.Operation == "RunActivity:Enroll" && descends(sp, runWF.SpanID)
	})
	if !ok {
		return append(bad, "no RunActivity:Enroll span under the workflow")
	}
	// The activity is a call to course-api's internal API (ADR-0039): the
	// internal handler's server span is under the activity, and so are the
	// step's database spans (course-api parents them on the propagated
	// activity context). The insert is a raw statement (INSERT ... RETURNING),
	// which the GORM tracing hook (libs/db/tracing.go) names "RAW"; the span
	// is told apart from the step's other raw statements by its statement
	// text (db.query.text, the current name of db.statement).
	internal, ok := find(func(sp harness.Span) bool {
		return sp.Kind() == "server" && sp.Operation == "POST /internal/v1/enrollments/enroll" && descends(sp, enrollAct.SpanID)
	})
	if !ok {
		bad = append(bad, "no course-api internal POST /internal/v1/enrollments/enroll span under the Enroll activity")
	} else if internal.Service != harness.CourseAPI {
		bad = append(bad, "the internal enroll span is exported by "+internal.Service+", want course-api")
	}
	if _, ok := find(func(sp harness.Span) bool {
		return sp.Service == harness.CourseAPI && sp.ParentID == enrollAct.SpanID && insertsEnrollment(sp)
	}); !ok {
		bad = append(bad, "no course-api INSERT INTO enrollments span under the Enroll activity")
	}

	// The event is published by a detached child workflow: workflow -> child ->
	// PublishEvent activity -> the Kafka produce span.
	child, ok := find(func(sp harness.Span) bool {
		return sp.Operation == "StartChildWorkflow:PublishEventWorkflow" && sp.ParentID == runWF.SpanID
	})
	if !ok {
		return append(bad, "no StartChildWorkflow:PublishEventWorkflow span under the workflow")
	}
	runChild, ok := find(func(sp harness.Span) bool {
		return sp.Operation == "RunWorkflow:PublishEventWorkflow" && sp.ParentID == child.SpanID
	})
	if !ok {
		return append(bad, "no RunWorkflow:PublishEventWorkflow span under the child start")
	}
	pubAct, ok := find(func(sp harness.Span) bool {
		return sp.Operation == "RunActivity:PublishEvent" && descends(sp, runChild.SpanID)
	})
	if !ok {
		return append(bad, "no RunActivity:PublishEvent span under the publish workflow")
	}
	produce, ok := find(func(sp harness.Span) bool {
		return sp.Kind() == "producer" && sp.Tag("messaging.system") == "kafka" && sp.ParentID == pubAct.SpanID
	})
	if !ok {
		return append(bad, "no Kafka produce span under the PublishEvent activity")
	}
	if produce.Service != harness.OrchestratorWorker {
		bad = append(bad, "the produce span is exported by "+produce.Service+", want orchestrator-worker")
	}

	var notifyConsume harness.Span
	// Each group runs in the process of its owning binary. The archiver has no
	// Postgres: it writes to MongoDB, which no library instruments (no otelmongo
	// in libs/), so there is no handler child span to require for it. Reported
	// as an observability gap, not asserted.
	for _, group := range []string{"analytics-aggregator", "notification-dispatcher", "audit-archiver"} {
		wantDB := "postgresql"
		consume, ok := find(func(sp harness.Span) bool {
			return sp.Kind() == "consumer" && sp.Tag("messaging.system") == "kafka" &&
				sp.Tag("messaging.consumer.group.name") == group && sp.Tag("smartcourse.event.id") == eventID
		})
		if !ok {
			bad = append(bad, "no consume span for group "+group)
			continue
		}
		if consume.Service != harness.ConsumerOwner[group] {
			bad = append(bad, fmt.Sprintf("the consume span of %s is exported by %s, want %s", group, consume.Service, harness.ConsumerOwner[group]))
		}
		if consume.ParentID != produce.SpanID {
			bad = append(bad, "the consume span of "+group+" is not a child of the produce span")
		}
		if group != "audit-archiver" {
			if _, ok := find(func(sp harness.Span) bool {
				return sp.Tag("db.system.name") == wantDB && sp.ParentID == consume.SpanID
			}); !ok {
				bad = append(bad, "no handler "+wantDB+" span under the consume span of "+group)
			}
		}
		if group == "notification-dispatcher" {
			notifyConsume = consume
		}
	}

	job, ok := find(func(sp harness.Span) bool {
		return sp.Tag("smartcourse.job.type") == "notification:deliver" && sp.Kind() == "consumer"
	})
	if !ok {
		return append(bad, "no notification delivery job span")
	}
	if notifyConsume.SpanID != "" && !descends(job, notifyConsume.SpanID) {
		bad = append(bad, "the delivery job span does not descend from the notification consume span")
	}
	if !descends(job, httpSpan.SpanID) {
		bad = append(bad, "the delivery job span does not descend from the HTTP span")
	}
	if enq, ok := find(func(sp harness.Span) bool {
		return sp.Kind() == "producer" && sp.Tag("messaging.system") == "asynq"
	}); !ok || job.ParentID != enq.SpanID {
		bad = append(bad, "the delivery job's parent is not the Asynq enqueue span")
	}

	// One tree: every span but the HTTP server span has its parent in the trace.
	for _, sp := range spans {
		if sp.SpanID == httpSpan.SpanID {
			continue
		}
		if _, ok := byID[sp.ParentID]; !ok {
			bad = append(bad, fmt.Sprintf("orphan span %s/%q (parent %q is not in the trace)", sp.Service, sp.Operation, sp.ParentID))
		}
	}
	return bad
}

// insertsEnrollment reports whether sp is the database span of the statement
// that inserts the enrollment row: its statement text (db.query.text, or the
// older db.statement) starts with INSERT INTO enrollments, with or without
// quotes or the course schema.
func insertsEnrollment(sp harness.Span) bool {
	stmt := sp.Tag("db.query.text")
	if stmt == "" {
		stmt = sp.Tag("db.statement")
	}
	return insertEnrollmentRE.MatchString(stmt)
}

var insertEnrollmentRE = regexp.MustCompile(`(?i)^\s*INSERT\s+INTO\s+("?course"?\.)?"?enrollments"?[\s(]`)
