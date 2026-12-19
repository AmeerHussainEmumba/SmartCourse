package eventbus_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/consume"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/transporttest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/registry"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
)

// samplePayloads are what the services build for each event type
// (the eventflow call sites), the input the publisher has to encode.
func samplePayloads(agg uuid.UUID) map[string]map[string]any {
	now := time.Date(2026, 11, 20, 9, 30, 15, 123456000, time.FixedZone("PKT", 5*3600))
	return map[string]map[string]any{
		"identity.user_activated":    {"user_id": agg, "email": "ada@example.com", "full_name": "Ada Lovelace", "role": "student", "status": "active"},
		"identity.user_role_changed": {"user_id": agg, "email": "ada@example.com", "full_name": "Ada Lovelace", "role": "instructor", "status": "active"},
		"course.course_published":    {"course_id": agg, "version_id": uuid.New(), "title": "Distributed Systems", "instructor_id": uuid.New()},
		"course.course_archived":     {"course_id": agg},
		"course.course_unarchived":   {"course_id": agg},
		"course.course_deleted":      {"course_id": agg},
		"course.category_deleted":    {"category_id": agg},
		"enrollment.student_enrolled": {"enrollment_id": uuid.New(), "student_id": uuid.New(), "course_id": agg, "enrolled_at": now,
			"course_title": "Distributed Systems"},
		"enrollment.student_withdrawn": {"enrollment_id": uuid.New(), "student_id": uuid.New(), "course_id": agg,
			"course_title": "Distributed Systems", "reason": "self", "withdrawn_at": now},
		"progress.course_completed": {"enrollment_id": agg, "student_id": uuid.New(), "completed_at": now, "course_id": uuid.New(),
			"course_title": "Distributed Systems"},
		"progress.certificate_issued": {"certificate_id": uuid.New(), "enrollment_id": agg, "student_id": uuid.New(), "course_id": uuid.New(),
			"course_title": "Distributed Systems", "issued_at": now},
		"course.publish_failed": {"course_id": agg, "version_id": uuid.New(), "title": "Distributed Systems",
			"instructor_id": uuid.New(), "failed_activity": "PublishVerifyAssets", "reason": "asset missing", "failed_at": now},
		"resync.user_state":   {"user_id": agg, "email": "ada@example.com", "full_name": "Ada", "role": "student", "status": "active"},
		"resync.course_state": {"course_id": agg, "instructor_id": uuid.New(), "status": "archived"},
		"resync.enrollment_state": {"enrollment_id": agg, "course_id": uuid.New(), "student_id": uuid.New(), "status": "completed",
			"enrolled_at": now, "completed_at": now},
	}
}

func testSchemas(t *testing.T) eventbus.Schemas {
	t.Helper()
	reg := transporttest.NewRegistry(t)
	s, err := eventbus.LoadSchemas(context.Background(), registry.New(reg.URL))
	if err != nil {
		t.Fatalf("LoadSchemas: %v", err)
	}
	return s
}

func rowFor(t *testing.T, eventType string, payload map[string]any, agg uuid.UUID) eventing.DecodedEvent {
	t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	actor := uuid.New()
	return eventing.DecodedEvent{
		Seq: 77, EventID: uuid.New(), AggregateType: "x", AggregateID: agg, EventType: eventType, SchemaVersion: 1,
		Payload: b, OccurredAt: time.Date(2026, 11, 20, 4, 30, 15, 0, time.UTC), TraceID: strings.Repeat("a", 32), SpanID: strings.Repeat("b", 16), ActorID: &actor,
	}
}

func TestTopicFor_RoutesByEventTypePrefix(t *testing.T) {
	cases := map[string]string{
		"identity.user_activated":      topics.Identity,
		"course.course_published":      topics.Course,
		"enrollment.student_enrolled":  topics.Enrollment,
		"progress.course_completed":    topics.Enrollment, // an enrollment event: ordered with the enrollment's others
		"progress.certificate_issued":  topics.Enrollment,
		"course.some_future_event":     topics.Course,
		"enrollment.student_withdrawn": topics.Enrollment,
	}
	for et, want := range cases {
		got, err := eventbus.TopicFor(et)
		if err != nil || got != want {
			t.Errorf("TopicFor(%q) = %q, %v; want %q", et, got, err, want)
		}
	}
	for _, bad := range []string{"", "nodot", "billing.invoice_paid", ".x"} {
		if _, err := eventbus.TopicFor(bad); err == nil {
			t.Errorf("TopicFor(%q) must fail", bad)
		}
	}
}

// The routing table and libs/events' catalog are two lists of the same fact;
// they must not drift.
func TestTopicFor_AgreesWithEventCatalogAndTopicList(t *testing.T) {
	known := map[string]bool{}
	for _, n := range topics.Names() {
		known[n] = true
	}
	for _, et := range events.Types() {
		got, err := eventbus.TopicFor(et.EventType)
		if err != nil || got != et.Topic {
			t.Errorf("%s: routing says %q (%v), catalog says %q", et.EventType, got, err, et.Topic)
		}
		if !known[got] {
			t.Errorf("%s routes to %q, which libs/kafka/topics does not provision", et.EventType, got)
		}
	}
}

func TestTopicsFor_HandlerSubscribesToItsEventTypesTopics(t *testing.T) {
	h := delivery.NewHandler("c", []string{"enrollment.student_enrolled", "enrollment.student_withdrawn", "course.course_archived", "progress.course_completed"}, nil)
	got, err := consume.TopicsFor(h)
	want := []string{topics.Course, topics.Enrollment}
	if err != nil || strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("TopicsFor = %v, %v; want %v", got, err, want)
	}
	if _, err := consume.TopicsFor(delivery.NewHandler("c", []string{"nope.x"}, nil)); err == nil {
		t.Error("an event type with no topic must be an error")
	}
	if _, err := consume.TopicsFor(delivery.NewHandler("c", nil, nil)); err == nil {
		t.Error("a handler with no event types must be an error")
	}
}

func TestCodec_EveryEventTypeRoundTripsToTheHandlerInput(t *testing.T) {
	codec := eventbus.NewCodec(testSchemas(t))
	agg := uuid.New()
	payloads := samplePayloads(agg)
	if len(payloads) != len(events.Types()) {
		t.Fatalf("samplePayloads covers %d of %d event types", len(payloads), len(events.Types()))
	}
	for _, et := range events.Types() {
		t.Run(et.EventType, func(t *testing.T) {
			row := rowFor(t, et.EventType, payloads[et.EventType], agg)
			msg, err := codec.Encode(row)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if msg.Topic != et.Topic || string(msg.Key) != agg.String() {
				t.Fatalf("topic=%s key=%s, want %s keyed by the aggregate id %s", msg.Topic, msg.Key, et.Topic, agg)
			}
			rec := kafka.Record{Topic: msg.Topic, Key: msg.Key, Value: msg.Value, Headers: msg.Headers}
			got, err := eventbus.Decode(rec)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if got.EventID != row.EventID || got.EventType != row.EventType || got.AggregateID != agg ||
				got.AggregateType != "x" || got.Seq != 77 || got.TraceID != row.TraceID || got.SpanID != row.SpanID ||
				got.ActorID == nil || *got.ActorID != *row.ActorID || !got.OccurredAt.Equal(row.OccurredAt) {
				t.Fatalf("metadata did not survive:\n got  %+v\n want %+v", got, row)
			}
			if got.SchemaVersion != 1 {
				t.Errorf("SchemaVersion = %d, want the registry version 1", got.SchemaVersion)
			}
			// Same keys and the same values, compared as JSON the way a handler
			// reads them; timestamps are compared as instants.
			var in, out map[string]any
			if err := json.Unmarshal(row.Payload, &in); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(got.Payload, &out); err != nil {
				t.Fatalf("decoded payload is not JSON: %v (%s)", err, got.Payload)
			}
			if len(in) != len(out) {
				t.Fatalf("payload keys differ:\n in  %v\n out %v", in, out)
			}
			for k, v := range in {
				ov, ok := out[k]
				if !ok {
					t.Fatalf("key %q lost: %s", k, got.Payload)
				}
				if strings.HasSuffix(k, "_at") {
					a, _ := time.Parse(time.RFC3339Nano, v.(string))
					b, err := time.Parse(time.RFC3339Nano, ov.(string))
					if err != nil || !a.Equal(b) {
						t.Fatalf("%s: %v vs %v (%v)", k, v, ov, err)
					}
					continue
				}
				if v != ov {
					t.Fatalf("%s: %v vs %v", k, v, ov)
				}
			}
		})
	}
}

func TestCodec_FrameCarriesTheRegistrySchemaIDAndVersion(t *testing.T) {
	reg := transporttest.NewRegistry(t)
	schemas, err := eventbus.LoadSchemas(context.Background(), registry.New(reg.URL))
	if err != nil {
		t.Fatal(err)
	}
	agg := uuid.New()
	msg, err := eventbus.NewCodec(schemas).Encode(rowFor(t, "course.course_archived", map[string]any{"course_id": agg}, agg))
	if err != nil {
		t.Fatal(err)
	}
	f, err := events.Decode(msg.Value)
	if err != nil {
		t.Fatal(err)
	}
	if int(f.SchemaID) != reg.ID(events.EnvelopeSubject(topics.Course)) {
		t.Errorf("frame schema id %d, want the envelope subject's id %d", f.SchemaID, reg.ID(events.EnvelopeSubject(topics.Course)))
	}
	var env events.Envelope
	if _, err := events.DecodeInto(msg.Value, &env); err != nil || env.SchemaVersion != 1 {
		t.Errorf("envelope schema_version = %d (%v), want the payload subject's registry version 1", env.SchemaVersion, err)
	}
}

func TestCodec_UnencodableRowsAreMarkedAndNamed(t *testing.T) {
	codec := eventbus.NewCodec(testSchemas(t))
	agg := uuid.New()
	cases := map[string]eventing.DecodedEvent{
		"unknown event type":  rowFor(t, "course.course_created", map[string]any{"course_id": agg}, agg),
		"no topic prefix":     rowFor(t, "billing.paid", map[string]any{}, agg),
		"field not in schema": rowFor(t, "course.course_archived", map[string]any{"course_id": agg, "surprise": 1}, agg),
		"wrong type":          rowFor(t, "course.course_archived", map[string]any{"course_id": 42}, agg),
		"not json":            {EventID: uuid.New(), AggregateID: agg, EventType: "course.course_archived", Payload: []byte("{oops")},
	}
	for name, row := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := codec.Encode(row)
			if !errors.Is(err, eventbus.ErrUnencodable) {
				t.Fatalf("want ErrUnencodable, got %v", err)
			}
			if eventing.IsTransient(err) {
				t.Fatal("an unencodable row must not be transient: no retry can fix it")
			}
		})
	}
}

func TestDecode_RejectsGarbage(t *testing.T) {
	for name, v := range map[string][]byte{"empty": nil, "not a frame": []byte("hello world"), "bad magic": {1, 0, 0, 0, 1, 0, 1}} {
		if _, err := eventbus.Decode(kafka.Record{Value: v}); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestLoadSchemas_FailsClearlyWhenASubjectIsMissing(t *testing.T) {
	reg := transporttest.NewRegistry(t)
	reg.Remove("smartcourse.course.v1.CoursePublished")
	reg.Remove("enrollment.events-value")
	_, err := eventbus.LoadSchemas(context.Background(), registry.New(reg.URL))
	if err == nil {
		t.Fatal("want an error")
	}
	for _, want := range []string{"smartcourse.course.v1.CoursePublished", "enrollment.events-value", "register-schemas"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestLoadSchemas_FailsWhenTheRegistryIsUnreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Port 1 on loopback refuses the connection.
	_, err := eventbus.LoadSchemas(ctx, registry.New("http://127.0.0.1:1"))
	if err == nil || !strings.Contains(err.Error(), "127.0.0.1:1") {
		t.Fatalf("want an error naming the registry address, got %v", err)
	}
}

// The resync payloads the stats check builds with empty or null fields go
// through the codec: a deleted course without an instructor, a deleted user
// without email or name, an active enrollment without completed_at. The
// handler reads the empty fields as their zero value.
func TestCodec_ResyncPayloadsWithEmptyFields(t *testing.T) {
	codec := eventbus.NewCodec(testSchemas(t))
	agg := uuid.New()
	cases := map[string]struct {
		in   map[string]any
		want map[string]any
		gone []string
	}{
		"resync.course_state": {
			in:   map[string]any{"course_id": agg, "instructor_id": nil, "status": "deleted"},
			want: map[string]any{"course_id": agg.String(), "status": "deleted"},
			gone: []string{"instructor_id"},
		},
		"resync.user_state": {
			in:   map[string]any{"user_id": agg, "email": "", "full_name": "", "role": "student", "status": "deleted"},
			want: map[string]any{"user_id": agg.String(), "role": "student", "status": "deleted"},
			gone: []string{"email", "full_name"},
		},
		"resync.enrollment_state": {
			in: map[string]any{"enrollment_id": agg, "course_id": agg, "student_id": agg, "status": "active",
				"enrolled_at": "2026-12-01T00:00:00Z", "completed_at": nil},
			want: map[string]any{"status": "active", "enrolled_at": "2026-12-01T00:00:00Z"},
			gone: []string{"completed_at"},
		},
	}
	for typ, c := range cases {
		t.Run(typ, func(t *testing.T) {
			row := rowFor(t, typ, c.in, agg)
			msg, err := codec.Encode(row)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := eventbus.Decode(kafka.Record{Topic: msg.Topic, Key: msg.Key, Value: msg.Value, Headers: msg.Headers})
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			var out map[string]any
			if err := json.Unmarshal(got.Payload, &out); err != nil {
				t.Fatal(err)
			}
			for k, v := range c.want {
				if out[k] != v {
					t.Errorf("%s = %v, want %v (%s)", k, out[k], v, got.Payload)
				}
			}
			for _, k := range c.gone {
				if v, ok := out[k]; ok && v != "" {
					t.Errorf("%s = %v, want empty (%s)", k, v, got.Payload)
				}
			}
		})
	}
}
