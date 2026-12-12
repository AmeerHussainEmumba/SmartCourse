package consume

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/transporttest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing/delivery"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/registry"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// logLines runs one record through Consumers.handle with a stub deliver and
// returns what was logged, one entry per line.
func logLines(t *testing.T, h delivery.Handler, deliver deliverFunc) (lines []string, eventID string, err error) {
	t.Helper()
	tp, terr := telemetry.SetupWithExporter(telemetry.Config{Enabled: true, ServiceName: "test", SampleRatio: 1}, tracetest.NewInMemoryExporter())
	if terr != nil {
		t.Fatal(terr)
	}
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	schemas, serr := eventbus.LoadSchemas(context.Background(), registry.New(transporttest.NewRegistry(t).URL))
	if serr != nil {
		t.Fatal(serr)
	}
	evt := eventing.DecodedEvent{
		Seq: 42, EventID: uuid.New(), AggregateType: "course", AggregateID: uuid.New(), EventType: "course.course_archived",
		SchemaVersion: 1, Payload: []byte(`{"course_id":"` + uuid.NewString() + `"}`),
	}
	msg, eerr := eventbus.NewCodec(schemas).Encode(evt)
	if eerr != nil {
		t.Fatal(eerr)
	}
	var buf bytes.Buffer
	c, cerr := newConsumers(config.KafkaConfig{Brokers: []string{"localhost:9092"}}, []delivery.Handler{h}, deliver,
		[]ConsumerOption{WithTracing(true), WithLogger(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))})
	if cerr != nil {
		t.Fatal(cerr)
	}
	err = c.handle(context.Background(), c.groups[0], kafka.Record{Topic: msg.Topic, Key: msg.Key, Value: msg.Value, Headers: msg.Headers})
	for _, l := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if l != "" {
			lines = append(lines, l)
		}
	}
	return lines, evt.EventID.String(), err
}

func onceEach(t *testing.T, line string, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if n := strings.Count(line, `"`+k+`":`); n != 1 {
			t.Errorf("key %s appears %d times, want once: %s", k, n, line)
		}
	}
}

func TestHandle_LogsOneLinePerHandledEvent(t *testing.T) {
	h := delivery.NewHandler("audit-test", []string{"course.course_archived"}, nil)
	ok := func(context.Context, delivery.Handler, eventing.DecodedEvent) (bool, error) { return false, nil }

	lines, eventID, err := logLines(t, h, ok)
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 1 {
		t.Fatalf("want one line, got %d: %v", len(lines), lines)
	}
	l := lines[0]
	for _, want := range []string{`"level":"INFO"`, `"msg":"event handled"`, `"consumer":"audit-test"`, `"event_type":"course.course_archived"`,
		`"event_id":"` + eventID + `"`, `"event_seq":42`, `"duration_ms":`} {
		if !strings.Contains(l, want) {
			t.Errorf("line lacks %s: %s", want, l)
		}
	}
	onceEach(t, l, "trace_id", "span_id", "event_id", "consumer")

	// A duplicate is skipped at DEBUG, not INFO.
	dup := func(context.Context, delivery.Handler, eventing.DecodedEvent) (bool, error) { return true, nil }
	lines, _, err = logLines(t, h, dup)
	if err != nil || len(lines) != 1 || !strings.Contains(lines[0], `"level":"DEBUG"`) || strings.Contains(lines[0], "event handled") {
		t.Fatalf("a duplicate must log one DEBUG line and no 'event handled': %v %v", lines, err)
	}
	onceEach(t, lines[0], "trace_id", "event_id")

	// A failed handler logs no success line.
	bad := func(context.Context, delivery.Handler, eventing.DecodedEvent) (bool, error) {
		return false, errors.New("boom")
	}
	lines, _, err = logLines(t, h, bad)
	if err == nil || len(lines) != 0 {
		t.Fatalf("a failure returns the error and logs no success line: %v %v", lines, err)
	}
}

// A stream-mode handler that panics is logged with event_id once (the context
// logger carries it) next to the trace ids.
func TestHandle_PanicLineCarriesEventIDOnce(t *testing.T) {
	h := delivery.NewHandler("audit-test", []string{"course.course_archived"}, func(context.Context, *gorm.DB, eventing.DecodedEvent) error { panic("x") })
	lines, _, err := logLines(t, h, deliverStream)
	if err == nil || len(lines) != 1 || !strings.Contains(lines[0], "event handler panicked") {
		t.Fatalf("want one panic line and an error: %v %v", lines, err)
	}
	onceEach(t, lines[0], "event_id", "trace_id", "span_id")
}
