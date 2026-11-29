package relay

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/logging"
)

type pubFunc func(context.Context, DecodedEvent) error

func (f pubFunc) Publish(ctx context.Context, e DecodedEvent) error { return f(ctx, e) }

// observedCtx is the context the observer (eventbus.RelayObserver) hands to
// publish: a valid span context, and a logger that already carries event_id.
func observedCtx(buf *bytes.Buffer, evt DecodedEvent) context.Context {
	ctx := logging.WithContext(context.Background(), slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	}))
	return logging.ContextWithEventID(ctx, evt.EventID.String())
}

func onceEach(t *testing.T, line string, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if n := strings.Count(line, `"`+k+`":`); n != 1 {
			t.Errorf("key %s appears %d times, want once: %s", k, n, line)
		}
	}
}

// The relay's per-event lines carry event_id exactly once even though the
// observer's context logger already has it (JSON duplicate keys are invalid for
// strict parsers), and the success line carries the trace ids.
func TestPublish_LogLinesCarryEventIDOnce(t *testing.T) {
	evt := DecodedEvent{OutboxID: 7, EventID: uuid.New(), EventType: "course.course_archived"}

	var buf bytes.Buffer
	ctx := observedCtx(&buf, evt)
	New(nil, pubFunc(func(context.Context, DecodedEvent) error { return nil })).publish(ctx, evt)
	line := strings.TrimSpace(buf.String())
	if strings.Count(line, "\n") != 0 || !strings.Contains(line, `"msg":"relay published event"`) || !strings.Contains(line, `"level":"DEBUG"`) {
		t.Fatalf("want one DEBUG publish line, got: %s", line)
	}
	onceEach(t, line, "event_id", "trace_id", "span_id", "outbox_id", "event_type")

	buf.Reset()
	New(nil, pubFunc(func(context.Context, DecodedEvent) error { return errors.New("broker down") })).publish(ctx, evt)
	line = strings.TrimSpace(buf.String())
	if !strings.Contains(line, `"msg":"relay publish failed"`) {
		t.Fatalf("no failure line: %s", line)
	}
	onceEach(t, line, "event_id", "trace_id", "span_id")

	// Without an observer the context logger has no event_id and the line adds it.
	buf.Reset()
	ctx = logging.WithContext(context.Background(), slog.New(slog.NewJSONHandler(&buf, nil)))
	New(nil, pubFunc(func(context.Context, DecodedEvent) error { return errors.New("x") })).publish(ctx, evt)
	onceEach(t, buf.String(), "event_id")
}
