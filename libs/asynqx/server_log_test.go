package asynqx

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/hibiken/asynq"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// A completed task logs one INFO line with the job's type and duration
// and the trace ids of its span; a failed attempt logs no completion line.
func TestHandle_LogsOneLineWhenTheJobCompletes(t *testing.T) {
	tp, err := telemetry.SetupWithExporter(telemetry.Config{Enabled: true, ServiceName: "test", SampleRatio: 1}, tracetest.NewInMemoryExporter())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	var buf bytes.Buffer
	s, err := NewServer(ServerConfig{Redis: RedisClient("localhost:6379", "", 0), Logger: slog.New(slog.NewJSONHandler(&buf, nil))})
	if err != nil {
		t.Fatal(err)
	}
	s.Handle("ok", func(context.Context, *Task) error { return nil })
	s.Handle("bad", func(context.Context, *Task) error { return errors.New("boom") })

	if err := s.mux.ProcessTask(context.Background(), asynq.NewTask("bad", nil)); err == nil {
		t.Fatal("the failing handler returned nil")
	}
	if strings.Contains(buf.String(), "job completed") {
		t.Fatalf("a failed attempt logged a completion line: %s", buf.String())
	}
	if err := s.mux.ProcessTask(context.Background(), asynq.NewTask("ok", nil)); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("want one log line, got %d: %s", len(lines), buf.String())
	}
	for _, key := range []string{`"level":"INFO"`, `"msg":"job completed"`, `"type":"ok"`, `"duration_ms":`} {
		if !strings.Contains(lines[0], key) {
			t.Errorf("line lacks %s: %s", key, lines[0])
		}
	}
	for _, key := range []string{`"trace_id":`, `"span_id":`} {
		if n := strings.Count(lines[0], key); n != 1 {
			t.Errorf("%s appears %d times, want once: %s", key, n, lines[0])
		}
	}
}
