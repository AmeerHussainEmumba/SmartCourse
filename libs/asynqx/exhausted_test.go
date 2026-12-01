package asynqx

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestExhaustedHandler(t *testing.T) {
	f := FailedTask{ID: "t1", Type: "maintenance:prune", Queue: "ns:low", Err: errors.New("boom")}

	t.Run("parks and logs", func(t *testing.T) {
		var buf bytes.Buffer
		var got FailedTask
		ExhaustedHandler(slog.New(slog.NewTextHandler(&buf, nil)), func(_ context.Context, ft FailedTask) error { got = ft; return nil })(context.Background(), f)
		if got.ID != "t1" {
			t.Fatalf("park not called with the task: %+v", got)
		}
		if !strings.Contains(buf.String(), "exhausted its retries") || !strings.Contains(buf.String(), "parked in failed_events") {
			t.Errorf("log lines missing: %s", buf.String())
		}
	})
	t.Run("a park error is logged, not raised", func(t *testing.T) {
		var buf bytes.Buffer
		ExhaustedHandler(slog.New(slog.NewTextHandler(&buf, nil)), func(context.Context, FailedTask) error { return errors.New("mongodb is not connected") })(context.Background(), f)
		if !strings.Contains(buf.String(), "could not be parked") || strings.Contains(buf.String(), "parked in failed_events\"") {
			t.Errorf("unexpected log: %s", buf.String())
		}
	})
	t.Run("no park function", func(t *testing.T) {
		var buf bytes.Buffer
		ExhaustedHandler(slog.New(slog.NewTextHandler(&buf, nil)), nil)(context.Background(), f)
		if strings.Contains(buf.String(), "parked") || !strings.Contains(buf.String(), "exhausted") {
			t.Errorf("unexpected log: %s", buf.String())
		}
	})
}
