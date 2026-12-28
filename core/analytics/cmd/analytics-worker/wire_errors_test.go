package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// What this file checks: the worker's build steps refuse a configuration that
// cannot work (a pool of zero workers, a job without a body) instead of
// starting half wired, and the consumers wait for Kafka with a growing back-off
// while it is not ready, stopping cleanly when the worker stops.

func TestBuildAsynq_RefusesAnEmptyPoolOrAJobWithoutABody(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	bad := &config.Config{Asynq: config.AsynqConfig{CriticalConcurrency: 1, DefaultConcurrency: 0, LowConcurrency: 1, ShutdownTimeout: time.Second}}
	if _, _, err := buildAsynq(bad, quiet, nil, nil); err == nil || !strings.Contains(err.Error(), "build asynq servers") {
		t.Fatalf("buildAsynq with a zero pool = %v", err)
	}
	ok := &config.Config{Asynq: config.AsynqConfig{CriticalConcurrency: 1, DefaultConcurrency: 1, LowConcurrency: 1, ShutdownTimeout: time.Second}}
	if _, _, err := buildAsynq(ok, quiet, []jobs.Job{{Name: "analytics:nothing", Spec: "@every 1h"}}, nil); err == nil || !strings.Contains(err.Error(), "has no Run") {
		t.Fatalf("buildAsynq with a job without Run = %v", err)
	}
}

func TestRunConsumers_WaitsForKafkaAndStopsWithTheWorker(t *testing.T) {
	var logs lockedBuf
	prepare := func(context.Context, config.KafkaConfig) error {
		return errors.New("broker not reachable")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runConsumers(ctx, slog.New(slog.NewTextHandler(&logs, nil)), kafkaCfg(), nil, nil, prepare)
	}()
	// The first retry comes after one second; wait for the second attempt's log.
	deadline := time.Now().Add(10 * time.Second)
	for strings.Count(logs.String(), "kafka not ready") < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("no retry logged: %q", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(logs.String(), "retry_in=2s") {
		t.Fatalf("the back-off did not double: %q", logs.String())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runConsumers did not stop")
	}
}
