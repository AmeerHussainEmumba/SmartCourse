package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// What this file checks: a job that used its whole retry budget is parked as a
// job record (attempts = retries + 1, the job's consumer name), counted once
// only when stored; a failed or panicking store and a sink without a store
// report "not parked"; an event's actor is kept; a nil error is named.

func TestParkJob_RecordsTheJobAndCountsItOnce(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeParker{}
	s := newParkSink(store, m)
	task := asynqx.FailedTask{ID: "t1", Type: "course:release_stale_publishes", Queue: "default", Payload: []byte(`{}`), Retried: 4, Err: errors.New("db down")}
	if err := s.ParkJob(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	want := mongostore.JobParkInput("default", "t1", task.Type, task.Payload, 5, "db down")
	got := store.got[0]
	if got.EventID != want.EventID || got.Consumer != want.Consumer || got.Attempts != 5 || got.Err != "db down" || got.Topic != "default" {
		t.Fatalf("parked %+v, want %+v", got, want)
	}
	if n := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues(want.Consumer)); n != 1 {
		t.Fatalf("dead_letter_total = %v, want 1", n)
	}

	store.err = errors.New("mongo down")
	if err := s.ParkJob(context.Background(), task); err == nil {
		t.Fatal("a failed park returned nil")
	}
	if n := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues(want.Consumer)); n != 1 {
		t.Fatalf("dead_letter_total = %v after a failed park, want still 1", n)
	}
}

func TestParkJob_NeverPanicsAndNeedsAStore(t *testing.T) {
	err := newParkSink(&fakeParker{do: func() { panic("driver bug") }}, nil).ParkJob(context.Background(), asynqx.FailedTask{ID: "t", Type: "x"})
	if err == nil {
		t.Fatal("a panicking store returned nil")
	}
	var nilSink *parkSink
	if err := nilSink.ParkJob(context.Background(), asynqx.FailedTask{}); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("nil sink: %v", err)
	}
	if err := newParkSink(nil, nil).ParkJob(context.Background(), asynqx.FailedTask{}); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("no store: %v", err)
	}
	// Without metrics a park still succeeds.
	store := &fakeParker{}
	if err := newParkSink(store, nil).ParkJob(context.Background(), asynqx.FailedTask{ID: "t", Type: "x"}); err != nil {
		t.Fatal(err)
	}
	if store.got[0].Err != "unknown error" {
		t.Fatalf("a nil error is stored as %q", store.got[0].Err)
	}
}

func TestPark_KeepsTheActorOfAUserEvent(t *testing.T) {
	store := &fakeParker{}
	evt := sampleEvent()
	actor := uuid.New()
	evt.ActorID = &actor
	if err := newParkSink(store, nil).Park(context.Background(), eventing.DeadLetter{Event: evt, Consumer: "c"}); err != nil {
		t.Fatal(err)
	}
	if store.got[0].ActorID != actor.String() || store.got[0].Err != "unknown error" {
		t.Fatalf("parked %+v", store.got[0])
	}
}

type lockedLog struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedLog) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

// While MongoDB is unreachable run retries with backoff (the second attempt
// comes after the first second), the sink stays "not parked", the URI's
// password is never logged, and run returns nil when the worker stops.
func TestMongoConn_RunRetriesWithBackoffUntilStopped(t *testing.T) {
	var logs lockedLog
	mc := &mongoConn{cfg: config.MongoConfig{
		URI: "mongodb://u:hunter2@127.0.0.1:1/?directConnection=true", Database: "course",
		ConnectTimeout: 100 * time.Millisecond, ServerSelectionTimeout: 100 * time.Millisecond, OpTimeout: 100 * time.Millisecond,
	}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mc.run(ctx, slog.New(slog.NewTextHandler(&logs, nil))) }()
	deadline := time.Now().Add(15 * time.Second)
	for strings.Count(logs.String(), "mongodb unavailable") < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("no second attempt; logs: %s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if strings.Contains(logs.String(), "hunter2") {
		t.Fatal("the password was logged")
	}
	if err := newParkSink(mc, nil).ParkJob(context.Background(), asynqx.FailedTask{ID: "t", Type: "x"}); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("ParkJob while down = %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancel")
	}
}
