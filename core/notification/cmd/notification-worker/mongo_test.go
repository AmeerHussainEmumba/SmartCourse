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

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// What this file checks: until MongoDB is connected the sink reports every
// park as NOT parked (the consumer keeps the event, the job stays archived in
// Asynq) instead of dropping it; a park without a consumer is refused; error
// messages are capped to valid UTF-8; and the connection loop retries in the
// background until the worker stops.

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

func sampleDeadLetter() eventing.DeadLetter {
	return eventing.DeadLetter{
		Event:    eventing.DecodedEvent{EventID: uuid.New(), EventType: "progress.certificate_issued", Payload: []byte(`{}`), Seq: 3, OccurredAt: time.Now()},
		Consumer: "notification-dispatcher", Err: errors.New("boom"), Attempts: 3,
	}
}

func TestMongoSink_NotConnectedIsNotParked(t *testing.T) {
	m := newMongoSink(config.MongoConfig{URI: "mongodb://127.0.0.1:1"}, nil)
	if err := m.Park(context.Background(), sampleDeadLetter()); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("Park before connect = %v, want errMongoNotReady", err)
	}
	if err := m.ParkJob(context.Background(), asynqx.FailedTask{ID: "t", Type: "notification:deliver"}); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("ParkJob before connect = %v, want errMongoNotReady", err)
	}
	if err := m.Ping(context.Background()); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("Ping before connect = %v", err)
	}
}

func TestMongoSink_ParkNeedsAConsumer(t *testing.T) {
	d := sampleDeadLetter()
	d.Consumer = ""
	err := newMongoSink(config.MongoConfig{}, nil).Park(context.Background(), d)
	if err == nil || !strings.Contains(err.Error(), "consumer is required") {
		t.Fatalf("Park without a consumer = %v", err)
	}
}

func TestErrMessage_NilLongAndInvalidText(t *testing.T) {
	if got := errMessage(nil); got != "unknown error" {
		t.Fatalf("nil = %q", got)
	}
	long := strings.Repeat("a", maxParkedErrorLen-1) + "é" + "tail"
	if got := errMessage(errors.New(long)); got != strings.Repeat("a", maxParkedErrorLen-1) {
		t.Fatalf("capped message has %d bytes, want %d without a broken rune", len(got), maxParkedErrorLen-1)
	}
	if got := errMessage(errors.New("x\xffy")); got != "xy" {
		t.Fatalf("invalid UTF-8 = %q", got)
	}
}

func TestMongoSink_RunRetriesUntilStopped(t *testing.T) {
	var logs lockedLog
	m := newMongoSink(config.MongoConfig{
		URI: "mongodb://127.0.0.1:1/?directConnection=true", Database: "smartcourse",
		ConnectTimeout: 100 * time.Millisecond, ServerSelectionTimeout: 100 * time.Millisecond, OpTimeout: 100 * time.Millisecond,
	}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.run(ctx, slog.New(slog.NewTextHandler(&logs, nil))) }()
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "mongodb unavailable") {
		if time.Now().After(deadline) {
			t.Fatal("no unavailable log")
		}
		time.Sleep(20 * time.Millisecond)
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
