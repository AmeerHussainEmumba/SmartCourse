package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// What this file checks: a job that used its whole retry budget is parked as a
// job record (queue, task id, type, attempts = retries + 1) and counted only
// when really parked; the event sink keeps the Kafka source of the record,
// caps error messages to valid UTF-8, turns a store panic into "not parked",
// and the MongoDB connection loop retries in the background until stopped.

type panicStore struct{}

func (panicStore) ParkFailedEvent(context.Context, mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	panic("driver bug")
}

func TestParkJob_ParksTheTaskAsAJobRecordAndCountsIt(t *testing.T) {
	reg := telemetry.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	counted := func() float64 {
		mfs, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		var n float64
		for _, mf := range mfs {
			if mf.GetName() == "dead_letter_total" {
				for _, mm := range mf.GetMetric() {
					n += mm.GetCounter().GetValue()
				}
			}
		}
		return n
	}
	st := &fakeStore{}
	d := newDeadLetters(config.MongoConfig{}, m)
	d.override = st
	f := asynqx.FailedTask{ID: "t-1", Type: "analytics:prune_tombstones", Queue: "analytics:low", Payload: []byte(`{}`), Retried: 4, MaxRetry: 4, Err: errors.New("db down")}
	if err := d.ParkJob(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	if len(st.got) != 1 {
		t.Fatalf("parked %d, want 1", len(st.got))
	}
	in := st.got[0]
	want := mongostore.JobParkInput("analytics:low", "t-1", "analytics:prune_tombstones", []byte(`{}`), 5, "db down")
	if in.EventID != want.EventID || in.Consumer != want.Consumer || in.EventType != mongostore.JobEventType ||
		in.Topic != "analytics:low" || in.Attempts != 5 || in.Err != "db down" {
		t.Fatalf("park input = %+v, want %+v", in, want)
	}
	if n := counted(); n != 1 {
		t.Fatalf("dead_letter_total = %v, want 1", n)
	}

	st.err = errors.New("mongo down")
	if err := d.ParkJob(context.Background(), f); err == nil || !strings.Contains(err.Error(), "t-1") {
		t.Fatalf("failed park = %v, want an error naming the task", err)
	}
	if n := counted(); n != 1 {
		t.Fatalf("dead_letter_total = %v: a failed park must not count", n)
	}
}

func TestParkJob_NotConnectedOrPanickingIsNotParked(t *testing.T) {
	d := newDeadLetters(config.MongoConfig{URI: "mongodb://127.0.0.1:1"}, nil)
	if err := d.ParkJob(context.Background(), asynqx.FailedTask{ID: "x", Type: "y"}); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("ParkJob before connect = %v, want errMongoNotReady", err)
	}
	d.override = panicStore{}
	if err := d.ParkJob(context.Background(), asynqx.FailedTask{ID: "x", Type: "y"}); err == nil || !strings.Contains(err.Error(), "panic parking job: driver bug") {
		t.Fatalf("ParkJob with a panicking store = %v", err)
	}
	if err := d.Park(context.Background(), deadLetter()); err == nil || !strings.Contains(err.Error(), "panic parking event: driver bug") {
		t.Fatalf("Park with a panicking store = %v", err)
	}
	// With a store installed for tests, Ping reports ready.
	if err := d.Ping(context.Background()); err != nil {
		t.Fatalf("Ping with an override = %v", err)
	}
}

func TestPark_KeepsTheKafkaSourceOfTheRecord(t *testing.T) {
	st := &fakeStore{}
	d := newDeadLetters(config.MongoConfig{}, nil)
	d.override = st
	ctx := eventing.WithSource(context.Background(), eventing.Source{Topic: "course.events", SchemaID: 9})
	if err := d.Park(ctx, deadLetter()); err != nil {
		t.Fatal(err)
	}
	if st.got[0].Topic != "course.events" || st.got[0].SchemaID != 9 {
		t.Fatalf("topic %q schema %d, want course.events 9", st.got[0].Topic, st.got[0].SchemaID)
	}
}

func TestErrMessage_NilLongAndInvalidText(t *testing.T) {
	if got := errMessage(nil); got != "unknown error" {
		t.Fatalf("nil = %q", got)
	}
	long := strings.Repeat("a", maxErrorLen-1) + "é" + "tail"
	if got := errMessage(errors.New(long)); got != strings.Repeat("a", maxErrorLen-1) {
		t.Fatalf("capped message has %d bytes, want %d without a broken rune", len(got), maxErrorLen-1)
	}
	if got := errMessage(errors.New("bad \xff")); got != "bad " {
		t.Fatalf("invalid UTF-8 = %q", got)
	}
}

type lockedBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuf) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func TestDeadLetters_RunRetriesAnUnreachableMongoUntilStopped(t *testing.T) {
	var logs lockedBuf
	d := newDeadLetters(config.MongoConfig{
		URI: "mongodb://127.0.0.1:1/?directConnection=true", Database: "analytics",
		ConnectTimeout: 100 * time.Millisecond, ServerSelectionTimeout: 100 * time.Millisecond, OpTimeout: 100 * time.Millisecond,
	}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.run(ctx, slog.New(slog.NewTextHandler(&logs, nil))) }()
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "mongodb unavailable") {
		if time.Now().After(deadline) {
			t.Fatal("no unavailable log")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := d.Ping(context.Background()); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("Ping while down = %v", err)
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
