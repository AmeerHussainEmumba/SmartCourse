package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

type fakeParker struct {
	got []mongostore.ParkInput
	err error
	do  func()
}

func (f *fakeParker) ParkFailedEvent(_ context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	if f.do != nil {
		f.do()
	}
	if f.err != nil {
		return nil, f.err
	}
	f.got = append(f.got, in)
	return &mongostore.FailedEvent{}, nil
}

func sampleJob() asynqx.FailedTask {
	return asynqx.FailedTask{Queue: "identity:low", ID: "task-1", Type: "identity:cleanup-signups", Payload: []byte(`{}`), Retried: 4, Err: errors.New("boom")}
}

func TestParkSink_ParksTheJobAndCountsOnlyWhatWasParked(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeParker{}
	s := newParkSink(store, m)
	if err := s.ParkJob(context.Background(), sampleJob()); err != nil {
		t.Fatal(err)
	}
	in := store.got[0]
	if in.Attempts != 5 || in.Err != "boom" {
		t.Fatalf("parked %+v", in)
	}
	if got := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues(in.Consumer)); got != 1 {
		t.Errorf("dead_letter_total = %v, want 1", got)
	}

	// A failed park is an error ("not parked") and is not counted as a dead letter.
	store.err = errors.New("mongo down")
	if err := s.ParkJob(context.Background(), sampleJob()); err == nil {
		t.Fatal("a failed park returned nil: the job would be dropped unparked")
	}
	if got := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues(in.Consumer)); got != 1 {
		t.Errorf("dead_letter_total = %v after a failed park, want still 1", got)
	}
}

func TestParkSink_NeverPanicsAndBoundsTheError(t *testing.T) {
	s := newParkSink(&fakeParker{do: func() { panic("driver bug") }}, nil)
	if err := s.ParkJob(context.Background(), sampleJob()); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Errorf("panic in the store: %v", err)
	}
	if err := (*parkSink)(nil).ParkJob(context.Background(), sampleJob()); !errors.Is(err, errMongoNotReady) {
		t.Errorf("nil sink: %v", err)
	}
	// A long and non-UTF-8 error is bounded and valid.
	store := &fakeParker{}
	f := sampleJob()
	f.Err = errors.New(strings.Repeat("x", 5000) + "\xff")
	if err := newParkSink(store, nil).ParkJob(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	if n := len(store.got[0].Err); n > maxErrorLen {
		t.Errorf("stored error is %d bytes, cap %d", n, maxErrorLen)
	}
}

// A store that hangs is cut off by the park timeout and reported as not parked.
func TestParkSink_TimesOutAHangingStore(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	s := newParkSink(blockingParker{}, m)
	s.timeout = 50 * time.Millisecond
	start := time.Now()
	err = s.ParkJob(context.Background(), sampleJob())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ParkJob = %v, want a deadline error", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("ParkJob took %v, the timeout was ignored", time.Since(start))
	}
}

type blockingParker struct{}

func (blockingParker) ParkFailedEvent(ctx context.Context, _ mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// Until MongoDB is connected the sink reports "not parked".
func TestMongoConn_NotConnectedMeansNotParked(t *testing.T) {
	mc := &mongoConn{}
	if err := newParkSink(mc, nil).ParkJob(context.Background(), sampleJob()); !errors.Is(err, errMongoNotReady) {
		t.Errorf("ParkJob before connect = %v, want errMongoNotReady", err)
	}
	if mc.Ping(context.Background()) == nil {
		t.Error("Ping succeeded without a connection")
	}
}

// A link mail that failed for good is parked without its raw token (a live
// reset or verification link) and without the address, also in the error.
func TestParkSink_RedactsALinkMail(t *testing.T) {
	store := &fakeParker{}
	s := newParkSink(store, nil)
	const email, token = "victim@example.com", "raw-token-abc123"
	f := asynqx.FailedTask{
		Queue: "identity:critical", ID: "link-1", Type: linkmail.TaskSendLink,
		Payload: []byte(`{"Kind":"verify","Email":"` + email + `","Token":"` + token + `"}`),
		Retried: 2, Err: errors.New("550 mailbox unavailable <" + email + ">"),
	}
	if err := s.ParkJob(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	in := store.got[0]
	for _, part := range []string{string(in.Payload), in.Err} {
		if strings.Contains(part, email) || strings.Contains(part, token) {
			t.Fatalf("parked %q leaks the link", part)
		}
	}
	if string(in.Payload) != `{"Kind":"verify","Redacted":true}` || in.Attempts != 3 {
		t.Errorf("parked %+v", in)
	}
}

// A job that failed without an error is still recorded, as "unknown error".
func TestErrMessage_NilIsNamed(t *testing.T) {
	if got := errMessage(nil); got != "unknown error" {
		t.Fatalf("errMessage(nil) = %q", got)
	}
}

// While MongoDB is unreachable run keeps retrying in the background, the sink
// stays "not parked", and run returns nil once the worker stops.
func TestMongoConn_RunRetriesUntilStopped(t *testing.T) {
	var logs syncLog
	mc := &mongoConn{cfg: config.MongoConfig{
		URI: "mongodb://127.0.0.1:1/?directConnection=true", Database: "audit",
		ConnectTimeout: 100 * time.Millisecond, ServerSelectionTimeout: 100 * time.Millisecond, OpTimeout: 100 * time.Millisecond,
	}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mc.run(ctx, slog.New(slog.NewTextHandler(&logs, nil))) }()
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "mongodb unavailable") {
		if time.Now().After(deadline) {
			t.Fatal("no unavailable log")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := mc.Ping(context.Background()); !errors.Is(err, errMongoNotReady) {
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

type syncLog struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncLog) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncLog) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }
