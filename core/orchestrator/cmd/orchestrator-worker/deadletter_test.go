package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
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

func sampleEvent() eventing.DecodedEvent {
	return eventing.DecodedEvent{
		EventID: uuid.New(), AggregateID: uuid.New(), AggregateType: "user", EventType: "course.course_published",
		Payload: []byte(`{}`), OccurredAt: time.Now(), Seq: 7, SchemaVersion: 1,
	}
}

func TestParkSink_MapsTheEventAndCountsOnlyWhatWasParked(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeParker{}
	s := newParkSink(store, m)
	evt := sampleEvent()
	err = s.Park(context.Background(), eventing.DeadLetter{
		Event: evt, Consumer: "relay", Err: errors.New("boom"), Attempts: 8,
		History: []error{errors.New("a"), errors.New("b")},
	})
	if err != nil {
		t.Fatal(err)
	}
	in := store.got[0]
	if in.EventID != evt.EventID.String() || in.Consumer != "relay" || in.EventType != evt.EventType ||
		in.Attempts != 8 || in.Seq != 7 || in.Err != "boom" || len(in.History) != 2 {
		t.Fatalf("parked %+v", in)
	}
	if got := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues("relay")); got != 1 {
		t.Errorf("dead_letter_total = %v, want 1", got)
	}

	// A failed park is an error ("not parked": the transport keeps the event) and
	// is not counted as a dead letter.
	store.err = errors.New("mongo down")
	if err := s.Park(context.Background(), eventing.DeadLetter{Event: evt, Consumer: "relay", Err: errors.New("x")}); err == nil {
		t.Fatal("a failed park returned nil: the event would be dropped unparked")
	}
	if got := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues("relay")); got != 1 {
		t.Errorf("dead_letter_total = %v after a failed park, want still 1", got)
	}
}

func TestParkSink_NeverPanicsAndRejectsBadInput(t *testing.T) {
	s := newParkSink(&fakeParker{do: func() { panic("driver bug") }}, nil)
	if err := s.Park(context.Background(), eventing.DeadLetter{Event: sampleEvent(), Consumer: "c", Err: errors.New("x")}); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Errorf("panic in the store: %v", err)
	}
	if err := newParkSink(&fakeParker{}, nil).Park(context.Background(), eventing.DeadLetter{Event: sampleEvent()}); err == nil {
		t.Error("an empty consumer name was accepted")
	}
	if err := (*parkSink)(nil).Park(context.Background(), eventing.DeadLetter{}); !errors.Is(err, errMongoNotReady) {
		t.Errorf("nil sink: %v", err)
	}
	// A long and non-UTF-8 error is bounded and valid.
	store := &fakeParker{}
	long := errors.New(strings.Repeat("x", 5000) + "\xff")
	if err := newParkSink(store, nil).Park(context.Background(), eventing.DeadLetter{Event: sampleEvent(), Consumer: "c", Err: long}); err != nil {
		t.Fatal(err)
	}
	if n := len(store.got[0].Err); n > maxErrorLen {
		t.Errorf("stored error is %d bytes, cap %d", n, maxErrorLen)
	}
}

// A store that hangs is cut off by the park timeout and reported as not parked,
// so the publish activity retries instead of blocking or dropping the event.
func TestParkSink_TimesOutAHangingStore(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	s := newParkSink(blockingParker{}, m)
	s.timeout = 50 * time.Millisecond
	start := time.Now()
	err = s.Park(context.Background(), eventing.DeadLetter{Event: sampleEvent(), Consumer: eventing.PublishConsumer, Err: errors.New("x")})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Park = %v, want a deadline error", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Errorf("Park took %v, the timeout was ignored", time.Since(start))
	}
	if got := testutil.ToFloat64(m.DeadLetterTotal.WithLabelValues(eventing.PublishConsumer)); got != 0 {
		t.Errorf("dead_letter_total = %v after a timed-out park, want 0", got)
	}
}

type blockingParker struct{}

func (blockingParker) ParkFailedEvent(ctx context.Context, _ mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// Until MongoDB is connected the sink reports "not parked", so the transport
// keeps the event retryable.
func TestMongoConn_NotConnectedMeansNotParked(t *testing.T) {
	mc := &mongoConn{}
	err := newParkSink(mc, nil).Park(context.Background(), eventing.DeadLetter{Event: sampleEvent(), Consumer: "c", Err: errors.New("x")})
	if !errors.Is(err, errMongoNotReady) {
		t.Errorf("Park before connect = %v, want errMongoNotReady", err)
	}
	if mc.Ping(context.Background()) == nil {
		t.Error("Ping succeeded without a connection")
	}
}
