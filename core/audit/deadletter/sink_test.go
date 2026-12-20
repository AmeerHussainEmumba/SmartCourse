package deadletter_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/audit/deadletter"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
)

// What this file checks: the Sink maps a give-up onto the failed_events
// input field for field, rejects what it cannot park (no store, no consumer),
// reports a store failure as "not parked", never panics, and bounds each call
// by its timeout even when the caller's context is already cancelled.

type fakeStore struct {
	mu       sync.Mutex
	got      []mongostore.ParkInput
	err      error
	panicMsg string
	block    bool // wait for the context to end
	deadline time.Duration
}

func (f *fakeStore) ParkFailedEvent(ctx context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	if f.panicMsg != "" {
		panic(f.panicMsg)
	}
	if dl, ok := ctx.Deadline(); ok {
		f.deadline = time.Until(dl)
	}
	if f.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, in)
	if f.err != nil {
		return nil, f.err
	}
	return &mongostore.FailedEvent{}, nil
}

func event() eventing.DecodedEvent {
	actor := uuid.New()
	return eventing.DecodedEvent{
		Seq: 7, EventID: uuid.New(), AggregateType: "course", AggregateID: uuid.New(), EventType: "course.published",
		SchemaVersion: 2, Payload: json.RawMessage(`{"a":1}`),
		OccurredAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("PKT", 5*3600)),
		TraceID:    "trace", SpanID: "span", ActorID: &actor,
	}
}

func TestPark_MapsEveryFieldOfTheGiveUp(t *testing.T) {
	st := &fakeStore{}
	e := event()
	err := deadletter.NewSink(st).Park(context.Background(), deadletter.Parked{
		Event: e, SchemaID: 12, Topic: "course.events", Consumer: "analytics", Attempts: 3,
		Err: errors.New("last"), History: []error{errors.New("first"), nil, errors.New("last")},
	})
	require.NoError(t, err)
	require.Len(t, st.got, 1)
	in := st.got[0]
	require.Equal(t, e.EventID.String(), in.EventID)
	require.Equal(t, "analytics", in.Consumer)
	require.Equal(t, "course.published", in.EventType)
	require.Equal(t, "course.events", in.Topic)
	require.Equal(t, "course", in.AggregateType)
	require.Equal(t, e.AggregateID.String(), in.AggregateID)
	require.JSONEq(t, `{"a":1}`, string(in.Payload))
	require.EqualValues(t, 7, in.Seq)
	require.EqualValues(t, 12, in.SchemaID)
	require.EqualValues(t, 2, in.SchemaVersion)
	require.Equal(t, time.UTC, in.OccurredAt.Location(), "stored in UTC")
	require.True(t, in.OccurredAt.Equal(e.OccurredAt))
	require.Equal(t, "trace", in.TraceID)
	require.Equal(t, "span", in.SpanID)
	require.Equal(t, e.ActorID.String(), in.ActorID)
	require.Equal(t, 3, in.Attempts)
	require.Equal(t, "last", in.Err)
	require.Equal(t, []string{"first", "unknown error", "last"}, in.History, "a nil history entry is named, not dropped")
}

func TestPark_ASystemEventHasNoActorAndANilErrorIsNamed(t *testing.T) {
	st := &fakeStore{}
	e := event()
	e.ActorID = nil
	require.NoError(t, deadletter.NewSink(st).Park(context.Background(), deadletter.Parked{Event: e, Consumer: "c"}))
	require.Empty(t, st.got[0].ActorID)
	require.Equal(t, "unknown error", st.got[0].Err)
	require.Empty(t, st.got[0].History)
}

func TestPark_ALongOrInvalidErrorIsCappedToValidUTF8(t *testing.T) {
	st := &fakeStore{}
	// 1999 ASCII bytes then a 3-byte rune: the cap at 2000 bytes cuts the rune.
	msg := strings.Repeat("x", 1999) + "€" + strings.Repeat("y", 50)
	require.NoError(t, deadletter.NewSink(st).Park(context.Background(), deadletter.Parked{
		Event: event(), Consumer: "c", Err: errors.New(msg), History: []error{errors.New("bad \xff byte")},
	}))
	got := st.got[0]
	require.Equal(t, strings.Repeat("x", 1999), got.Err, "cut at 2000 bytes without a broken rune")
	require.Equal(t, "bad  byte", got.History[0], "invalid UTF-8 is dropped")
}

func TestPark_RefusesWhatItCannotPark(t *testing.T) {
	var nilSink *deadletter.Sink
	require.ErrorIs(t, nilSink.Park(context.Background(), deadletter.Parked{Consumer: "c"}), deadletter.ErrNoStore)
	require.ErrorIs(t, deadletter.NewSink(nil).Park(context.Background(), deadletter.Parked{Consumer: "c"}), deadletter.ErrNoStore)

	st := &fakeStore{}
	err := deadletter.NewSink(st).Park(context.Background(), deadletter.Parked{Event: event()})
	require.ErrorIs(t, err, mongostore.ErrInvalid)
	require.Empty(t, st.got, "nothing reaches the store without a consumer")
}

func TestPark_AStoreErrorMeansNotParked(t *testing.T) {
	boom := errors.New("mongo down")
	e := event()
	err := deadletter.NewSink(&fakeStore{err: boom}).Park(context.Background(), deadletter.Parked{Event: e, Consumer: "analytics"})
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, e.EventID.String())
	require.ErrorContains(t, err, "analytics")
}

func TestPark_APanickingStoreIsAnError(t *testing.T) {
	err := deadletter.NewSink(&fakeStore{panicMsg: "nil map"}).Park(context.Background(), deadletter.Parked{Event: event(), Consumer: "c"})
	require.ErrorContains(t, err, "panic parking event: nil map")
}

func TestPark_IsBoundedByItsTimeoutAndDetachedFromCancellation(t *testing.T) {
	st := &fakeStore{block: true}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a process shutting down still tries to park
	start := time.Now()
	err := deadletter.NewSink(st, deadletter.WithParkTimeout(50*time.Millisecond)).Park(ctx, deadletter.Parked{Event: event(), Consumer: "c"})
	require.ErrorIs(t, err, context.DeadlineExceeded, "the store saw the sink's deadline, not the caller's cancellation")
	require.Less(t, time.Since(start), 2*time.Second)
}

func TestWithParkTimeout_IgnoresANonPositiveValue(t *testing.T) {
	st := &fakeStore{}
	require.NoError(t, deadletter.NewSink(st, deadletter.WithParkTimeout(0), deadletter.WithParkTimeout(-time.Second)).
		Park(context.Background(), deadletter.Parked{Event: event(), Consumer: "c"}))
	require.InDelta(t, deadletter.DefaultParkTimeout.Seconds(), st.deadline.Seconds(), 1, "the default timeout stays")
}

func TestForRelay_KeepsTheTopicAndSchemaIDOfTheSource(t *testing.T) {
	st := &fakeStore{}
	sink := deadletter.ForRelay(deadletter.NewSink(st))
	e := event()
	ctx := eventing.WithSource(context.Background(), eventing.Source{Topic: "identity.events", SchemaID: 41})
	require.NoError(t, sink.Park(ctx, eventing.DeadLetter{Event: e, Consumer: "audit", Err: errors.New("x"), Attempts: 5, History: []error{errors.New("x")}}))
	require.Equal(t, "identity.events", st.got[0].Topic)
	require.EqualValues(t, 41, st.got[0].SchemaID)
	require.Equal(t, 5, st.got[0].Attempts)
	require.Equal(t, []string{"x"}, st.got[0].History)

	// No source (in-process): no topic and no schema id.
	require.NoError(t, sink.Park(context.Background(), eventing.DeadLetter{Event: e, Consumer: "audit"}))
	require.Empty(t, st.got[1].Topic)
	require.Zero(t, st.got[1].SchemaID)
}
