//go:build integration

// The Kafka transport end to end (ADR-0029), against real Postgres and a real
// broker (the apache/kafka image docker-compose pins): Publisher -> encoded
// Envelope on a topic -> consumer group -> the registered handler in an
// eventing.Deliver transaction -> offset commit. Each test builds its own broker,
// because the topics are fixed by RFC §6.5 and a second test's group would
// otherwise read the first test's records.
//
// Not covered: the real Schema Registry (a stand-in serves ids and versions),
// a Confluent-format consumer reading the bytes, more than one broker, TLS or
// SASL, throughput.
package eventbus_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
)

func seqs(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// (a) Per-aggregate order holds end to end: four in-flight handlers, events
// published aggregate by aggregate, and every aggregate's effects are applied in
// the order its events were published (the partition key is the aggregate id).
func TestTransport_PerAggregateOrderEndToEnd(t *testing.T) {
	s := newStack(t)
	const aggs, perAgg = 8, 15
	ids := make([]uuid.UUID, aggs)
	for i := range ids {
		ids[i] = uuid.New()
		for n := 0; n < perAgg; n++ {
			s.write(ids[i], n)
		}
	}
	s.startRunner(runnerCfg{MaxInFlight: 4}, effectHandler("order-consumer", nil))

	s.eventually(90*time.Second, "all effects applied", func() bool {
		return s.count(`SELECT count(*) FROM public.test_effects`) == aggs*perAgg
	})
	for _, id := range ids {
		if got := s.effectsFor("order-consumer", id); !equalInts(got, seqs(perAgg)) {
			t.Fatalf("aggregate %s applied out of order or incompletely: %v", id, got)
		}
	}
}

// (b) Duplicate delivery produces one effect: the same event is published three
// times (as happens when a workflow's publish step is retried after a lost
// acknowledgement), and the handler's effect and processed_events each exist once.
func TestTransport_DuplicateDeliveryProducesOneEffect(t *testing.T) {
	s := newStack(t)
	agg := uuid.New()
	s.startRunner(runnerCfg{}, effectHandler("dup-consumer", nil))
	pub := s.defaultPublisher()
	first := s.event(agg, effectType, map[string]any{"user_id": agg, "full_name": "0"})
	for i := 0; i < 3; i++ {
		if err := pub.Publish(context.Background(), first); err != nil {
			t.Fatal(err)
		}
	}

	// A marker event behind the duplicates (same key, so the same partition):
	// once it is applied, the duplicates ahead of it have been handled.
	s.write(agg, 1)
	s.eventually(60*time.Second, "marker applied after the duplicates", func() bool {
		return s.count(`SELECT count(*) FROM public.test_effects`) == 2
	})
	if got := s.effectsFor("dup-consumer", agg); !equalInts(got, []int{0, 1}) {
		t.Fatalf("effects = %v, want one each of 0 and 1", got)
	}
	if n := s.count(`SELECT count(*) FROM processed_events WHERE consumer_name = 'dup-consumer'`); n != 2 {
		t.Fatalf("processed_events rows = %d, want 2", n)
	}
}

// (c) A consumer cancelled in the middle of a handler loses nothing: the
// handler had written its effect but not committed, the shutdown deadline
// cancels it, the transaction rolls back, the offset stays uncommitted, and the
// next consumer of the group handles that record and everything after it, once.
func TestTransport_ConsumerKilledMidHandleResumesWithoutLoss(t *testing.T) {
	s := newStack(t)
	agg := uuid.New()
	const total = 12
	for n := 0; n < total; n++ {
		s.write(agg, n)
	}
	inHandler := make(chan struct{})
	var once sync.Once
	blocking := effectHandler("kill-consumer", func(ctx context.Context, evt eventing.DecodedEvent) error {
		if strings.Contains(string(evt.Payload), `"full_name":"5"`) || strings.Contains(string(evt.Payload), `"full_name": "5"`) {
			once.Do(func() { close(inHandler) })
			<-ctx.Done() // stuck mid-handle, after the effect insert, until the runner gives up on it
			return ctx.Err()
		}
		return nil
	})
	_, stop1 := s.startRunner(runnerCfg{ShutdownTimeout: time.Second}, blocking)
	select {
	case <-inHandler:
	case <-time.After(90 * time.Second):
		t.Fatal("the handler never reached event 5")
	}
	if n := s.count(`SELECT count(*) FROM public.test_effects`); n != 5 {
		t.Fatalf("before the kill %d effects are committed, want 5 (0..4)", n)
	}
	stop1() // cancels the stuck handler at the shutdown deadline

	if n := s.count(`SELECT count(*) FROM public.test_effects WHERE seq = 5`); n != 0 {
		t.Fatal("the killed handler's effect was committed")
	}
	s.startRunner(runnerCfg{}, effectHandler("kill-consumer", nil))
	s.eventually(90*time.Second, "the second consumer finishes the stream", func() bool {
		return s.count(`SELECT count(*) FROM public.test_effects`) == total
	})
	if got := s.effectsFor("kill-consumer", agg); !equalInts(got, seqs(total)) {
		t.Fatalf("effects = %v, want 0..%d once each and in order", got, total-1)
	}
}

// (d) The broker is stopped while events keep being published (each with the
// unlimited retry the workflow's publish step has), then started again. The
// backlog drains: no event is dropped or parked, no effect is lost, and every
// effect exists once (a duplicate would be a primary-key violation, which the
// handler's idempotency absorbs).
func TestTransport_BrokerStoppedThenStarted_BacklogDrains(t *testing.T) {
	s := newStack(t)
	const aggs, perAgg = 4, 20
	ids := make([]uuid.UUID, aggs)
	for i := range ids {
		ids[i] = uuid.New()
	}
	parked := &sink{}
	s.startRunner(runnerCfg{Sink: parked}, effectHandler("outage-consumer", nil))
	for _, id := range ids {
		for n := 0; n < 8; n++ {
			s.write(id, n)
		}
	}
	s.eventually(90*time.Second, "some events delivered before the outage", func() bool {
		return s.count(`SELECT count(*) FROM public.test_effects`) >= 8
	})

	s.kafka.Stop(t)
	pub := s.publisher(3 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, aggs)
	for _, id := range ids {
		wg.Add(1)
		go func() { // one flow per aggregate, publishing its events in order
			defer wg.Done()
			for n := 8; n < perAgg; n++ {
				ev := s.event(id, effectType, map[string]any{"user_id": id, "full_name": fmt.Sprint(n)})
				if err := publishUntilSent(ctx, pub, ev); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	time.Sleep(8 * time.Second) // the publishes keep failing and retrying against the dead broker
	s.kafka.Start(t)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("publish never succeeded: %v", err)
	}

	s.eventually(180*time.Second, "the backlog to drain", func() bool {
		return s.count(`SELECT count(*) FROM public.test_effects`) == aggs*perAgg
	})
	for _, id := range ids {
		got := s.effectsFor("outage-consumer", id)
		sort.Ints(got)
		if !equalInts(got, seqs(perAgg)) {
			t.Fatalf("aggregate %s: effects %v, want 0..%d once each", id, got, perAgg-1)
		}
	}
	if len(parked.parked()) != 0 {
		t.Fatalf("the outage dead-lettered %d events", len(parked.parked()))
	}
}

// (e) A poison message does not stall a healthy one behind it, and reaches the
// sink. Three shapes: a record that cannot be decoded, a record whose handler
// always fails, and (publisher side) an event that cannot be encoded.
func TestTransport_PoisonMessagesDoNotStallThePartition(t *testing.T) {
	t.Run("undecodable and failing records on the consumer side", func(t *testing.T) {
		s := newStack(t)
		agg := uuid.New()
		parked := &sink{}
		p, err := kafka.NewProducer(kafka.ProducerConfig{Brokers: s.kafka.Brokers})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()

		// Same key => same partition, in this order: garbage, healthy 1, failing 2, healthy 3.
		if _, err := p.Produce(context.Background(), kafka.Message{Topic: topics.Identity, Key: []byte(agg.String()), Value: []byte("not an envelope")}); err != nil {
			t.Fatal(err)
		}
		s.write(agg, 1)
		s.write(agg, 2)
		s.write(agg, 3)

		h := effectHandler("poison-consumer", func(_ context.Context, evt eventing.DecodedEvent) error {
			if strings.Contains(string(evt.Payload), `"2"`) {
				return errors.New("handler always fails on 2")
			}
			return nil
		})
		runner, _ := s.startRunner(runnerCfg{Sink: parked}, h)

		s.eventually(90*time.Second, "the healthy records behind the poison ones", func() bool {
			got := s.effectsFor("poison-consumer", agg)
			return equalInts(got, []int{1, 3})
		})
		s.eventually(30*time.Second, "both poison records parked", func() bool { return len(parked.parked()) == 2 })

		var sawGarbage, sawFailing bool
		for _, d := range parked.parked() {
			if d.Consumer != "poison-consumer" || d.Attempts != 3 || d.Err == nil {
				t.Fatalf("dead letter = %+v", d)
			}
			switch {
			case strings.Contains(string(d.Event.Payload), "undecodable_record"):
				sawGarbage = true
				if d.Event.EventID == uuid.Nil {
					t.Error("the undecodable record was parked without a stable id")
				}
			case d.Event.EventType == effectType && strings.Contains(d.Err.Error(), "always fails"):
				sawFailing = true
			}
		}
		if !sawGarbage || !sawFailing {
			t.Fatalf("parked = %+v; want the undecodable and the failing record", parked.parked())
		}
		if runner.ParkFailures() != 0 {
			t.Fatalf("ParkFailures = %d", runner.ParkFailures())
		}
		// The failing record was not committed as processed: no effect, no marker.
		if n := s.count(`SELECT count(*) FROM public.test_effects WHERE seq = 2`); n != 0 {
			t.Fatal("the failing handler's effect was committed")
		}
	})

	t.Run("a sink that refuses holds the record: nothing is dropped, nothing behind it moves, and it is parked when the sink is back (B-06, B-07)", func(t *testing.T) {
		s := newStack(t)
		agg := uuid.New()
		parked := &sink{refuse: true}
		s.write(agg, 1)
		s.write(agg, 2)
		h := effectHandler("refused-consumer", func(_ context.Context, evt eventing.DecodedEvent) error {
			if strings.Contains(string(evt.Payload), `"1"`) {
				return errors.New("poison")
			}
			return nil
		})
		runner, _ := s.startRunner(runnerCfg{Sink: parked}, h)
		s.eventually(60*time.Second, "the record to be held (sink refused it at least 3 times)", func() bool {
			return runner.HeldRecords() == 1 && parked.attempts() >= 3
		})
		if got := s.effectsFor("refused-consumer", agg); len(got) != 0 {
			t.Fatalf("effects %v while the poison record was unparkable: the offset advanced past it", got)
		}
		if len(parked.parked()) != 0 {
			t.Fatal("the sink recorded a park while it was refusing")
		}
		parked.setRefuse(false) // the sink is back
		s.eventually(60*time.Second, "the held record parked and the record behind it handled", func() bool {
			return len(parked.parked()) == 1 && equalInts(s.effectsFor("refused-consumer", agg), []int{2})
		})
		if runner.HeldRecords() != 0 {
			t.Fatalf("HeldRecords = %d after the sink recovered", runner.HeldRecords())
		}
		if runner.ParkFailures() < 3 {
			t.Fatalf("ParkFailures = %d, want every refused try counted", runner.ParkFailures())
		}
	})

	t.Run("an unencodable event is refused by the publisher as permanent, not transient", func(t *testing.T) {
		s := newStack(t)
		agg := uuid.New()
		ev := s.event(agg, "course.course_created", map[string]any{"course_id": agg}) // no schema for this type
		err := s.defaultPublisher().Publish(context.Background(), ev)
		if !errors.Is(err, eventbus.ErrUnencodable) {
			t.Fatalf("Publish error = %v, want ErrUnencodable", err)
		}
		if eventing.IsTransient(err) {
			t.Fatal("an unencodable event was classified as transient: it would be retried for ever")
		}
		// Nothing was produced: a healthy event of the same aggregate still goes through.
		s.write(agg, 1)
	})
}

// With the broker unreachable a publish fails as transient (so a workflow retries
// it without limit) and never reports success for a record the broker did not accept.
func TestTransport_PublishIsTransientWhileTheBrokerIsUnreachable(t *testing.T) {
	s := newStack(t)
	s.kafka.Stop(t)
	agg := uuid.New()
	err := s.publisher(2*time.Second).Publish(context.Background(), s.event(agg, effectType, map[string]any{"user_id": agg, "full_name": "0"}))
	if err == nil {
		t.Fatal("a publish succeeded with no broker")
	}
	if !eventing.IsTransient(err) {
		t.Fatalf("publish error %v is not transient", err)
	}
}
