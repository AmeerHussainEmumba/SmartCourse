package main

import (
	"context"
	"errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	analyticsjobs "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/jobs"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

func kafkaCfg() config.KafkaConfig {
	return config.KafkaConfig{
		Brokers: []string{"127.0.0.1:1"}, ConsumerMaxInFlight: 2, ConsumerMaxAttempts: 3,
		ConsumerBackoffBase: time.Millisecond, ConsumerBackoffMax: time.Millisecond, ConsumerShutdownTimeout: time.Second,
	}
}

// The consumers are one group named by the handlers' consumer name, subscribed
// to every source topic the analytics handlers need and to the group's retry
// topic (replay by republish lands there).
func TestBuildConsumers_OneGroupOnSourceTopicsAndRetryTopic(t *testing.T) {
	c, err := buildConsumers(kafkaCfg(), &gorm.DB{}, nil, slog.Default(), &infra.Observability{})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Groups(); !slices.Equal(got, []string{"analytics-aggregator"}) {
		t.Fatalf("groups = %v, want [analytics-aggregator]", got)
	}
	got := c.Topics("analytics-aggregator")
	for _, want := range []string{
		topics.Retry("analytics-aggregator"),
		"identity.user_activated", "identity.user_role_changed", "course.course_published",
		"enrollment.student_enrolled", "enrollment.student_withdrawn", "progress.course_completed", "course.publish_failed",
	} {
		if !slices.Contains(got, want) && !slices.ContainsFunc(got, func(topic string) bool { return topicCarries(topic, want) }) {
			t.Errorf("group is not subscribed to a topic carrying %q (subscribed: %v)", want, got)
		}
	}
	retry := 0
	for _, tp := range got {
		if topics.IsRetry(tp) {
			retry++
		}
	}
	if retry != 1 {
		t.Errorf("want exactly one retry topic, subscribed: %v", got)
	}
}

// topicCarries: the topic comes from libs/eventbus routing (progress.* events
// travel on the enrollment topic).
func topicCarries(topic, eventType string) bool {
	want, err := eventbus.TopicFor(eventType)
	return err == nil && topic == want
}

func TestBuildConsumers_NeedsBrokers(t *testing.T) {
	k := kafkaCfg()
	k.Brokers = nil
	if _, err := buildConsumers(k, &gorm.DB{}, nil, slog.Default(), &infra.Observability{}); err == nil {
		t.Fatal("consumers without brokers must not build")
	}
}

func jobsCfg() *config.Config {
	return &config.Config{Jobs: config.JobsConfig{PruneInterval: time.Hour}}
}

// The worker schedules the course tombstone prune and nothing else.
func TestBuildJobs_TheTombstonePrune(t *testing.T) {
	js, err := buildJobs(&gorm.DB{}, nil, jobsCfg())
	if err != nil {
		t.Fatal(err)
	}
	if len(js) != 1 || js[0].Name != analyticsjobs.TypePruneTombstones || js[0].Run == nil {
		t.Fatalf("jobs = %+v, want the tombstone prune only", js)
	}
	bad := jobsCfg()
	bad.Jobs.PruneInterval = 7 * time.Minute
	if _, err := buildJobs(&gorm.DB{}, nil, bad); err == nil {
		t.Error("an interval with no cron tick was accepted")
	}
}

// Analytics produces no events: this binary must have no outbox and no eventing.
// A source scan, so a later edit that adds either fails loudly.
func TestWorkerHasNoOutboxOrRelay(t *testing.T) {
	var offenders []string
	for _, dir := range []string{".", "../../analytics", "../../failedevents"} {
		files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for _, bad := range []string{"eventing.New(", "outbox.Write", "libs/outbox\"", "NewPublisher", "WithOutbox"} {
				if strings.Contains(string(b), bad) {
					offenders = append(offenders, f+": "+bad)
				}
			}
		}
	}
	if len(offenders) > 0 {
		t.Fatalf("analytics must not publish events: %v", offenders)
	}
}

type fakeStore struct {
	got []mongostore.ParkInput
	err error
}

func (f *fakeStore) ParkFailedEvent(_ context.Context, in mongostore.ParkInput) (*mongostore.FailedEvent, error) {
	if f.err != nil {
		return nil, f.err
	}
	f.got = append(f.got, in)
	return &mongostore.FailedEvent{}, nil
}

func deadLetter() eventing.DeadLetter {
	actor := uuid.New()
	return eventing.DeadLetter{
		Event: eventing.DecodedEvent{
			Seq: 7, EventID: uuid.New(), AggregateType: "course", AggregateID: uuid.New(),
			EventType: "course.course_published", SchemaVersion: 1, Payload: []byte(`{"a":1}`),
			OccurredAt: time.Now(), ActorID: &actor,
		},
		Consumer: "analytics-aggregator", Err: errors.New("boom"), History: []error{errors.New("e1"), errors.New("e2")}, Attempts: 2,
	}
}

func TestDeadLetters_ParkMapsTheEventAndCountsOnlyWhatWasParked(t *testing.T) {
	reg := telemetry.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	deadLettered := func() float64 {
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
	dl := deadLetter()
	if err := d.Park(context.Background(), dl); err != nil {
		t.Fatal(err)
	}
	if len(st.got) != 1 {
		t.Fatalf("parked %d, want 1", len(st.got))
	}
	if n := deadLettered(); n != 1 {
		t.Errorf("dead_letter_total = %v after one park, want 1", n)
	}
	in := st.got[0]
	if in.EventID != dl.Event.EventID.String() || in.Consumer != "analytics-aggregator" || in.EventType != "course.course_published" ||
		in.Attempts != 2 || len(in.History) != 2 || in.History[1] != "e2" || in.Err != "boom" || in.ActorID == "" || string(in.Payload) != `{"a":1}` {
		t.Errorf("park input = %+v", in)
	}
	st.err = errors.New("mongo down")
	if err := d.Park(context.Background(), dl); err == nil {
		t.Error("a failed park must return an error (not parked)")
	}
	if n := deadLettered(); n != 1 {
		t.Errorf("dead_letter_total = %v: a failed park must not count", n)
	}
	if err := d.Park(context.Background(), eventing.DeadLetter{Event: dl.Event}); err == nil {
		t.Error("a park without a consumer must be rejected")
	}
}

// Before MongoDB has connected, Park reports "not parked" so the consumers keep
// the event loud instead of treating it as parked.
func TestDeadLetters_NotConnectedIsNotParked(t *testing.T) {
	d := newDeadLetters(config.MongoConfig{URI: "mongodb://127.0.0.1:1"}, nil)
	if err := d.Park(context.Background(), deadLetter()); !errors.Is(err, errMongoNotReady) {
		t.Fatalf("Park before connect = %v, want errMongoNotReady", err)
	}
	if err := d.Ping(context.Background()); err == nil {
		t.Fatal("Ping before connect must fail")
	}
}

// Every queue the worker serves, and its scheduler, carry the analytics
// namespace: another service's worker on the same Redis never sees these tasks.
func TestBuildAsynq_QueuesAreTheAnalyticsNamespace(t *testing.T) {
	cfg := &config.Config{Asynq: config.AsynqConfig{
		CriticalConcurrency: 2, DefaultConcurrency: 1, LowConcurrency: 1,
		BackoffBase: time.Second, BackoffMax: time.Second, ShutdownTimeout: time.Second,
	}}
	js, err := buildJobs(&gorm.DB{}, nil, jobsCfg())
	if err != nil {
		t.Fatal(err)
	}
	servers, scheduler, err := buildAsynq(cfg, slog.Default(), js, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.Shutdown()
	if got, want := servers.Queues(), []string{"analytics:critical", "analytics:default", "analytics:low"}; !slices.Equal(got, want) {
		t.Fatalf("queues = %v, want %v", got, want)
	}
	if servers.Namespace() != "analytics" || scheduler.Namespace() != "analytics" {
		t.Errorf("namespaces: servers %q, scheduler %q, want analytics", servers.Namespace(), scheduler.Namespace())
	}
}
