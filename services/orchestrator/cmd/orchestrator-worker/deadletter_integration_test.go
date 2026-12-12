//go:build integration

package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// recordingPublisher stands in for the Kafka producer: it records what the
// publish step sends and acks it.
type recordingPublisher struct {
	mu   sync.Mutex
	evts []eventing.DecodedEvent
}

func (p *recordingPublisher) Publish(_ context.Context, e eventing.DecodedEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.evts = append(p.evts, e)
	return nil
}

func (p *recordingPublisher) types() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, e := range p.evts {
		out = append(out, e.EventType)
	}
	return out
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// poisonPublisher refuses one event type the way the Kafka codec refuses an
// unencodable row (eventbus.ErrUnencodable, not transient) and acks the rest.
type poisonPublisher struct {
	recordingPublisher
	poison string
}

func (p *poisonPublisher) Publish(ctx context.Context, e eventing.DecodedEvent) error {
	if e.EventType == p.poison {
		return fmt.Errorf("%w: unknown event type %q", eventbus.ErrUnencodable, e.EventType)
	}
	return p.recordingPublisher.Publish(ctx, e)
}

// ADR-0031, now for the workflow publish step: with MONGO_URI set, a poison
// event (unencodable) is parked in MongoDB failed_events by the orchestrator's
// real park sink, where audit-api lists and replays it, and the activity then
// succeeds so the workflow does not loop. A healthy event beside it is published
// normally.
func TestIdentityWorker_PoisonEventIsParkedInFailedEvents(t *testing.T) {
	mongoEnv := testenv.SetupMongo(t)
	ctx := context.Background()

	mc := &mongoConn{cfg: config.MongoConfig{URI: mongoEnv.URI, Database: "orchestrator_test",
		ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second}}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = mc.run(runCtx, slog.Default()) }()
	eventually(t, "the mongo connection", func() bool { return mc.Ping(ctx) == nil })

	pub := &poisonPublisher{poison: "course.poison_event"}
	acts := &eventflow.Activities{Pub: pub, Sink: newParkSink(mc, nil)}
	var suite testsuite.WorkflowTestSuite
	aenv := suite.NewTestActivityEnvironment()
	aenv.RegisterActivity(acts.PublishEvent)

	poison := eventflow.EventInput{
		EventID: uuid.New(), EventType: "course.poison_event", AggregateType: "course", AggregateID: uuid.New(),
		SchemaVersion: 1, Payload: []byte(`{"title":"W"}`), OccurredAt: time.Now().UTC(), Seq: 41,
	}
	good := poison
	good.EventID, good.EventType, good.Seq = uuid.New(), "course.course_published", 42

	if _, err := aenv.ExecuteActivity(acts.PublishEvent, poison); err != nil {
		t.Fatalf("the poison event must be parked and the activity succeed: %v", err)
	}
	if _, err := aenv.ExecuteActivity(acts.PublishEvent, good); err != nil {
		t.Fatal(err)
	}
	if got := pub.types(); len(got) != 1 || got[0] != "course.course_published" {
		t.Errorf("published types = %v, want only the healthy event", got)
	}

	store, err := mongostore.Open(ctx, mongostore.Config{URI: mongoEnv.URI, Database: "orchestrator_test",
		ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(ctx)
	fe, err := store.GetFailedEvent(ctx, poison.EventID.String(), eventing.PublishConsumer)
	if err != nil {
		t.Fatalf("the poison event was not parked in failed_events: %v", err)
	}
	if fe.Consumer != eventing.PublishConsumer || fe.EventType != "course.poison_event" || fe.Seq != 41 ||
		fe.Status != mongostore.StatusParked || !strings.Contains(fe.Errors[len(fe.Errors)-1].Message, "cannot be encoded") ||
		!strings.Contains(string(fe.Payload), "title") {
		t.Errorf("parked record = %+v (payload %s)", fe, fe.Payload)
	}
	// The healthy event was not parked.
	if _, err := store.GetFailedEvent(ctx, good.EventID.String(), eventing.PublishConsumer); err == nil {
		t.Error("a published event was parked")
	}
}
