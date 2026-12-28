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
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"

	identitywf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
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

// A course side that waited an hour for held courses parks itself through the
// worker's real Mongo connection: one audit_log entry per parked run, and a
// "workflow:" failed_events record whose payload is the course side's input.
// A retried park (same run) counts once; a park of the same change by another
// run (a replay that parks again) updates the same record, back to parked.
func TestParkCourseSteps_WritesTheAuditEntryAndTheWorkflowRecord(t *testing.T) {
	mongoEnv := testenv.SetupMongo(t)
	ctx := context.Background()
	cfg := config.MongoConfig{URI: mongoEnv.URI, Database: "orchestrator_park_test",
		ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second}
	mc := &mongoConn{cfg: cfg}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = mc.run(runCtx, slog.Default()) }()
	eventually(t, "the mongo connection", func() bool { return mc.Ping(ctx) == nil })

	parker := &identitywf.Parker{Store: mc}
	var suite testsuite.WorkflowTestSuite
	aenv := suite.NewTestActivityEnvironment()
	aenv.RegisterActivityWithOptions(parker.Park, activity.RegisterOptions{Name: identitywf.ActivityParkCourseSteps})
	user := uuid.New()
	steps := identitywf.CourseStepsInput{UserID: user, Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc-9", Seq: 9}
	in := identitywf.ParkCourseStepsInput{Steps: steps, TaskQueue: "identity-flows", Attempts: 60, Held: 1, Reason: "1 live course(s) still live"}
	for range 2 {
		if _, err := aenv.ExecuteActivity(identitywf.ActivityParkCourseSteps, in); err != nil {
			t.Fatal(err)
		}
	}

	store, err := mongostore.Open(ctx, mongostore.Config{URI: cfg.URI, Database: cfg.Database,
		ConnectTimeout: cfg.ConnectTimeout, ServerSelectionTimeout: cfg.ServerSelectionTimeout, OpTimeout: cfg.OpTimeout})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(ctx)
	id := mongostore.WorkflowEventID(identitywf.CourseStepsWorkflowName, identitywf.ParkKey(steps))
	consumer := mongostore.WorkflowConsumerPrefix + identitywf.CourseStepsWorkflowName
	fe, err := store.GetFailedEvent(ctx, id, consumer)
	if err != nil {
		t.Fatalf("not parked: %v", err)
	}
	if fe.Status != mongostore.StatusParked || fe.Topic != "identity-flows" || fe.AggregateID != user.String() ||
		fe.Attempts != 60 || len(fe.Errors) != 1 || !strings.Contains(string(fe.Payload), "rc-9") {
		t.Errorf("parked record = %+v (payload %s)", fe, fe.Payload)
	}
	if ok, err := store.MarkReplayed(ctx, id, consumer, time.Now()); err != nil || !ok {
		t.Fatalf("mark replayed: %v %v", ok, err)
	}
	// The replay's run: another execution, so another park id.
	wenv := suite.NewTestWorkflowEnvironment()
	wenv.RegisterActivityWithOptions(parker.Park, activity.RegisterOptions{Name: identitywf.ActivityParkCourseSteps})
	wenv.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		return workflow.ExecuteActivity(actx, identitywf.ActivityParkCourseSteps, in).Get(ctx, nil)
	}, workflow.RegisterOptions{Name: "replayed-course-side"})
	wenv.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: "replayed-course-side"})
	wenv.ExecuteWorkflow("replayed-course-side")
	if err := wenv.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if fe, _ = store.GetFailedEvent(ctx, id, consumer); fe.Status != mongostore.StatusParked || fe.Attempts != 120 {
		t.Errorf("a replay that parks again: status %q, attempts %d, want parked, 120", fe.Status, fe.Attempts)
	}
	cl, err := mongo.Connect(options.Client().ApplyURI(cfg.URI))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Disconnect(ctx) }()
	n, err := cl.Database(cfg.Database).Collection(mongostore.CollAuditLog).CountDocuments(ctx, bson.D{
		{Key: "resource_type", Value: "user"}, {Key: "resource_id", Value: user.String()},
		{Key: "action", Value: identitywf.ActionCourseStepsParked}, {Key: "actor_id", Value: "system"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// One audit entry per parked run: the retried park's run and the replay's.
	if n != 2 {
		t.Errorf("course_steps_parked audit entries = %d, want 2", n)
	}
}
