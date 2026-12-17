//go:build integration

// What this file checks, against real Postgres (as svc_course), Redis, Kafka and
// MongoDB: course-worker boots through libs/runtime with every component and the
// readiness checks it should have; a course.course_archived event published to
// Kafka comes back into its OWN consumer (enrollment archival) with the marker in
// course.processed_events; the dead-letter connection parks into MongoDB.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/transporttest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func get(url string) (int, string) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// seedArchivedCourse inserts a course with one active enrollment, the state
// ArchiveCourse leaves behind. It returns the ids.
func seedArchivedCourse(t *testing.T, db *gorm.DB) (courseID, enrollmentID uuid.UUID) {
	t.Helper()
	courseID, enrollmentID = uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO courses (id, instructor_id, slug, enrollment_count) VALUES (?, ?, ?, 1)`, courseID, uuid.New(), courseID.String()).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO enrollments (id, student_id, course_id, status) VALUES (?, ?, ?, 'active')`, enrollmentID, uuid.New(), courseID).Error
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	return courseID, enrollmentID
}

// publishArchived produces course.course_archived for courseID to Kafka the way
// the publish step of a workflow does (libs/eventbus's publisher).
func publishArchived(t *testing.T, brokers []string, registryURL string, courseID uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	schemas, err := eventbus.Prepare(ctx, brokers, registryURL)
	if err != nil {
		t.Fatalf("prepare topics and schemas: %v", err)
	}
	pub, err := eventbus.NewPublisherFor(config.KafkaConfig{Brokers: brokers, ProduceTimeout: 10 * time.Second}, schemas, false)
	if err != nil {
		t.Fatalf("publisher: %v", err)
	}
	defer pub.Close()
	payload, _ := json.Marshal(map[string]any{"course_id": courseID})
	err = pub.Publish(ctx, eventing.DecodedEvent{
		Seq: 1, EventID: uuid.New(), AggregateType: "course", AggregateID: courseID, EventType: "course.course_archived",
		SchemaVersion: 1, Payload: payload, OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
}

func workerConfig(t *testing.T, env *testenv.Env, brokers []string, registryURL, internal, mongoURI string) *config.Config {
	t.Helper()
	cfg := &config.Config{
		Env:      "test",
		Postgres: config.PostgresConfig{DSN: env.ServiceDSN(t, "course"), MaxOpenConns: 12, MaxIdleConns: 4, SearchPath: "course,public"},
		Redis:    config.RedisConfig{Auth: config.RedisEndpoint{Addr: env.RDB.Options().Addr}, Queues: config.RedisEndpoint{Addr: env.RDB.Options().Addr}, Cache: config.RedisEndpoint{Addr: env.RDB.Options().Addr}},
		Kafka: config.KafkaConfig{
			Brokers: brokers, SchemaRegistryURL: registryURL, ProduceTimeout: 10 * time.Second,
			ConsumerMaxAttempts: 3, ConsumerBackoffBase: 100 * time.Millisecond, ConsumerBackoffMax: time.Second,
			ConsumerShutdownTimeout: 5 * time.Second,
		},
		Jobs: config.JobsConfig{
			ReconcilePublishesInterval: time.Minute, EnrollmentCountInterval: time.Hour, RepairDerivedInterval: 15 * time.Minute,
			IdempotencyPruneInterval: time.Hour, PruneInterval: time.Hour, ProcessedEventsRetention: 336 * time.Hour, FlowResultsRetention: 24 * time.Hour,
		},
		Asynq: config.AsynqConfig{
			LowConcurrency: 2, MaxRetry: 3, BackoffBase: time.Second, BackoffMax: 5 * time.Second, ShutdownTimeout: 2 * time.Second,
		},
		// An unreachable Temporal: the client is dialled lazily, so only a handler or a tick that starts a workflow fails; the rest runs.
		Temporal:  config.TemporalConfig{HostPort: "127.0.0.1:1", Namespace: "default", CourseTaskQueue: "course-flows"},
		Telemetry: config.TelemetryConfig{MetricsAddr: internal, MetricsEnabled: true, SampleRatio: 1},
	}
	if mongoURI != "" {
		cfg.Mongo = config.MongoConfig{URI: mongoURI, Database: "course_worker_test", ConnectTimeout: time.Second, ServerSelectionTimeout: 500 * time.Millisecond, OpTimeout: time.Second}
	}
	return cfg
}

// The whole worker through libs/runtime: ready with Kafka reported, and a
// course.course_archived event on Kafka is applied by the worker's own consumer,
// whose marker lands in course.processed_events.
func TestBoot_TheWorkersOwnConsumerAppliesAnEventFromKafka(t *testing.T) {
	env := testenv.Setup(t)
	kb := testenv.SetupKafka(t)
	reg := transporttest.NewRegistry(t)
	internal := freeAddr(t)
	cfg := workerConfig(t, env, kb.Brokers, reg.URL, internal, "")
	db := env.ServiceDB(t, "course")
	courseID, enrollmentID := seedArchivedCourse(t, db)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, "course-worker", wire,
			runtime.WithConfig(func() (*config.Config, error) { return cfg, nil }), runtime.WithDependencies(infra.Connect),
			runtime.WithLogger(quiet()))
	}()
	t.Cleanup(cancel)

	eventually(t, "readiness with postgres, redis and kafka", func() bool {
		code, body := get("http://" + internal + "/health/ready")
		return code == 200 && strings.Contains(body, `"postgres":"ok"`) && strings.Contains(body, `"redis-auth":"ok"`) && strings.Contains(body, `"kafka":"ok"`)
	})
	publishArchived(t, kb.Brokers, reg.URL, courseID)
	eventually(t, "the enrollment to be withdrawn by the worker's own consumer", func() bool {
		var status string
		db.Raw(`SELECT status::text FROM enrollments WHERE id = ?`, enrollmentID).Scan(&status)
		return status == "withdrawn"
	})
	var markers int64
	db.Raw(`SELECT count(*) FROM processed_events WHERE consumer_name = 'enrollment-course-archival'`).Scan(&markers)
	if markers != 1 {
		t.Errorf("course.processed_events markers = %d, want 1", markers)
	}
	code, body := get("http://" + internal + "/metrics")
	if code != 200 {
		t.Errorf("internal /metrics = %d, want 200", code)
	}
	if strings.Contains(body, "workflow_started_total") {
		t.Error("internal /metrics exports the workflow counters: course-worker runs no workflow worker any more (the orchestrator does, ADR-0039)")
	}
	if strings.Contains(body, "outbox_backlog") {
		t.Error("internal /metrics still exports the outbox gauges")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(40 * time.Second):
		t.Fatal("course-worker did not shut down")
	}
}

// With a Kafka broker that is not there the worker still starts: its producer is
// built on the first publish and its consumers retry, so a restart during a Kafka
// outage does not stop the workflows (ADR-0037). Kafka shows as not ready, the
// rest of the worker runs, and it shuts down cleanly.
func TestBoot_UnreachableKafkaStillStarts(t *testing.T) {
	env := testenv.Setup(t)
	internal := freeAddr(t)
	cfg := workerConfig(t, env, []string{freeAddr(t)}, "http://"+freeAddr(t), internal, "")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, "course-worker", wire,
			runtime.WithConfig(func() (*config.Config, error) { return cfg, nil }), runtime.WithDependencies(infra.Connect),
			runtime.WithLogger(quiet()))
	}()
	t.Cleanup(cancel)

	eventually(t, "readiness to answer with postgres up and kafka not", func() bool {
		select {
		case err := <-done:
			t.Fatalf("course-worker exited with Kafka unreachable: %v", err)
		default:
		}
		_, body := get("http://" + internal + "/health/ready")
		return strings.Contains(body, `"postgres":"ok"`) && !strings.Contains(body, `"kafka":"ok"`)
	})
	select {
	case err := <-done:
		t.Fatalf("course-worker exited with Kafka unreachable: %v", err)
	case <-time.After(25 * time.Second): // longer than the topic wait at start-up
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(40 * time.Second):
		t.Fatal("course-worker did not shut down")
	}
}

func mongoCfg(uri string) config.MongoConfig {
	return config.MongoConfig{URI: uri, Database: "wire_test", ConnectTimeout: time.Second, ServerSelectionTimeout: 500 * time.Millisecond, OpTimeout: time.Second}
}

// MongoDB configured but unreachable: the connection keeps retrying without
// blocking anything, reports "not parked", and stops promptly when told to.
func TestMongoConn_Unreachable_RetriesAndStopsOnCancel(t *testing.T) {
	mc := &mongoConn{cfg: mongoCfg("mongodb://" + freeAddr(t))}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = mc.run(ctx, quiet()); close(done) }()
	time.Sleep(1500 * time.Millisecond)
	if _, err := mc.get(); !errors.Is(err, errMongoNotReady) {
		t.Errorf("get with MongoDB unreachable: %v, want errMongoNotReady", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop after cancel")
	}
}

// MongoDB reachable: the sink parks the event, idempotently per (event, consumer).
func TestParkSink_ParksIntoMongoDB(t *testing.T) {
	mongoEnv := testenv.SetupMongo(t)
	mc := &mongoConn{cfg: mongoCfg(mongoEnv.URI)}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = mc.run(ctx, quiet()) }()
	defer func() { cancel(); wg.Wait() }()
	eventually(t, "the MongoDB connection", func() bool { return mc.Ping(context.Background()) == nil })

	evt := sampleEvent()
	sink := newParkSink(mc, nil)
	for range 2 {
		if err := sink.Park(ctx, eventing.DeadLetter{Event: evt, Consumer: "certificate-issuer", Err: errors.New("x"), Attempts: 5}); err != nil {
			t.Fatalf("park: %v", err)
		}
	}
	s, _ := mc.get()
	fe, err := s.GetFailedEvent(ctx, evt.EventID.String(), "certificate-issuer")
	if err != nil {
		t.Fatalf("parked event not readable: %v", err)
	}
	if fe.Consumer != "certificate-issuer" {
		t.Errorf("parked %+v", fe)
	}
}

// An Asynq job that fails every attempt is parked in failed_events (RFC §6.9):
// real Redis, real Asynq server built by buildAsynq, real MongoDB.
func TestAsynqJobThatExhaustsItsRetriesIsParkedInFailedEvents(t *testing.T) {
	env := testenv.Setup(t)
	mongoEnv := testenv.SetupMongo(t)
	mc := &mongoConn{cfg: mongoCfg(mongoEnv.URI)}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = mc.run(ctx, quiet()) }()
	defer func() { cancel(); wg.Wait() }()
	eventually(t, "the MongoDB connection", func() bool { return mc.Ping(context.Background()) == nil })

	cfg := jobsConfig()
	cfg.Redis.Queues.Addr = env.RDB.Options().Addr
	cfg.Asynq.BackoffBase, cfg.Asynq.BackoffMax = 50*time.Millisecond, 100*time.Millisecond
	servers, scheduler, err := buildAsynq(cfg, quiet(), nil, newParkSink(mc, nil).ParkJob)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.Shutdown()
	const taskType = "test:always-fails"
	if err := servers.Register(taskType, asynqx.QueueLow, func(context.Context, []byte) error { return errors.New("the job always fails") }); err != nil {
		t.Fatal(err)
	}
	if err := servers.Start(); err != nil {
		t.Fatal(err)
	}
	defer servers.Shutdown()

	client := asynqx.NewClient(asynqx.RedisClient(cfg.Redis.Queues.Addr, "", 0), asynqx.WithNamespace(asynqNamespace))
	defer func() { _ = client.Close() }()
	if _, err := client.Enqueue(ctx, asynqx.Job{Type: taskType, ID: "job-1", Queue: asynqx.QueueLow, MaxRetry: 1, Payload: []byte(`{"k":"v"}`)}); err != nil {
		t.Fatal(err)
	}

	store, _ := mc.get()
	eventID, consumer := mongostore.JobEventID("course:low", "job-1"), mongostore.JobConsumerPrefix+taskType
	var fe *mongostore.FailedEvent
	eventually(t, "the exhausted job to be parked", func() bool {
		fe, err = store.GetFailedEvent(ctx, eventID, consumer)
		return err == nil
	})
	if fe.Status != mongostore.StatusParked || fe.Attempts != 2 || fe.EventType != mongostore.JobEventType || fe.AggregateID != "job-1" || string(fe.Payload) != `{"k":"v"}` {
		t.Errorf("parked job record = %+v", fe)
	}
	if len(fe.Errors) == 0 || !strings.Contains(fe.Errors[0].Message, "the job always fails") {
		t.Errorf("error history = %+v", fe.Errors)
	}
}
