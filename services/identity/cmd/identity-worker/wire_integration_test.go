//go:build integration

package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/mongostore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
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

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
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

// startWorker runs the worker's real wiring (runtime.Run + wireWith) against real
// Postgres (as svc_identity) and Redis; only the Kafka producer is replaced.
// Kafka and Temporal are unreachable (127.0.0.1:1), which must degrade readiness
// and nothing else. It returns the internal listener's base URL.
func startWorker(t *testing.T, env *testenv.Env, newPublisher publisherFactory) string {
	t.Helper()
	intAddr := freeAddr(t)
	t.Setenv("POSTGRES_DSN", env.ServiceDSN(t, "identity"))
	t.Setenv("POSTGRES_SEARCH_PATH", "identity,public")
	t.Setenv("REDIS_ADDR", env.RDB.Options().Addr)
	t.Setenv("MINIO_ENDPOINT", "unused:9000")
	t.Setenv("MINIO_ACCESS_KEY_ID", "unused")
	t.Setenv("MINIO_SECRET_ACCESS_KEY", "unused")
	t.Setenv("JWT_SIGNING_KEY", "integration-test-signing-key-32-bytes!!")
	t.Setenv("ARGON2_MEMORY_KIB", "8192")
	t.Setenv("ARGON2_ITERATIONS", "1")
	t.Setenv("ARGON2_PARALLELISM", "1")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
	t.Setenv("SCHEMA_REGISTRY_URL", "http://127.0.0.1:1")
	t.Setenv("TEMPORAL_HOST_PORT", "127.0.0.1:1")                                    // unreachable: must degrade readiness and nothing else
	t.Setenv("TEMPORAL_PAYLOAD_KEY", "bW90LWEtcmVhbC1rZXktanVzdC0zMi1ieXRlcy0hISE=") // the payload codec key (ADR-0038)
	t.Setenv("METRICS_HTTP_ADDR", intAddr)
	t.Setenv("OTEL_SDK_DISABLED", "true")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, "identity-worker", func(p *runtime.Process) error { return wireWith(p, newPublisher) }, options()...)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(40 * time.Second):
			t.Error("identity-worker did not stop")
		}
	})
	base := "http://" + intAddr
	eventually(t, "readiness to answer", func() bool { code, _ := get(base + "/health/ready"); return code == 200 })
	return base
}

// The worker's components run in one process: the re-seeder repairs a flushed
// Redis key and an enqueued flow_results prune deletes an old row and keeps a
// recent one, while Kafka and Temporal being unreachable show up as degraded,
// never unready.
func TestIdentityWorker_RunsReseederJobsAndAnUnreachableTemporalDoesNotStopThem(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	pub := &recordingPublisher{}

	// Fixtures: a user whose token version Redis does not have, and an old and a
	// recent flow_results row.
	uid := uuid.New()
	if err := db.Exec(`INSERT INTO users (id, email, password_hash, full_name, role, status, token_version)
		VALUES (?, 'tv@example.com', 'x', 'TV', 'instructor', 'active', 4)`, uid).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO flow_results (key, result, created_at) VALUES ('old', '{}', now() - interval '8 days'), ('recent', '{}', now())`).Error; err != nil {
		t.Fatal(err)
	}

	base := startWorker(t, env, func(context.Context) (eventing.Publisher, func(), error) { return pub, func() {}, nil })

	// Re-seeder.
	key := auth.TokenVersionRedisKey(uid.String())
	eventually(t, "the re-seeder to write the token version", func() bool {
		v, err := env.RDB.Get(context.Background(), key).Int()
		return err == nil && v == 4
	})

	// Jobs: the Asynq servers are up and run the flow_results prune when its task is enqueued.
	c := asynqx.NewClient(asynqx.RedisClient(env.RDB.Options().Addr, "", 0), asynqx.WithNamespace("identity"))
	defer c.Close()
	if _, err := c.Enqueue(context.Background(), asynqx.Job{Type: jobs.TypeFlowResultsPrune, ID: "wiring-prune", Queue: asynqx.QueueLow}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the prune to delete the old flow_results row", func() bool {
		var n int
		env.Owner.Raw(`SELECT count(*) FROM identity.flow_results WHERE key = 'old'`).Row().Scan(&n)
		return n == 0
	})
	var kept int
	env.Owner.Raw(`SELECT count(*) FROM identity.flow_results WHERE key = 'recent'`).Row().Scan(&kept)
	if kept != 1 {
		t.Error("the prune deleted a recent row")
	}

	// Readiness: Postgres and Redis ok (fatal), Kafka and Temporal unreachable but non-fatal.
	code, body := get(base + "/health/ready")
	if code != 200 || !strings.Contains(body, `"degraded"`) || !strings.Contains(body, `"kafka":"failed"`) ||
		!strings.Contains(body, `"temporal":"failed"`) || !strings.Contains(body, `"postgres":"ok"`) || !strings.Contains(body, `"redis":"ok"`) {
		t.Errorf("ready = %d %s", code, body)
	}
	if code, m := get(base + "/metrics"); code != 200 || !strings.Contains(m, "workflow_started_total") {
		t.Errorf("internal /metrics = %d, lacks workflow_started_total", code)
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
// identity event (unencodable) is parked in MongoDB failed_events by the worker's
// real park sink, where audit-api lists and replays it, and the activity then
// succeeds so the workflow does not loop. A healthy event beside it is published
// normally.
func TestIdentityWorker_PoisonEventIsParkedInFailedEvents(t *testing.T) {
	mongoEnv := testenv.SetupMongo(t)
	ctx := context.Background()

	mc := &mongoConn{cfg: config.MongoConfig{URI: mongoEnv.URI, Database: "identity_worker_test",
		ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second}}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = mc.run(runCtx, slog.Default()) }()
	eventually(t, "the mongo connection", func() bool { return mc.Ping(ctx) == nil })

	pub := &poisonPublisher{poison: "identity.poison_event"}
	acts := &eventflow.Activities{Pub: pub, Sink: newParkSink(mc, nil)}
	var suite testsuite.WorkflowTestSuite
	aenv := suite.NewTestActivityEnvironment()
	aenv.RegisterActivity(acts.PublishEvent)

	poison := eventflow.EventInput{
		EventID: uuid.New(), EventType: "identity.poison_event", AggregateType: "user", AggregateID: uuid.New(),
		SchemaVersion: 1, Payload: []byte(`{"full_name":"W"}`), OccurredAt: time.Now().UTC(), Seq: 41,
	}
	good := poison
	good.EventID, good.EventType, good.Seq = uuid.New(), "identity.user_registered", 42

	if _, err := aenv.ExecuteActivity(acts.PublishEvent, poison); err != nil {
		t.Fatalf("the poison event must be parked and the activity succeed: %v", err)
	}
	if _, err := aenv.ExecuteActivity(acts.PublishEvent, good); err != nil {
		t.Fatal(err)
	}
	if got := pub.types(); len(got) != 1 || got[0] != "identity.user_registered" {
		t.Errorf("published types = %v, want only the healthy event", got)
	}

	store, err := mongostore.Open(ctx, mongostore.Config{URI: mongoEnv.URI, Database: "identity_worker_test",
		ConnectTimeout: 5 * time.Second, ServerSelectionTimeout: 5 * time.Second, OpTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(ctx)
	fe, err := store.GetFailedEvent(ctx, poison.EventID.String(), eventing.PublishConsumer)
	if err != nil {
		t.Fatalf("the poison event was not parked in failed_events: %v", err)
	}
	if fe.Consumer != eventing.PublishConsumer || fe.EventType != "identity.poison_event" || fe.Seq != 41 ||
		fe.Status != mongostore.StatusParked || !strings.Contains(fe.Errors[len(fe.Errors)-1].Message, "cannot be encoded") ||
		!strings.Contains(string(fe.Payload), "full_name") {
		t.Errorf("parked record = %+v (payload %s)", fe, fe.Payload)
	}
	// The healthy event was not parked.
	if _, err := store.GetFailedEvent(ctx, good.EventID.String(), eventing.PublishConsumer); err == nil {
		t.Error("a published event was parked")
	}
}
