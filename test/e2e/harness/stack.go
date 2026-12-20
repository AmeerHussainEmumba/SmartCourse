package harness

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalclient "go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/events"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// Options tunes a Stack. The zero value is the stack of E01: every binary,
// mail to Mailpit, MongoDB for dead letters and the archive.
type Options struct {
	// WorkerEnv adds to (and overrides) the environment of every *-worker
	// binary, for example {"KAFKA_CONSUMER_MAX_ATTEMPTS": "3"}.
	WorkerEnv map[string]string
	// APIEnv adds to the environment of every *-api binary.
	APIEnv map[string]string
	// BinaryEnv adds to the environment of one binary and wins over WorkerEnv
	// and APIEnv, for example {NotificationWorker: {"ASYNQ_BACKOFF_BASE": "1s"}}.
	BinaryEnv map[string]map[string]string
	// Tracing starts a Jaeger container and points every binary's
	// OTEL_EXPORTER_OTLP_ENDPOINT at it with sampling 1 (E02). Off by
	// default: a scenario that does not read traces does not pay for it.
	Tracing bool
	// AuthRedisAddr, when set, is REDIS_AUTH_ADDR of every binary (and of the
	// first-admin CLI) instead of the one test Redis, and the APIs wait for one
	// standby on every entry delete (AUTH_REDIS_WAIT_REPLICAS=1): an
	// AuthRedisPair's proxy address, for a failover scenario.
	AuthRedisAddr string
}

// Stack is a running system: containers, the ten binaries, and the handles a
// scenario asserts through. Start builds one; its cleanup stops everything,
// and on a failed test dumps each process's output into the test log.
type Stack struct {
	// Postgres and Redis come from libs/testenv. Env.DB is the OWNER
	// connection (search path "public"): it can read every schema, which the
	// service binaries cannot, so a scenario qualifies its tables
	// (course.enrollments, analytics.enrollment_mirror, ...).
	Env *testenv.Env
	// Kafka is the scenario's broker (StopKafka and StartKafka drive it).
	Kafka *testenv.KafkaEnv
	// MongoURI is the connection string; Mongo queries it.
	MongoURI string
	Mongo    *Mongo
	Mailpit  *Mailpit
	// Jaeger is set when Options.Tracing is on.
	Jaeger *Jaeger

	RegistryURL  string
	TemporalAddr string

	// Public API base URLs.
	IdentityURL, CourseURL, AnalyticsURL, AuditURL string

	opts       Options
	mongoC     *mongoContainer
	serviceDSN map[string]string // schema -> DSN of that service's role
	redisAddr  string
	jwtSeed    string // identity-api signs with it (base64 Ed25519 seed)
	jwtPublic  string // every API verifies with it ("e2e=<base64>")
	refreshKey string // identity-api refresh-token HMAC key (base64)
	// payloadKey is the Temporal payload codec key (base64, 32 random bytes) every
	// binary of the stack is started with (ADR-0038).
	payloadKey string
	// The Temporal queue is per stack, so scenarios running one after another
	// against the shared Temporal never see each other's tasks.
	courseQueue   string
	identityQueue string
	// publishFlowQueue and publishQueue are the orchestrator's two queues (the
	// publish workflows and their steps; the Kafka publish activity).
	publishFlowQueue string
	publishQueue     string
	// internalAddrs and internalKeys are, per binary that serves the internal API
	// (course-api, identity-api, analytics-api, notification-worker), its
	// listener and its own signing key; the orchestrator gets every one of them.
	internalAddrs map[string]string
	internalKeys  map[string]string
	// tc is the stack's own Temporal client, built on first use.
	tcOnce      sync.Once
	tc          temporalclient.Client
	tcErr       error
	adminEmail  string
	procs       map[string]*Proc
	httpPorts   map[string]int
	metricPorts map[string]int
}

// Start brings up a full stack for one scenario and returns when every
// process answers ready. It uses t.Cleanup for teardown.
//
// Order: shared infrastructure (Schema Registry with the schemas registered by
// the built register-schemas tool, and Temporal: once per test binary), this
// scenario's own Postgres (real roles script and every migration), Redis,
// Kafka, MongoDB and Mailpit, identity-api and orchestrator-worker, the first admin
// through the identity-admin CLI (a workflow that the orchestrator runs against
// identity-api's internal listener), then the other binaries, each as a subprocess with exactly the environment of
// its configuration table.
func Start(t *testing.T, opts Options) *Stack {
	t.Helper()
	began := time.Now()
	si := Shared(t)

	s := &Stack{
		opts: opts, RegistryURL: si.RegistryURL, TemporalAddr: si.TemporalAddr,
		procs: map[string]*Proc{}, httpPorts: map[string]int{}, metricPorts: map[string]int{},
		serviceDSN: map[string]string{},
	}
	s.Env = testenv.Setup(t)
	s.Kafka = testenv.SetupKafka(t)
	s.mongoC = startMongo(t)
	s.MongoURI = s.mongoC.URI
	s.Mongo = connectMongo(t, s.MongoURI)
	s.Mailpit = startMailpit(t)
	if opts.Tracing {
		s.Jaeger = startJaeger(t)
	}
	t.Logf("stack: containers ready after %s", time.Since(began).Round(time.Second))

	for _, svc := range testenv.Services {
		s.serviceDSN[svc] = s.Env.ServiceDSN(t, svc)
	}
	s.redisAddr = s.Env.RDB.Options().Addr
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	s.jwtSeed = base64.StdEncoding.EncodeToString(seed)
	s.jwtPublic = "e2e=" + base64.StdEncoding.EncodeToString(ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey))
	rk := make([]byte, 32)
	if _, err := rand.Read(rk); err != nil {
		t.Fatal(err)
	}
	s.refreshKey = base64.StdEncoding.EncodeToString(rk)
	pk := make([]byte, 32) // AES-256
	if _, err := rand.Read(pk); err != nil {
		t.Fatal(err)
	}
	s.payloadKey = base64.StdEncoding.EncodeToString(pk)
	suffix := uuid.NewString()[:8]
	s.courseQueue, s.identityQueue = "e2e-course-"+suffix, "e2e-identity-"+suffix
	s.publishFlowQueue, s.publishQueue = "e2e-publish-flows-"+suffix, "e2e-publish-events-"+suffix
	s.internalAddrs, s.internalKeys = map[string]string{}, map[string]string{}
	for _, name := range Binaries {
		if !specs[name].internalServer {
			continue
		}
		ik := make([]byte, 32)
		if _, err := rand.Read(ik); err != nil {
			t.Fatal(err)
		}
		s.internalKeys[name] = base64.StdEncoding.EncodeToString(ik)
		s.internalAddrs[name] = fmt.Sprintf("127.0.0.1:%d", mustPort(t))
	}

	for _, name := range Binaries {
		s.metricPorts[name] = mustPort(t)
		if specs[name].api {
			s.httpPorts[name] = mustPort(t)
		}
	}
	s.IdentityURL = s.apiURL(IdentityAPI)
	s.CourseURL = s.apiURL(CourseAPI)
	s.AnalyticsURL = s.apiURL(AnalyticsAPI)
	s.AuditURL = s.apiURL(AuditAPI)
	for _, name := range Binaries {
		s.procs[name] = newProc(name, Binary(t, name), s.envFor(name, s.httpPorts[name], s.metricPorts[name]))
	}

	t.Cleanup(func() {
		if t.Failed() {
			for _, name := range Binaries {
				s.procs[name].dumpLogs(t)
			}
		}
		var wg sync.WaitGroup
		for _, p := range s.procs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.Stop(15 * time.Second)
			}()
		}
		wg.Wait()
	})

	// The first admin is a workflow too (ADR-0037): the orchestrator runs it and
	// calls identity-api's internal listener for each step (ADR-0039), so both start
	// before the CLI and the rest of the stack.
	first := []string{IdentityAPI, OrchestratorWorker}
	started := map[string]bool{}
	for _, name := range first {
		if err := s.procs[name].Start(); err != nil {
			t.Fatal(err)
		}
		started[name] = true
	}
	for _, name := range first {
		s.waitReady(t, name, 0)
	}
	s.createFirstAdmin(t)
	for _, name := range Binaries {
		if started[name] {
			continue
		}
		if err := s.procs[name].Start(); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range Binaries {
		if started[name] {
			continue
		}
		s.waitReady(t, name, 0)
	}
	t.Logf("stack: ready after %s", time.Since(began).Round(time.Second))
	return s
}

func (s *Stack) apiURL(name string) string {
	return fmt.Sprintf("http://127.0.0.1:%d", s.httpPorts[name])
}

func mustPort(t testing.TB) int {
	t.Helper()
	p, err := freePort()
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	return p
}

// createFirstAdmin runs the built identity-admin CLI, the only way to make the
// first admin (the HTTP API grants admin only to an existing admin). It uses
// the identity role and Redis like the identity-api does.
func (s *Stack) createFirstAdmin(t testing.TB) {
	t.Helper()
	s.adminEmail = uniqueEmail("admin")
	cmd := exec.Command(Binary(t, "identity-admin"))
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")},
		"APP_ENV=development",
		"POSTGRES_DSN="+s.serviceDSN["identity"],
		"POSTGRES_SEARCH_PATH=identity,public",
		"POSTGRES_MAX_OPEN_CONNS=10",
		"REDIS_AUTH_ADDR="+s.authRedisAddr(), "REDIS_QUEUES_ADDR="+s.redisAddr, "REDIS_CACHE_ADDR="+s.redisAddr, "AUTH_REDIS_WAIT_REPLICAS="+s.authWaitReplicas(),
		"ARGON2_MEMORY_KIB=8192", "ARGON2_ITERATIONS=1", "ARGON2_PARALLELISM=1",
		"IDENTITY_ADMIN_EMAIL="+s.adminEmail,
		"IDENTITY_ADMIN_PASSWORD="+Password,
		"IDENTITY_ADMIN_NAME=Admin E2E",
		"TEMPORAL_HOST_PORT="+s.TemporalAddr, "TEMPORAL_NAMESPACE=default",
		"TEMPORAL_PAYLOAD_KEY="+s.payloadKey, "TEMPORAL_PAYLOAD_KEY_ID=e2e",
		"TEMPORAL_COURSE_TASK_QUEUE="+s.courseQueue, "TEMPORAL_IDENTITY_TASK_QUEUE="+s.identityQueue,
		"TEMPORAL_PUBLISH_FLOW_TASK_QUEUE="+s.publishFlowQueue, "TEMPORAL_PUBLISH_TASK_QUEUE="+s.publishQueue,
	)
	cmd.Env = append(cmd.Env, coverEnv()...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("identity-admin: %v\n%s", err, out)
	}
}

// AdminEmail is the first admin's address (its password is Password); log in
// with Stack.Login or take a token with Stack.AdminToken.
func (s *Stack) AdminEmail() string { return s.adminEmail }

// ---- Process control: per binary ----

// Proc is the process handle of a binary (valid names: Binaries).
func (s *Stack) Proc(name string) *Proc {
	p, ok := s.procs[name]
	if !ok {
		panic("harness: unknown binary " + name)
	}
	return p
}

// MetricsURL is the base URL of a binary's internal listener (/metrics,
// /health/live, /health/ready).
func (s *Stack) MetricsURL(name string) string {
	s.Proc(name) // validates the name
	return fmt.Sprintf("http://127.0.0.1:%d", s.metricPorts[name])
}

// Metrics scrapes a binary's /metrics.
func (s *Stack) Metrics(name string) (Metrics, error) {
	return ScrapeMetrics(s.MetricsURL(name) + "/metrics")
}

// Health is GET /health/ready on a binary's internal listener.
func (s *Stack) Health(name string) (int, string, error) {
	code, raw, err := Do("GET", s.MetricsURL(name)+"/health/ready", "", nil)
	if err != nil {
		return 0, "", err
	}
	return code, string(raw), nil
}

// Kill sends SIGKILL (kill -9) to a binary: no drain, no offset commit, no
// transaction commit of anything in flight.
func (s *Stack) Kill(name string) { s.Proc(name).Kill() }

// Stop shuts a binary down gracefully (SIGTERM, killed after 30 s).
func (s *Stack) Stop(name string) { s.Proc(name).Stop(30 * time.Second) }

// Start starts a binary again after Stop or Kill, with the same environment
// (so the same ports and the same consumer groups), and waits for it to be
// ready. Its output is appended to the same log.
func (s *Stack) Start(t testing.TB, name string) {
	t.Helper()
	p := s.Proc(name)
	before := p.LogCount("kafka consumer started")
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	s.waitReady(t, name, before)
}

// waitReady waits until the binary's internal /health/ready answers 200 and,
// for a binary with consumers, every consumer group has logged that it
// started (consumersBefore is the count from earlier runs of the same
// process).
func (s *Stack) waitReady(t testing.TB, name string, consumersBefore int) {
	t.Helper()
	sp, p := specs[name], s.Proc(name)
	Eventually(t, 2*time.Minute, name+" ready", func() error {
		if !p.Running() {
			t.Fatalf("%s exited during start-up; see its output", name)
		}
		code, body, err := s.Health(name)
		if err != nil || code != 200 {
			return Errf("/health/ready: %d %s (err %v)", code, body, err)
		}
		if got := p.LogCount("kafka consumer started") - consumersBefore; got < sp.groups {
			return Errf("%d of %d kafka consumer groups started", got, sp.groups)
		}
		if sp.api {
			return CheckReady(s.apiURL(name))
		}
		return nil
	})
}

// NewProc builds, without starting, a second process of a binary on the
// stack's infrastructure with fresh ports and over added to its environment
// (a second Start of a different configuration: E11 points a worker at a
// registry that lacks a subject and expects it to exit). Its output is dumped
// on failure; Stop is registered as cleanup.
func (s *Stack) NewProc(t testing.TB, name string, over map[string]string) *Proc {
	t.Helper()
	port := 0
	if specs[name].api {
		port = mustPort(t)
	}
	p := newProc(name+"-extra", Binary(t, name), mergeEnv(s.envFor(name, port, mustPort(t)), over))
	t.Cleanup(func() {
		if t.Failed() {
			p.dumpLogs(t)
		}
		p.Stop(10 * time.Second)
	})
	return p
}

// Exited waits up to timeout for the process to exit and reports whether it did.
func (p *Proc) Exited(timeout time.Duration) bool {
	p.mu.Lock()
	done := p.done
	p.mu.Unlock()
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// ---- Process control: dependencies ----

// StopKafka stops the broker (data kept). StartKafka brings it back on the
// same address.
func (s *Stack) StopKafka(t *testing.T) { s.Kafka.Stop(t) }

// StartKafka restarts the broker stopped by StopKafka.
func (s *Stack) StartKafka(t *testing.T) { s.Kafka.Start(t) }

// PauseKafka freezes the broker (docker pause): clients' requests hang
// instead of failing at once. The returned function unpauses it.
func (s *Stack) PauseKafka(t *testing.T) (unpause func()) { return s.Kafka.Pause(t) }

// StopSMTP stops Mailpit: the mail provider is down, connections refused.
func (s *Stack) StopSMTP(t testing.TB) { s.Mailpit.StopSMTP(t) }

// StartSMTP starts Mailpit again on the same ports (its inbox is empty).
func (s *Stack) StartSMTP(t testing.TB) { s.Mailpit.StartSMTP(t) }

// FlushRedis is a Redis restart that lost its data: FLUSHALL (the auth entries
// when the auth Redis is not a separate pair, rate-limit counters, Asynq queues and the popular-courses set are gone).
func (s *Stack) FlushRedis(t testing.TB) {
	t.Helper()
	if err := s.Env.RDB.FlushAll(t.Context()).Err(); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
}

// ---- SQL helpers (the scenarios assert on tables directly, as the owner) ----

// DB is the owner connection: it sees every schema, so qualify tables.
func (s *Stack) DB() *gorm.DB { return s.Env.DB }

// Count runs a `SELECT count(*) ...` style query and returns the number.
func (s *Stack) Count(query string, args ...any) (int64, error) {
	var n int64
	if err := s.Env.DB.Raw(query, args...).Row().Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// MustCount is Count failing the test on a SQL error.
func (s *Stack) MustCount(t testing.TB, query string, args ...any) int64 {
	t.Helper()
	n, err := s.Count(query, args...)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

// EventRow is one event as it reached Kafka: what the system has published so
// far, read from the topics rather than from any service's tables.
type EventRow struct {
	Topic       string
	Schema      string // "identity" or "course": the service that produced it
	Seq         int64  // the event_seq the producer took (the ordering header)
	EventID     string
	EventType   string
	AggregateID string
	ActorID     string         // the envelope actor_id; empty for a system event
	Payload     map[string]any // the payload as protobuf JSON (proto field names)
	OccurredAt  time.Time
}

// eventTopics are the three event topics of the system.
var eventTopics = []string{"identity.events", "course.events", "enrollment.events"}

// EventRows lists every event published so far, oldest first by occurrence. It
// reads the topics from the start with its own client, so it never disturbs the
// services under test.
func (s *Stack) EventRows() ([]EventRow, error) {
	recs, err := s.ReadTopics(eventTopics...)
	if err != nil {
		return nil, err
	}
	rows := make([]EventRow, 0, len(recs))
	for _, r := range recs {
		env, _, err := r.Envelope()
		if err != nil {
			return nil, err
		}
		schema := "course"
		if r.Topic == "identity.events" {
			schema = "identity"
		}
		var seq int64
		_, _ = fmt.Sscan(r.Headers["event_seq"], &seq) // a record without the header keeps seq 0
		var payload map[string]any
		if msg, err := events.OpenPayload(env); err == nil {
			if raw, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(msg); err == nil {
				_ = json.Unmarshal(raw, &payload)
			}
		}
		rows = append(rows, EventRow{Payload: payload,
			Topic: r.Topic, Schema: schema, Seq: seq, EventID: env.GetEventId(), EventType: env.GetEventType(),
			AggregateID: env.GetAggregateId(), ActorID: env.GetActorId(), OccurredAt: env.GetOccurredAt().AsTime(),
		})
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].OccurredAt.Before(rows[j].OccurredAt) })
	return rows, nil
}

// PublishesPending counts publish workflows still running on this stack's task
// queues: events a service has committed that Kafka has not acknowledged yet. It
// replaces the outbox backlog as the "is anything still in flight" signal.
func (s *Stack) PublishesPending(t testing.TB) (int64, error) {
	t.Helper()
	tc := s.temporalClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := tc.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Query: fmt.Sprintf("WorkflowType = 'PublishEventWorkflow' AND ExecutionStatus = 'Running' AND TaskQueue IN ('%s', '%s', '%s')", s.courseQueue, s.identityQueue, s.publishFlowQueue),
	})
	if err != nil {
		return 0, err
	}
	return resp.GetCount(), nil
}

// temporalClient is a client on the stack's Temporal, built once.
func (s *Stack) temporalClient(t testing.TB) temporalclient.Client {
	t.Helper()
	s.tcOnce.Do(func() {
		// Without the payload codec the binaries run with: the harness only counts
		// and lists workflows (visibility calls), it never decodes a payload. A
		// scenario that needs to read one must build this client with the codec.
		s.tc, s.tcErr = temporalclient.Dial(temporalclient.Options{HostPort: s.TemporalAddr})
	})
	if s.tcErr != nil {
		t.Fatalf("temporal client: %v", s.tcErr)
	}
	return s.tc
}

// RunStatsCheck starts the twice-daily stats check now (StatsCheckWorkflow on
// this stack's course queue, where orchestrator-worker runs it; the
// "stats-check" schedule would only start it at 07:00 or 19:00 Asia/Karachi)
// and waits up to timeout for it to finish. It fails the test unless the run
// completed. The workflow takes no input and the harness reads no result (the
// client has no payload codec), only the run's status.
//
// The run sleeps statsflow.RecheckAfter (5 minutes, a workflow timer that a
// real Temporal server does not skip) between its two checks whenever the
// first finds a difference, so a run that repairs takes over 5 minutes.
func (s *Stack) RunStatsCheck(t testing.TB, timeout time.Duration) string {
	t.Helper()
	tc := s.temporalClient(t)
	id := "e2e-stats-check-" + uuid.NewString()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	run, err := tc.ExecuteWorkflow(ctx, temporalclient.StartWorkflowOptions{ID: id, TaskQueue: s.courseQueue}, "StatsCheckWorkflow")
	if err != nil {
		t.Fatalf("start StatsCheckWorkflow: %v", err)
	}
	var status enumspb.WorkflowExecutionStatus
	Eventually(t, timeout, "StatsCheckWorkflow "+id+" to finish", func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		d, err := tc.DescribeWorkflowExecution(ctx, id, run.GetRunID())
		if err != nil {
			return err
		}
		status = d.GetWorkflowExecutionInfo().GetStatus()
		if status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return Errf("still running")
		}
		return nil
	})
	if status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatalf("StatsCheckWorkflow %s ended %s, want completed", id, status)
	}
	return id
}

// WaitEventsSent waits until no publish workflow is running: every event the
// services committed has been acknowledged by Kafka.
func (s *Stack) WaitEventsSent(t testing.TB, timeout time.Duration) {
	t.Helper()
	Eventually(t, timeout, "every event to be published to Kafka", func() error {
		n, err := s.PublishesPending(t)
		if err != nil {
			return err
		}
		if n != 0 {
			return Errf("%d publish workflows still running", n)
		}
		return nil
	})
}

// ProcessedCount counts the marker that proves a consumer applied an event.
// The redesign has no processed_events table anywhere: a consumer's write is
// guarded by the row's last_event_seq, so the marker is the effect itself.
//
//   - audit-archiver: the archive documents for the event (idempotent by event
//     id in MongoDB), so a double effect shows as 2.
//   - analytics-aggregator: 1 when the mirror row the event is about carries
//     last_event_seq at or past the event's (enrollment_mirror for enrollment
//     and progress events, user_mirror for identity events, course_mirror for
//     course events, workflow_failures for course.publish_failed), else 0.
//   - notification-dispatcher: identity events, as above on recipients; any
//     other event, the number of distinct events among its deliveries rows (the
//     key (event_id, kind, recipient_id) makes a second row for the same mail
//     impossible), so 1 once the event queued its mail.
//
// For the seq-guarded markers a redelivery cannot show as 2: it is a no-op by
// construction, which the scenarios check through the figures and mails.
func (s *Stack) ProcessedCount(consumer, eventID string) (int64, error) {
	if consumer == "audit-archiver" {
		return s.Mongo.ArchivedEvents(eventID)
	}
	if consumer != "analytics-aggregator" && consumer != "notification-dispatcher" {
		return 0, fmt.Errorf("unknown consumer %q", consumer)
	}
	ev, err := s.eventByID(eventID)
	if err != nil {
		return 0, err
	}
	id := func(key string) string {
		if v, ok := ev.Payload[key].(string); ok && v != "" {
			return v
		}
		return ev.AggregateID
	}
	seqGuard := func(table, idCol, idVal string) (int64, error) {
		return s.Count(`SELECT count(*) FROM `+table+` WHERE `+idCol+` = ? AND last_event_seq >= ?`, idVal, ev.Seq)
	}
	domain, _, _ := strings.Cut(ev.EventType, ".")
	if consumer == "notification-dispatcher" {
		if domain == "identity" {
			return seqGuard("notification.recipients", "user_id", id("user_id"))
		}
		return s.Count(`SELECT count(DISTINCT event_id) FROM notification.deliveries WHERE event_id = ?`, eventID)
	}
	switch {
	case ev.EventType == "course.publish_failed":
		return s.Count(`SELECT count(*) FROM analytics.workflow_failures WHERE event_id = ?`, eventID)
	case domain == "identity":
		return seqGuard("analytics.user_mirror", "user_id", id("user_id"))
	case domain == "course":
		return seqGuard("analytics.course_mirror", "course_id", id("course_id"))
	case domain == "enrollment" || ev.EventType == "progress.course_completed":
		return seqGuard("analytics.enrollment_mirror", "enrollment_id", id("enrollment_id"))
	}
	return 0, fmt.Errorf("analytics-aggregator keeps no marker for %s events", ev.EventType)
}

// eventByID finds a published event by id on the event topics.
func (s *Stack) eventByID(eventID string) (EventRow, error) {
	rows, err := s.EventRows()
	if err != nil {
		return EventRow{}, err
	}
	for _, r := range rows {
		if r.EventID == eventID {
			return r, nil
		}
	}
	return EventRow{}, fmt.Errorf("no published event %s", eventID)
}

// EventIDFor returns the event id of the (single) event of eventType whose
// payload has the JSON key/value (proto field names), for example
// EventIDFor("enrollment.student_enrolled", "enrollment_id", id). It reads the
// topics, so it only finds events that have been published.
func (s *Stack) EventIDFor(eventType, key, value string) (string, error) {
	recs, err := s.ReadTopics(eventTopics...)
	if err != nil {
		return "", err
	}
	for _, r := range recs {
		env, _, err := r.Envelope()
		if err != nil {
			return "", err
		}
		if env.GetEventType() != eventType {
			continue
		}
		msg, err := events.OpenPayload(env)
		if err != nil {
			return "", err
		}
		raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(msg)
		if err != nil {
			return "", err
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return "", err
		}
		if fmt.Sprint(m[key]) == value {
			return env.GetEventId(), nil
		}
	}
	return "", fmt.Errorf("no published %s event with %s=%s", eventType, key, value)
}

// WaitSettled waits until every event the services committed has been published
// and every consumer group has no lag: every event so far has been handled. Take
// baselines (analytics counters, mail counts) after it, and assert after it,
// so a "no change" check cannot pass just because an event is still in flight.
func (s *Stack) WaitSettled(t testing.TB, timeout time.Duration) {
	t.Helper()
	s.WaitEventsSent(t, timeout)
	Eventually(t, timeout, "every consumer group to catch up", func() error {
		for _, g := range ConsumerGroups {
			lag, err := s.ConsumerLag(g)
			if err != nil {
				return Errf("group %s: %v", g, err)
			}
			if lag != 0 {
				return Errf("group %s lag %d", g, lag)
			}
		}
		return nil
	})
}
