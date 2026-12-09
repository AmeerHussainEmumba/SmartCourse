package main

// Wiring guards for identity-worker (ported in spirit from the old worker's
// wire_test.go and wire_asynq_test.go): each is a place where dropping one line
// would leave every other test green and the feature silently off.

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identityflow"
)

func testConfig(redisAddr string) *config.Config {
	return &config.Config{
		Redis: config.RedisConfig{Addr: redisAddr},
		Asynq: config.AsynqConfig{
			CriticalConcurrency: 10, DefaultConcurrency: 5, LowConcurrency: 3,
			MaxRetry: 5, BackoffBase: time.Second, BackoffMax: 5 * time.Second, ShutdownTimeout: 5 * time.Second,
		},
		Jobs: config.JobsConfig{PruneInterval: time.Hour},
	}
}

func field(v reflect.Value, names ...string) reflect.Value {
	for _, n := range names {
		for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
			v = v.Elem()
		}
		v = v.FieldByName(n)
	}
	return v
}

func jobNames(js []jobs.Job) []string {
	var out []string
	for _, j := range js {
		out = append(out, j.Name+"@"+j.Spec)
	}
	sort.Strings(out)
	return out
}

// Identity has no consumers (no processed_events) and no idempotency table, and
// no outbox: the only housekeeping is the flow_results prune.
func TestBuildJobs_IsPruneFlowResultsOnly(t *testing.T) {
	js, err := buildJobs(nil, testConfig("x"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := jobNames(js), []string{jobs.TypeFlowResultsPrune + "@0 * * * *"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("jobs = %v, want %v", got, want)
	}
}

func TestBuildJobs_UsesConfiguredIntervalAndRefusesUnusableOnes(t *testing.T) {
	cfg := testConfig("x")
	cfg.Jobs.PruneInterval = 6 * time.Hour
	js, err := buildJobs(nil, cfg)
	if err != nil || js[0].Spec != "0 */6 * * *" {
		t.Fatalf("jobs = %v, %v", js, err)
	}
	cfg.Jobs.PruneInterval = 7 * time.Minute
	if _, err := buildJobs(nil, cfg); err == nil {
		t.Error("a 7 minute interval has no common cron tick and must be refused")
	}
}

// The pool sizes of RFC §10.2 reach the servers and every job has a handler on
// the low queue.
func TestBuildAsynq_PoolsPerQueueAndJobHandlers(t *testing.T) {
	cfg := testConfig("127.0.0.1:1")
	cfg.Asynq.CriticalConcurrency, cfg.Asynq.DefaultConcurrency, cfg.Asynq.LowConcurrency = 7, 4, 2
	js, err := buildJobs(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	servers, scheduler, err := buildAsynq(cfg, nil, js, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.Shutdown()

	if got := servers.Queues(); !reflect.DeepEqual(got, []string{"identity:critical", "identity:default", "identity:low"}) {
		t.Fatalf("queues = %v", got)
	}
	if servers.Namespace() != "identity" || scheduler.Namespace() != "identity" {
		t.Errorf("namespaces: servers %q, scheduler %q, want identity", servers.Namespace(), scheduler.Namespace())
	}
	by := field(reflect.ValueOf(servers), "byQueue")
	for q, want := range map[string]int64{asynqx.QueueCritical: 7, asynqx.QueueDefault: 4, asynqx.QueueLow: 2} {
		srv := by.MapIndex(reflect.ValueOf(q))
		if got := field(srv, "cfg", "Concurrency").Int(); got != want {
			t.Errorf("pool %s = %d, want %d", q, got, want)
		}
	}
	types := field(reflect.ValueOf(servers), "types")
	if types.Len() != len(js) {
		t.Fatalf("%d task types registered, want %d", types.Len(), len(js))
	}
	for _, j := range js {
		if q := types.MapIndex(reflect.ValueOf(j.Name)); !q.IsValid() || q.String() != asynqx.QueueLow {
			t.Errorf("job %s has no handler on the low queue", j.Name)
		}
	}
}

func TestBuildAsynq_RejectsABrokenPoolConfig(t *testing.T) {
	cfg := testConfig("127.0.0.1:1")
	cfg.Asynq.LowConcurrency = 0
	if _, _, err := buildAsynq(cfg, nil, nil, nil); err == nil {
		t.Fatal("a zero-size pool must be refused")
	}
}

// flowRecorder is a worker that notes what is registered on it.
type flowRecorder struct {
	workflows  []string
	activities []string
}

func (r *flowRecorder) RegisterWorkflowWithOptions(_ any, o workflow.RegisterOptions) {
	r.workflows = append(r.workflows, o.Name)
}

func (r *flowRecorder) RegisterActivityWithOptions(_ any, o activity.RegisterOptions) {
	r.activities = append(r.activities, o.Name)
}

// The one worker answers to every identity workflow, every identity activity and
// the publish workflow and activity they hand events to: they share a task queue,
// so a missing registration would strand a task on it.
func TestRegisterFlows_IdentityWorkflowsActivitiesAndPublishOnOneWorker(t *testing.T) {
	rec := &flowRecorder{}
	registerFlows(rec, activities.New(nil), &eventflow.Activities{})
	sort.Strings(rec.workflows)
	sort.Strings(rec.activities)
	wantWF := []string{
		identityflow.BootstrapAdminWorkflowName, eventflow.PublishEventWorkflowName, identityflow.ProfileWorkflowName,
		identityflow.RegisterWorkflowName, identityflow.RoleChangeWorkflowName,
	}
	sort.Strings(wantWF)
	wantAct := []string{
		identityflow.ActivityChangeRole, eventflow.ActivityPublishEvent, identityflow.ActivityRegisterUser,
		identityflow.ActivitySetTokenVersion, identityflow.ActivityUpdateProfile,
	}
	sort.Strings(wantAct)
	if !reflect.DeepEqual(rec.workflows, wantWF) {
		t.Fatalf("workflows = %v, want %v", rec.workflows, wantWF)
	}
	if !reflect.DeepEqual(rec.activities, wantAct) {
		t.Fatalf("activities = %v, want %v", rec.activities, wantAct)
	}
}

// fakeTemporal answers only CheckHealth; any other call panics on the nil
// embedded client, which would mean the check does more than it should.
type fakeTemporal struct {
	temporalclient.Client
	err error
}

func (f fakeTemporal) CheckHealth(context.Context, *temporalclient.CheckHealthRequest) (*temporalclient.CheckHealthResponse, error) {
	return &temporalclient.CheckHealthResponse{}, f.err
}

// The "temporal" readiness check: failing before the worker has started, passing
// while Temporal answers, failing when it does not, failing again after the
// worker stops (the state is cleared on shutdown).
func TestTemporalState_Check(t *testing.T) {
	ctx := context.Background()
	s := &temporalState{}
	if err := s.check(ctx); err == nil {
		t.Fatal("check passed before the worker started")
	}
	s.set(fakeTemporal{})
	if err := s.check(ctx); err != nil {
		t.Fatalf("check with a healthy Temporal: %v", err)
	}
	s.set(fakeTemporal{err: errors.New("unavailable")})
	if err := s.check(ctx); err == nil {
		t.Fatal("check passed while Temporal reports unhealthy")
	}
	s.set(nil)
	if err := s.check(ctx); err == nil {
		t.Fatal("check passed after the worker stopped")
	}
}

type okPublisher struct{ n int }

func (p *okPublisher) Publish(context.Context, eventing.DecodedEvent) error { p.n++; return nil }

// The publisher is built on first use, and a failure to build it is transient (the
// publish step retries it) so a Kafka outage at start never stops the workflows.
func TestLazyPublisher_BuildsOnFirstUseAndAFailedBuildIsTransient(t *testing.T) {
	built, fail := 0, true
	real := &okPublisher{}
	closed := 0
	l := &lazyPublisher{newPublisher: func(context.Context) (eventing.Publisher, func(), error) {
		built++
		if fail {
			return nil, nil, errors.New("registry down")
		}
		return real, func() { closed++ }, nil
	}}
	err := l.Publish(context.Background(), eventing.DecodedEvent{})
	if err == nil || !eventing.IsTransient(err) {
		t.Fatalf("a failed build must be transient, got %v", err)
	}
	fail = false
	for range 3 {
		if err := l.Publish(context.Background(), eventing.DecodedEvent{}); err != nil {
			t.Fatal(err)
		}
	}
	if built != 2 || real.n != 3 {
		t.Fatalf("built %d times, published %d, want 2 and 3 (built once it works)", built, real.n)
	}
	l.close()
	if closed != 1 {
		t.Fatalf("producer closed %d times, want 1", closed)
	}
}
