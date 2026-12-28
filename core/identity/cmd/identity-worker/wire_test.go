package main

// Wiring guards for identity-worker (ported in spirit from the old worker's
// wire_test.go and wire_asynq_test.go): each is a place where dropping one line
// would leave every other test green and the feature silently off.

import (
	"context"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	linkmail "github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

func testConfig(redisAddr string) *config.Config {
	return &config.Config{
		Redis: config.RedisConfig{Auth: config.RedisEndpoint{Addr: redisAddr}, Queues: config.RedisEndpoint{Addr: redisAddr}, Cache: config.RedisEndpoint{Addr: redisAddr}},
		Asynq: config.AsynqConfig{
			CriticalConcurrency: 10, DefaultConcurrency: 5, LowConcurrency: 3,
			MaxRetry: 5, BackoffBase: time.Second, BackoffMax: 5 * time.Second, ShutdownTimeout: 5 * time.Second,
		},
		Jobs: config.JobsConfig{PruneInterval: time.Hour, FlowResultsRetention: 24 * time.Hour},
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

// buildJobs adds the flow_results prune to the jobs it is given (identity has no
// consumers and no idempotency table).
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
	servers, scheduler, err := buildAsynq(cfg, nil, js, nil, mail.SenderFunc(func(context.Context, mail.Link) error { return nil }))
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
	if types.Len() != len(js)+1 {
		t.Fatalf("%d task types registered, want the %d jobs and the link mail", types.Len(), len(js))
	}
	if q := types.MapIndex(reflect.ValueOf(linkmail.TaskSendLink)); !q.IsValid() || q.String() != asynqx.QueueCritical {
		t.Error("the link mail is not on the critical queue")
	}
	// Sensitive: a panic or a timeout on its last attempt deletes the task
	// (raw token and address) instead of archiving it for 90 days.
	sensitive := field(reflect.ValueOf(servers), "sensitive")
	if s := sensitive.MapIndex(reflect.ValueOf(linkmail.TaskSendLink)); !s.IsValid() || !s.Bool() {
		t.Error("the link mail is not registered as sensitive")
	}
	if sensitive.Len() != 1 {
		t.Errorf("%d task types registered as sensitive, want only the link mail", sensitive.Len())
	}
	for _, j := range js {
		if q := types.MapIndex(reflect.ValueOf(j.Name)); !q.IsValid() || q.String() != asynqx.QueueLow {
			t.Errorf("job %s has no handler on the low queue", j.Name)
		}
	}
}

// Without SMTP_HOST the link mails are not consumed: no server pulls the
// critical queue (only link mails use it), so they wait there instead of
// failing with no handler and being parked with the raw token.
func TestBuildAsynq_WithoutASenderTheLinkMailsWait(t *testing.T) {
	cfg := testConfig("127.0.0.1:1")
	js, err := buildJobs(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	servers, scheduler, err := buildAsynq(cfg, nil, js, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.Shutdown()
	if got := servers.Queues(); !reflect.DeepEqual(got, []string{"identity:default", "identity:low"}) {
		t.Fatalf("queues = %v, want no critical queue", got)
	}
	if q := field(reflect.ValueOf(servers), "types").MapIndex(reflect.ValueOf(linkmail.TaskSendLink)); q.IsValid() {
		t.Error("the link mail has a handler with no sender")
	}
}

func TestBuildAsynq_RejectsABrokenPoolConfig(t *testing.T) {
	cfg := testConfig("127.0.0.1:1")
	cfg.Asynq.LowConcurrency = 0
	if _, _, err := buildAsynq(cfg, nil, nil, nil, nil); err == nil {
		t.Fatal("a zero-size pool must be refused")
	}
}
