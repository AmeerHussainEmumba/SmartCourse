package main

import (
	coursejobs "github.com/AmeerHussainEmumba/SmartCourse/core/course/jobs"

	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"testing"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// The one course consumer, the user directory, reads identity's topic and its
// own retry topic (replay is republish to retry.<name>).
func TestBuildConsumers_TheUserDirectoryReadsIdentityAndItsRetryTopic(t *testing.T) {
	c, err := buildConsumers(config.KafkaConfig{Brokers: []string{"127.0.0.1:1"}}, &gorm.DB{}, nil, quiet(), &infra.Observability{})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Groups(); !reflect.DeepEqual(got, []string{topics.ConsumerCourseUserDirectory}) {
		t.Fatalf("groups = %v", got)
	}
	want := []string{topics.Identity, topics.Resync, topics.Retry(topics.ConsumerCourseUserDirectory)}
	slices.Sort(want)
	got := c.Topics(topics.ConsumerCourseUserDirectory)
	slices.Sort(got)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("topics = %v, want %v", got, want)
	}
}

func jobsConfig() *config.Config {
	return &config.Config{
		Jobs: config.JobsConfig{
			ReconcilePublishesInterval: time.Minute, IdempotencyPruneInterval: time.Hour, PruneInterval: time.Hour, FlowResultsRetention: 168 * time.Hour,
		},
		Asynq: config.AsynqConfig{
			LowConcurrency: 3, MaxRetry: 5, BackoffBase: time.Second, BackoffMax: 10 * time.Second, ShutdownTimeout: time.Second,
		},
		Redis: config.RedisConfig{Auth: config.RedisEndpoint{Addr: "127.0.0.1:1"}, Queues: config.RedisEndpoint{Addr: "127.0.0.1:1"}, Cache: config.RedisEndpoint{Addr: "127.0.0.1:1"}},
	}
}

// The course worker's housekeeping jobs are scheduled; a bad interval is a
// start-up error.
func TestBuildJobs_SchedulesTheHousekeeping(t *testing.T) {
	js, err := coursejobs.Build(&gorm.DB{}, jobsConfig(), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, j := range js {
		names = append(names, j.Name)
	}
	slices.Sort(names)
	want := []string{jobs.TypeFlowResultsPrune, jobs.TypeIdempotencyPrune, coursejobs.TypeReleaseStalePublishes, coursejobs.TypeRestartLifecycles, coursejobs.TypeCleanUnusedFiles}
	slices.Sort(want)
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("jobs = %v, want %v", names, want)
	}
	bad := jobsConfig()
	bad.Jobs.PruneInterval = 7 * time.Minute
	if _, err := coursejobs.Build(&gorm.DB{}, bad, nil, nil, nil); err == nil {
		t.Error("a 7 minute interval has no common cron tick and must be refused")
	}
}

// The jobs register on the scheduler and the low-queue pool without Redis.
func TestBuildAsynq_RegistersEveryJobOnTheLowQueue(t *testing.T) {
	js, err := coursejobs.Build(&gorm.DB{}, jobsConfig(), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	servers, scheduler, err := buildAsynq(jobsConfig(), quiet(), js, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.Shutdown()
	if q := servers.Queues(); len(q) != 1 || q[0] != "course:low" {
		t.Errorf("queues = %v, want only the course-namespaced maintenance queue [course:low]", q)
	}
	if servers.Namespace() != "course" || scheduler.Namespace() != "course" {
		t.Errorf("namespaces: servers %q, scheduler %q, want course", servers.Namespace(), scheduler.Namespace())
	}
}

type fakeTemporal struct {
	temporalclient.Client
	err error
}

func (f fakeTemporal) CheckHealth(context.Context, *temporalclient.CheckHealthRequest) (*temporalclient.CheckHealthResponse, error) {
	return &temporalclient.CheckHealthResponse{}, f.err
}

// The "temporal" readiness check passes while the client this process starts
// workflows with reaches Temporal, and fails when it does not. (This process runs
// no Temporal worker: the workflows run in the orchestrator, ADR-0039.)
func TestTemporalReachable(t *testing.T) {
	ctx := context.Background()
	if err := temporalReachable(fakeTemporal{})(ctx); err != nil {
		t.Fatalf("check with a healthy Temporal: %v", err)
	}
	if err := temporalReachable(fakeTemporal{err: errors.New("unavailable")})(ctx); err == nil {
		t.Fatal("check passed while Temporal reports unhealthy")
	}
}
