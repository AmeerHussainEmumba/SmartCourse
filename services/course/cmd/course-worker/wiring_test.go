package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka/topics"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// One consumer set carries the three handler families, and every group reads its
// source topics plus its own retry topic (replay is republish to retry.<name>).
func TestBuildConsumers_OneSetWithAllThreeGroupsAndTheirRetryTopics(t *testing.T) {
	c, err := buildConsumers(config.KafkaConfig{Brokers: []string{"127.0.0.1:1"}}, &gorm.DB{}, nil, nil, quiet(), &infra.Observability{})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		topics.ConsumerCourseInstructorMirror:   {topics.Identity},
		topics.ConsumerEnrollmentCourseArchival: {topics.Course},
		topics.ConsumerCertificateIssuer:        {topics.Progress},
	}
	got := c.Groups()
	slices.Sort(got)
	if !reflect.DeepEqual(got, []string{"certificate-issuer", "course-instructor-mirror", "enrollment-course-archival"}) {
		t.Fatalf("groups = %v", got)
	}
	for group, source := range want {
		wantTopics := append(slices.Clone(source), topics.Retry(group))
		slices.Sort(wantTopics)
		gotTopics := c.Topics(group)
		slices.Sort(gotTopics)
		if !reflect.DeepEqual(gotTopics, wantTopics) {
			t.Errorf("%s topics = %v, want %v", group, gotTopics, wantTopics)
		}
	}
}

func jobsConfig() *config.Config {
	return &config.Config{
		Jobs: config.JobsConfig{
			ReconcilePublishesInterval: time.Minute, EnrollmentCountInterval: time.Hour, RepairDerivedInterval: 15 * time.Minute,
			IdempotencyPruneInterval: time.Hour, PruneInterval: time.Hour, FlowResultsRetention: 168 * time.Hour,
			ProcessedEventsRetention: 14 * 24 * time.Hour,
		},
		Asynq: config.AsynqConfig{
			LowConcurrency: 3, MaxRetry: 5, BackoffBase: time.Second, BackoffMax: 10 * time.Second, ShutdownTimeout: time.Second,
		},
		Redis: config.RedisConfig{Addr: "127.0.0.1:1"},
	}
}

// Every job the course worker owns is scheduled, the stale-publish check every
// minute, and a bad retention is a start-up error.
func TestBuildJobs_SchedulesTheSixCourseJobs(t *testing.T) {
	js, err := buildJobs(&gorm.DB{}, jobsConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	spec := map[string]string{}
	for _, j := range js {
		spec[j.Name] = j.Spec
	}
	for _, name := range []string{
		TypeReconcileStalePublishes, TypeEnrollmentCounts, TypeRepairDerived, jobs.TypeIdempotencyPrune, jobs.TypeFlowResultsPrune, jobs.TypeProcessedPrune,
	} {
		if _, ok := spec[name]; !ok {
			t.Errorf("job %s is not scheduled (have %v)", name, spec)
		}
	}
	if len(js) != 6 {
		t.Errorf("%d jobs, want 6", len(js))
	}
	if spec[TypeRepairDerived] != "*/15 * * * *" {
		t.Errorf("repair spec = %q, want every 15 minutes", spec[TypeRepairDerived])
	}
	if spec[TypeReconcileStalePublishes] != "* * * * *" {
		t.Errorf("stale-publish spec = %q, want every minute", spec[TypeReconcileStalePublishes])
	}
	badRepair := jobsConfig()
	badRepair.Jobs.RepairDerivedInterval = 0
	if _, err := buildJobs(&gorm.DB{}, badRepair, nil); err == nil || !strings.Contains(err.Error(), "repair job interval") {
		t.Errorf("zero repair interval accepted: %v", err)
	}
	zero := jobsConfig()
	zero.Jobs.ProcessedEventsRetention = 0
	if _, err := buildJobs(&gorm.DB{}, zero, nil); err == nil || !strings.Contains(err.Error(), "processed_events") {
		t.Errorf("zero processed_events retention accepted: %v", err)
	}
}

// The jobs register on the scheduler and the low-queue pool without Redis.
func TestBuildAsynq_RegistersEveryJobOnTheLowQueue(t *testing.T) {
	js, err := buildJobs(&gorm.DB{}, jobsConfig(), nil)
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

type fakeRepairer struct {
	res course.RepairResult
	err error
}

func (f fakeRepairer) RepairDerivedData(context.Context) (course.RepairResult, error) {
	return f.res, f.err
}

// The repair job passes the service's error through (so Asynq retries the tick)
// and treats a run skipped for the advisory lock as success.
func TestRepairDerivedData_JobResults(t *testing.T) {
	boom := errors.New("redis down")
	for name, tc := range map[string]struct {
		f       fakeRepairer
		wantErr error
	}{
		"nothing to repair": {fakeRepairer{}, nil},
		"repaired":          {fakeRepairer{res: course.RepairResult{IndexRewritten: 1, CacheEvicted: 2}}, nil},
		"skipped":           {fakeRepairer{res: course.RepairResult{Skipped: true}}, nil},
		"failed":            {fakeRepairer{res: course.RepairResult{Errors: 1}, err: boom}, boom},
	} {
		t.Run(name, func(t *testing.T) {
			j := repairDerivedData(tc.f, "*/15 * * * *")
			if j.Name != TypeRepairDerived {
				t.Fatalf("name = %q", j.Name)
			}
			if err := j.Run(context.Background()); !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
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
