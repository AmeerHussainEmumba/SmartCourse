package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	temporalworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	coursewf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/course"
	identitywf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	publishwf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/publish"
	statswf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/stats"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/statsflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
	enumspb "go.temporal.io/api/enums/v1"
)

// flowRegistry is what registerPublishFlow needs of the publish-flow worker.
type flowRegistry interface {
	publishwf.Registry
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}

// registerPublishFlow puts the publish workflows, the detached publish workflow
// their events are handed to, and the steps that call the course service on the
// publish-flow worker. The steps are registered under the NAME the contract gives
// them (libs/contracts/publishflow), not the Go method name: the workflow calls them
// by those strings.
func registerPublishFlow(r flowRegistry, a *activities.Publish, course *activities.Course) {
	publishwf.Register(r)
	registerPublishEventWorkflow(r)
	// The recheck after a publish that removed lessons is the publish
	// workflow's child, on this queue.
	coursewf.RegisterRecheck(r)
	r.RegisterActivityWithOptions(course.Recheck, activity.RegisterOptions{Name: courseflow.ActivityRecheck})
	for _, e := range []struct {
		name string
		fn   any
	}{
		{publishflow.ActivityStart, a.Start},
		{publishflow.ActivityValidate, a.Validate},
		{publishflow.ActivityVerifyAssets, a.VerifyAssets},
		{publishflow.ActivityBuildOutline, a.BuildOutline},
		{publishflow.ActivityPromote, a.Promote},
		{publishflow.ActivityRefreshCache, a.RefreshCache},
		{publishflow.ActivityRelease, a.Release},
	} {
		r.RegisterActivityWithOptions(e.fn, activity.RegisterOptions{Name: e.name})
	}
}

// registerPublishEventWorkflow registers the detached publish workflow every flow
// hands its events to. A child workflow runs on its parent's queue, so every queue
// that hosts flows registers it; its Kafka activity runs on the publish queue
// (eventflow.SetPublishActivityQueue), served by the publish worker.
func registerPublishEventWorkflow(r interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}) {
	r.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
}

// registerCourseFlows puts the course service's request-driven workflows and their
// activities (HTTP clients of the course internal API) on a worker.
func registerCourseFlows(r interface {
	coursewf.Registry
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}, a *activities.Course) {
	coursewf.Register(r)
	registerPublishEventWorkflow(r)
	for _, e := range []struct {
		name string
		fn   any
	}{
		{courseflow.ActivityEnroll, a.Enroll},
		{courseflow.ActivityWithdraw, a.Withdraw},
		{courseflow.ActivityCompleteCourse, a.CompleteCourse},
		{courseflow.ActivityRecheck, a.Recheck},
		{courseflow.ActivityArchiveCourse, a.ArchiveCourse},
		{courseflow.ActivityWithdrawBatch, a.WithdrawBatch},
		{courseflow.ActivityDeleteEnrollments, a.DeleteEnrollments},
		{courseflow.ActivityDeleteCourse, a.DeleteCourse},
		{courseflow.ActivityDeleteFiles, a.DeleteFiles},
		{courseflow.ActivityEndLifecycle, a.EndLifecycle},
		{courseflow.ActivityUnarchiveCourse, a.UnarchiveCourse},
		{courseflow.ActivityDeleteCategory, a.DeleteCategory},
	} {
		r.RegisterActivityWithOptions(e.fn, activity.RegisterOptions{Name: e.name})
	}
}

// registerIdentityFlows puts the identity service's workflows and their activities
// (HTTP clients of the identity internal API) on a worker.
func registerIdentityFlows(r interface {
	identitywf.Registry
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}, a *activities.Identity, course *activities.Course, parker *identitywf.Parker) {
	identitywf.Register(r)
	registerPublishEventWorkflow(r)
	// The course steps of a role change run on this queue too.
	r.RegisterActivityWithOptions(course.WithdrawStudent, activity.RegisterOptions{Name: courseflow.ActivityWithdrawStudent})
	r.RegisterActivityWithOptions(course.ClaimInstructorArchives, activity.RegisterOptions{Name: courseflow.ActivityClaimInstructorArchives})
	r.RegisterActivityWithOptions(course.UnarchiveDemoted, activity.RegisterOptions{Name: courseflow.ActivityUnarchiveDemoted})
	r.RegisterActivityWithOptions(course.RecordRoleChange, activity.RegisterOptions{Name: courseflow.ActivityRecordRoleChange})
	// A course side that waited an hour for held courses parks itself here.
	r.RegisterActivityWithOptions(parker.Park, activity.RegisterOptions{Name: identitywf.ActivityParkCourseSteps})
	for _, e := range []struct {
		name string
		fn   any
	}{
		{identityflow.ActivityActivateUser, a.ActivateUser},
		{identityflow.ActivityChangeRole, a.ChangeRole},
	} {
		r.RegisterActivityWithOptions(e.fn, activity.RegisterOptions{Name: e.name})
	}
}

// registerPublisher puts the Kafka publish activity on the publish worker. It is
// the only thing that worker runs.
func registerPublisher(r interface {
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}, ev *eventflow.Activities) {
	r.RegisterActivityWithOptions(ev.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
}

// temporalState is the connected client, once the workers have started on it. It
// backs the non-fatal "temporal" readiness check.
type temporalState struct {
	mu sync.RWMutex
	c  temporalclient.Client
}

func (s *temporalState) set(c temporalclient.Client) { s.mu.Lock(); s.c = c; s.mu.Unlock() }

func (s *temporalState) check(ctx context.Context) error {
	s.mu.RLock()
	c := s.c
	s.mu.RUnlock()
	if c == nil {
		return errors.New("temporal workers not started")
	}
	_, err := c.CheckHealth(ctx, &temporalclient.CheckHealthRequest{})
	return err
}

// workerStopTimeout is how long a worker's Stop waits for its running
// activities to finish before it abandons them (Temporal retries an abandoned
// attempt elsewhere). The four workers stop in parallel, so the whole drain
// fits in libs/runtime's 25 s shutdown budget (and compose's 30 s
// stop_grace_period); the SDK default of 0 abandons every activity at once.
const workerStopTimeout = 20 * time.Second

// workerOptions are every worker's options: its activity concurrency cap and
// workerStopTimeout.
func workerOptions(maxActivities int) temporalworker.Options {
	return temporalworker.Options{MaxConcurrentActivityExecutionSize: maxActivities, WorkerStopTimeout: workerStopTimeout}
}

// stopper is what stopAll needs of a worker.
type stopper interface{ Stop() }

// stopAll stops the workers in parallel and returns when all have stopped, so
// the drains overlap instead of adding up (4 x workerStopTimeout).
func stopAll(ws ...stopper) {
	var wg sync.WaitGroup
	for _, w := range ws {
		wg.Go(w.Stop)
	}
	wg.Wait()
}

// runTemporal runs the four Temporal workers until ctx is cancelled: the publish
// flow on cfg.Temporal.PublishFlowTaskQueue, the course flows on
// cfg.Temporal.CourseTaskQueue, the identity flows on cfg.Temporal.IdentityTaskQueue
// and the Kafka publish activity on cfg.Temporal.PublishTaskQueue, each with its
// own concurrency cap. It builds a
// fresh client and workers on every attempt and retries with capped exponential
// backoff (Start can fail on Temporal being reachable before its namespace
// exists). It returns an error only for a configuration that can never work.
func runTemporal(ctx context.Context, logger *slog.Logger, cfg *config.Config, ts *temporalState, acts *activities.Publish, courseActs *activities.Course, identityActs *activities.Identity, statsActs *activities.Stats, parker *identitywf.Parker, ev *eventflow.Activities) error {
	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		tc, err := libtemporal.Connect(cfg)
		if err != nil {
			return fmt.Errorf("build temporal client: %w", err)
		}
		flows := temporalworker.New(tc, cfg.Temporal.PublishFlowTaskQueue, workerOptions(cfg.Temporal.MaxConcurrentActivities))
		registerPublishFlow(flows, acts, courseActs)
		courseFlows := temporalworker.New(tc, cfg.Temporal.CourseTaskQueue, workerOptions(cfg.Temporal.MaxConcurrentActivities))
		registerCourseFlows(courseFlows, courseActs)
		registerStats(courseFlows, statsActs)
		identityFlows := temporalworker.New(tc, cfg.Temporal.IdentityTaskQueue, workerOptions(cfg.Temporal.MaxConcurrentActivities))
		identitywf.CourseTaskQueue = cfg.Temporal.CourseTaskQueue
		registerIdentityFlows(identityFlows, identityActs, courseActs, parker)
		publisher := temporalworker.New(tc, cfg.Temporal.PublishTaskQueue, workerOptions(cfg.Temporal.PublishMaxConcurrentActivities))
		registerPublisher(publisher, ev)

		err = flows.Start()
		if err == nil {
			if err = courseFlows.Start(); err != nil {
				flows.Stop()
			} else if err = identityFlows.Start(); err != nil {
				stopAll(courseFlows, flows)
			} else if err = publisher.Start(); err != nil {
				stopAll(identityFlows, courseFlows, flows)
			}
		}
		if err != nil {
			tc.Close()
			logger.Error("temporal workers failed to start, will retry", slog.Any("error", err), slog.Duration("retry_in", backoff))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}
		ts.set(tc)
		go keepSchedule(ctx, tc, cfg.Temporal.CourseTaskQueue, logger)
		logger.Info("temporal workers started",
			slog.String("publish_flow_queue", cfg.Temporal.PublishFlowTaskQueue), slog.String("course_flow_queue", cfg.Temporal.CourseTaskQueue),
			slog.String("identity_flow_queue", cfg.Temporal.IdentityTaskQueue), slog.String("publish_queue", cfg.Temporal.PublishTaskQueue))
		<-ctx.Done()
		stopAll(publisher, identityFlows, courseFlows, flows)
		ts.set(nil)
		tc.Close()
		return nil
	}
}

// registerStats puts the stats check and its steps on the course-flow worker.
func registerStats(r interface {
	statswf.Registry
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}, a *activities.Stats) {
	statswf.Register(r)
	for _, e := range []struct {
		name string
		fn   any
	}{
		{statsflow.ActivityAnalyticsCoursePage, a.AnalyticsCoursePage},
		{statsflow.ActivityAnalyticsCourseCounts, a.AnalyticsCourseCounts},
		{statsflow.ActivityAnalyticsRows, a.AnalyticsRows},
		{statsflow.ActivityAnalyticsDelete, a.AnalyticsDelete},
		{statsflow.ActivityAnalyticsUsers, a.AnalyticsUsers},
		{statsflow.ActivityCourseIDs, a.CourseIDs},
		{statsflow.ActivityCourseCounts, a.CourseCounts},
		{statsflow.ActivityCourseRepair, a.CourseRepair},
		{statsflow.ActivityCourseDirectory, a.CourseDirectory},
		{statsflow.ActivityIdentityUsers, a.IdentityUsers},
		{statsflow.ActivityIdentityDigests, a.IdentityDigests},
		{statsflow.ActivityIdentityResend, a.IdentityResend},
		{statsflow.ActivityRecipients, a.Recipients},
	} {
		r.RegisterActivityWithOptions(e.fn, activity.RegisterOptions{Name: e.name})
	}
}

// StatsRunTimeout bounds one run of the stats check: with overlap SKIP, a run
// stuck on a step (a publish retries without limit) would otherwise make every
// later run skip.
const StatsRunTimeout = 2 * time.Hour

// keepSchedule makes sure the schedule exists, retrying with backoff (1 s
// doubling to 5 minutes) until it does or ctx ends.
func keepSchedule(ctx context.Context, tc temporalclient.Client, queue string, logger *slog.Logger) {
	backoff := time.Second
	for {
		err := ensureSchedule(ctx, tc, queue)
		if err == nil {
			return
		}
		logger.Error("stats check schedule not created or updated; retrying", slog.Any("error", err), slog.Duration("retry_in", backoff))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Minute)
	}
}

// scheduleOptions is the stats check's schedule: 07:00 and 19:00
// Asia/Karachi, a run still going makes the next skip, an hour to catch up a
// missed run, each run bounded by StatsRunTimeout.
func scheduleOptions(queue string) temporalclient.ScheduleOptions {
	return temporalclient.ScheduleOptions{
		ID: statsflow.ScheduleID,
		Spec: temporalclient.ScheduleSpec{
			CronExpressions: []string{statsflow.ScheduleCron},
			TimeZoneName:    statsflow.ScheduleZone,
		},
		Action: &temporalclient.ScheduleWorkflowAction{
			ID: "stats-check", Workflow: statsflow.WorkflowName, TaskQueue: queue, WorkflowRunTimeout: StatsRunTimeout,
		},
		Overlap:       enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		CatchupWindow: time.Hour,
	}
}

// ensureSchedule creates the schedule, or, when it exists, rewrites its spec,
// action and policies to the current ones (a changed cron, zone, queue or
// timeout takes effect on the next start).
func ensureSchedule(ctx context.Context, tc temporalclient.Client, queue string) error {
	o := scheduleOptions(queue)
	_, err := tc.ScheduleClient().Create(ctx, o)
	if !errors.Is(err, temporal.ErrScheduleAlreadyRunning) {
		return err
	}
	return tc.ScheduleClient().GetHandle(ctx, statsflow.ScheduleID).Update(ctx, temporalclient.ScheduleUpdateOptions{
		DoUpdate: func(in temporalclient.ScheduleUpdateInput) (*temporalclient.ScheduleUpdate, error) {
			sc := in.Description.Schedule
			sc.Spec = &o.Spec
			sc.Action = o.Action
			if sc.Policy == nil {
				sc.Policy = &temporalclient.SchedulePolicies{}
			}
			sc.Policy.Overlap = o.Overlap
			sc.Policy.CatchupWindow = o.CatchupWindow
			return &temporalclient.ScheduleUpdate{Schedule: &sc}, nil
		},
	})
}
