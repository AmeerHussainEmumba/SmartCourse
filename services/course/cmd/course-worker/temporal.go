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
	temporalworker "go.temporal.io/sdk/worker"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/activities"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/assets"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/certificate"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/publishflow"
)

// activityRegistry is the part of a Temporal worker that registers activities.
type activityRegistry interface {
	RegisterActivityWithOptions(a any, options activity.RegisterOptions)
}

// flowRegistry is what registerPublishFlow needs of a Temporal worker.
type flowRegistry interface {
	publishflow.Registry
	courseflow.Registry
	activityRegistry
}

// registerPublishFlow puts the publish workflow and all of its activities on one
// worker: they share a task queue, so one worker must answer to both.
func registerPublishFlow(r flowRegistry, a *activities.Activities, ev *eventflow.Activities) {
	publishflow.Register(r)
	courseflow.Register(r)
	registerActivities(r, a)
	eventflow.Register(r, ev)
}

// registerActivities registers every publish activity under the NAME the
// contract gives it (publishflow/contract.go), not under the Go method name:
// the workflow calls them by those strings, so a renamed method must
// not silently change what answers to them. The table lists the contract's
// names in the order of publishflow.ActivityNames; a test keeps the two in step.
func registerActivities(r activityRegistry, a *activities.Activities) {
	for _, e := range []struct {
		name string
		fn   any
	}{
		{publishflow.ActivityValidateMetadata, a.ValidateMetadata},
		{publishflow.ActivityVerifyAssets, a.VerifyAssets},
		{publishflow.ActivityComputeMetadata, a.ComputeMetadata},
		{publishflow.ActivityBuildOutline, a.BuildOutline},
		{publishflow.ActivityIndexSearch, a.IndexSearch},
		{publishflow.ActivityWarmCache, a.WarmCache},
		{publishflow.ActivityPromoteAndPublish, a.PromoteAndPublish},
		{publishflow.ActivityMarkPublishFailed, a.MarkPublishFailed},
		{publishflow.ActivityCleanupFailedPublish, a.CleanupFailedPublish},
		{publishflow.ActivityReleaseStalePublish, a.ReleaseStalePublish},
		{courseflow.ActivityEnroll, a.Enroll},
		{courseflow.ActivityWithdraw, a.Withdraw},
		{courseflow.ActivityCompleteLesson, a.CompleteLesson},
		{courseflow.ActivityArchiveCourse, a.ArchiveCourse},
		{courseflow.ActivityIssueCertificate, a.IssueCertificate},
	} {
		r.RegisterActivityWithOptions(e.fn, activity.RegisterOptions{Name: e.name})
	}
}

// newCourseService builds the course service the Temporal activities and the
// stale-publish job use, with object storage attached the way course-api does
// it. Without a store, VerifyAssets fails every publish whose lessons reference
// an asset (fail closed), so a MinIO misconfiguration is logged loudly here but
// never takes the relay down.
func newCourseService(deps *infra.Dependencies, cfg *config.Config, tc temporalclient.Client) *course.Service {
	svc := course.NewService(course.NewRepository(deps.DB), deps.RDB, tc, cfg.Temporal.CourseTaskQueue)
	if store, err := assets.New(cfg.MinIO); err != nil {
		slog.Error("asset storage unavailable; publishes whose lessons reference assets will fail VerifyAssets", slog.Any("error", err))
	} else {
		svc.WithAssetStore(store)
	}
	return svc
}

// temporalState is the connected client, once the worker has started on it. It
// backs the non-fatal "temporal" readiness check: the process is up and serving
// when Temporal is down, it only cannot run workflows yet.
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
		return errors.New("temporal worker not started")
	}
	_, err := c.CheckHealth(ctx, &temporalclient.CheckHealthRequest{})
	return err
}

// runTemporal runs the Temporal worker until ctx is cancelled: the publish
// workflow (publishflow) and every activity it calls, both on
// cfg.Temporal.CourseTaskQueue. It builds a fresh client
// and worker on every attempt and retries with capped exponential backoff
// rather than giving up after one failure: Start can fail not only on local
// misconfiguration but on Temporal being reachable yet its namespace not
// existing yet (temporalio/auto-setup takes real time to create it while the
// stack comes up). A client/worker pair that has already failed to start can
// keep reporting the same stale "connection refused" for minutes after the
// server is back, so every retry is a genuine new dial.
//
// It returns an error only for a configuration that can never work (a bad
// HostPort or Namespace string, what the old worker exited on). It is
// registered as a critical component for that reason: a permanent
// misconfiguration must not leave publishing silently dead behind a healthy
// readiness probe.
func runTemporal(ctx context.Context, logger *slog.Logger, deps *infra.Dependencies, cfg *config.Config, ts *temporalState, ev *eventflow.Activities) error {
	backoff := time.Second
	const maxBackoff = 30 * time.Second
	for {
		tc, err := libtemporal.Connect(cfg)
		if err != nil {
			return fmt.Errorf("build temporal client: %w", err)
		}
		w := temporalworker.New(tc, cfg.Temporal.CourseTaskQueue, temporalworker.Options{MaxConcurrentActivityExecutionSize: cfg.Temporal.MaxConcurrentActivities})
		registerPublishFlow(w, activities.NewActivities(newCourseService(deps, cfg, tc)).
			WithEnrollment(enrollment.NewService(enrollment.NewRepository(deps.DB))).
			WithProgress(progress.NewService(progress.NewRepository(deps.DB))).
			WithCertificates(certificate.NewService(certificate.NewRepository(deps.DB))), ev)

		if err := w.Start(); err != nil {
			tc.Close()
			logger.Error("temporal worker failed to start, will retry", slog.Any("error", err), slog.Duration("retry_in", backoff))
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
		logger.Info("temporal worker started", slog.String("task_queue", cfg.Temporal.CourseTaskQueue))
		<-ctx.Done()
		w.Stop()
		ts.set(nil)
		tc.Close()
		return nil
	}
}
