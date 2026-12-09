package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/course"
	"github.com/AmeerHussainEmumba/SmartCourse/services/course/enrollment"
)

// asynqNamespace prefixes every Asynq queue this worker uses (course:critical,
// course:default, course:low). Workers of different services share one Redis database
// and the same logical queue names; without the prefix they consume and archive
// each other's tasks ("handler not found"). Servers, scheduler, client and
// queue gauges must all use it.
const asynqNamespace = "course"

// Task types of the three course-specific jobs, also their scheduler entry names:
// the same string on every replica (the housekeeping names are in libs/jobs).
const (
	TypeReconcileStalePublishes = "maintenance:reconcile-stale-publishes"
	TypeEnrollmentCounts        = "maintenance:enrollment-counts"
	TypeRepairDerived           = "maintenance:repair-derived-data"
)

// queueGaugeInterval is how often the Asynq queue gauges read Redis.
const queueGaugeInterval = 15 * time.Second

// publishReconciler is course.Service's stale-publish reconciliation.
type publishReconciler interface {
	ReconcileStalePublishes(ctx context.Context) (course.ReconcileResult, error)
}

// reconcileStalePublishes releases `publishing` versions whose workflow is gone
// (ADR-0028). It talks to Temporal, so a Temporal outage fails the tick and
// Asynq retries it; the next tick tries again regardless.
func reconcileStalePublishes(svc publishReconciler, spec string) jobs.Job {
	return jobs.Job{Name: TypeReconcileStalePublishes, Spec: spec, Timeout: jobs.EveryMinuteTimeout, Run: func(ctx context.Context) error {
		res, err := svc.ReconcileStalePublishes(ctx)
		if res.Checked > 0 || err != nil {
			slog.Info("stale publishes reconciled",
				slog.Int("checked", res.Checked), slog.Int("released", res.Released), slog.Int("running", res.Running),
				slog.Int("lost", res.Lost), slog.Int("errors", res.Errors))
		}
		return err
	}}
}

// derivedRepairer is course.Service's search-index and cache repair.
type derivedRepairer interface {
	RepairDerivedData(ctx context.Context) (course.RepairResult, error)
}

// courseJobs is what buildJobs needs from the course service.
type courseJobs interface {
	publishReconciler
	derivedRepairer
}

// repairDerivedData re-derives course_search_index rows and the Redis
// course-detail entries that drifted from Postgres (ADR-0025). A run that
// finds the advisory lock taken by another replica does nothing and is not an
// error. Counts per kind are logged only when something was checked and
// changed, or failed; there is no counter metric (see the course README).
func repairDerivedData(svc derivedRepairer, spec string) jobs.Job {
	return jobs.Job{Name: TypeRepairDerived, Spec: spec, Timeout: jobs.HourlyTimeout, Run: func(ctx context.Context) error {
		res, err := svc.RepairDerivedData(ctx)
		if res.Skipped {
			slog.Debug("derived-data repair skipped: another run holds the lock")
			return nil
		}
		if res.Repaired() > 0 || res.Errors > 0 || err != nil {
			slog.Info("derived data repaired",
				slog.Int("index_added", res.IndexAdded), slog.Int("index_rewritten", res.IndexRewritten), slog.Int("index_removed", res.IndexRemoved),
				slog.Int("cache_checked", res.CacheChecked), slog.Int("cache_rewritten", res.CacheRewritten), slog.Int("cache_evicted", res.CacheEvicted),
				slog.Int("errors", res.Errors))
		}
		return err
	}}
}

// reconcileEnrollmentCounts repairs courses.enrollment_count drift.
func reconcileEnrollmentCounts(db *gorm.DB, spec string) jobs.Job {
	return jobs.Job{Name: TypeEnrollmentCounts, Spec: spec, Timeout: jobs.HourlyTimeout, Run: func(ctx context.Context) error {
		res, err := enrollment.ReconcileEnrollmentCounts(ctx, db)
		for _, d := range res.Repaired {
			slog.Warn("enrollment_count drift repaired",
				slog.String("course_id", d.CourseID.String()), slog.Int("stored", d.Stored), slog.Int("actual", d.Actual))
		}
		return err
	}}
}

// flowResultsRetention is how long a workflow activity's stored result is kept
// (eventflow.Run). It must exceed the Temporal namespace's workflow retention and
// the longest time a workflow can keep retrying an activity, or a retry arriving
// after the prune would run its step a second time.
const flowResultsRetention = 7 * 24 * time.Hour

// buildJobs assembles the course service's scheduled jobs from cfg:
//
//   - stale-publish reconciliation (JOBS_RECONCILE_PUBLISHES_INTERVAL, 1 m);
//   - enrollment-count reconciliation (JOBS_ENROLLMENT_COUNT_INTERVAL);
//   - search-index and cache repair (JOBS_REPAIR_DERIVED_INTERVAL, 15 m);
//   - idempotency-key pruning (JOBS_IDEMPOTENCY_PRUNE_INTERVAL);
//   - processed_events pruning (JOBS_OUTBOX_PRUNE_INTERVAL, the shared prune
//     interval), with processedRetention;
//   - flow_results pruning, on the same interval, with flowResultsRetention.
//
// db must be the svc_course connection: every prune acts on the course schema.
func buildJobs(db *gorm.DB, cfg *config.Config, svc courseJobs) ([]jobs.Job, error) {
	j := cfg.Jobs
	specs := map[string]string{}
	for name, interval := range map[string]time.Duration{
		"publishes": j.ReconcilePublishesInterval, "enrollments": j.EnrollmentCountInterval, "repair": j.RepairDerivedInterval,
		"idempotency": j.IdempotencyPruneInterval, "outbox": j.OutboxPruneInterval,
	} {
		s, err := config.CronSpec(interval)
		if err != nil {
			return nil, fmt.Errorf("%s job interval: %w", name, err)
		}
		specs[name] = s
	}
	pruneProcessed, err := jobs.PruneProcessedEvents(db, j.ProcessedEventsRetention, specs["outbox"])
	if err != nil {
		return nil, err
	}
	pruneFlows, err := jobs.PruneFlowResults(db, flowResultsRetention, specs["outbox"])
	if err != nil {
		return nil, err
	}
	return []jobs.Job{
		reconcileStalePublishes(svc, specs["publishes"]),
		reconcileEnrollmentCounts(db, specs["enrollments"]),
		repairDerivedData(svc, specs["repair"]),
		jobs.PruneIdempotencyKeys(db, specs["idempotency"]),
		pruneProcessed,
		pruneFlows,
	}, nil
}

// buildAsynq builds the Asynq side: one pool on the low queue (the maintenance
// queue, RFC §6.7, where libs/jobs installs every job) sized by
// ASYNQ_LOW_CONCURRENCY, and the scheduler that enqueues js on their ticks.
// Nothing is started here.
func buildAsynq(cfg *config.Config, logger *slog.Logger, js []jobs.Job, park func(context.Context, asynqx.FailedTask) error) (*asynqx.Servers, *asynqx.Scheduler, error) {
	redis := asynqx.RedisClient(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	a := cfg.Asynq
	servers, err := asynqx.NewServers(asynqx.ServersConfig{
		Redis:           redis,
		Namespace:       asynqNamespace,
		Pools:           map[string]int{asynqx.QueueLow: a.LowConcurrency},
		ShutdownTimeout: a.ShutdownTimeout,
		Backoff:         asynqx.BackoffConfig{Base: a.BackoffBase, Max: a.BackoffMax, Jitter: asynqx.DefaultBackoff.Jitter},
		OnExhausted:     asynqx.ExhaustedHandler(logger, park),
		Logger:          logger,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("build asynq servers: %w", err)
	}
	scheduler, err := asynqx.NewScheduler(asynqx.SchedulerConfig{Redis: redis, Namespace: asynqNamespace, Logger: logger})
	if err != nil {
		return nil, nil, fmt.Errorf("build scheduler: %w", err)
	}
	if err := jobs.Register(scheduler, servers, a.MaxRetry, js...); err != nil {
		scheduler.Shutdown()
		return nil, nil, err
	}
	return servers, scheduler, nil
}

// runJobs starts the pool and the scheduler and runs until ctx is cancelled,
// then stops the scheduler first (no new ticks) and drains the pool. Start does
// not fail while Redis is down: Asynq logs and keeps trying, and the pool and
// the scheduler pick up when it returns. With metrics on it also exports the
// Asynq queue gauges.
func runJobs(ctx context.Context, logger *slog.Logger, cfg *config.Config, servers *asynqx.Servers, scheduler *asynqx.Scheduler, scheduled int, m *telemetry.Metrics) error {
	if m != nil {
		inspector := asynqx.NewInspector(asynqx.RedisClient(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB), asynqx.WithNamespace(asynqNamespace))
		stop := telemetry.StartPoller(ctx, queueGaugeInterval, inspector.Gauges(m))
		defer func() {
			stop()
			_ = inspector.Close()
		}()
	}
	if err := servers.Start(); err != nil {
		scheduler.Shutdown()
		return fmt.Errorf("asynq servers failed to start: %w", err)
	}
	if err := scheduler.Start(); err != nil {
		servers.Shutdown()
		scheduler.Shutdown()
		return fmt.Errorf("scheduler failed to start: %w", err)
	}
	logger.Info("asynq started", slog.Any("queues", servers.Queues()), slog.Int("scheduled_jobs", scheduled))
	<-ctx.Done()
	scheduler.Shutdown()
	servers.Shutdown()
	logger.Info("asynq stopped")
	return nil
}
