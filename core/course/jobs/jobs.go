// Package jobs defines course's scheduled jobs: stale-publish reconciliation,
// enrollment-count reconciliation, search-index and cache repair, and the
// shared prune jobs from libs/jobs. course-worker schedules them on Asynq.
package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"gorm.io/gorm"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// Task types of the three course-specific jobs, also their scheduler entry names:
// the same string on every replica (the housekeeping names are in libs/jobs).
const (
	TypeReconcileStalePublishes = "maintenance:reconcile-stale-publishes"
	TypeEnrollmentCounts        = "maintenance:enrollment-counts"
	TypeRepairDerived           = "maintenance:repair-derived-data"
)

// publishReconciler is course.Service's stale-publish reconciliation.
type publishReconciler interface {
	ReconcileStalePublishes(ctx context.Context) (coursesvc.ReconcileResult, error)
}

// reconcileStalePublishes releases `publishing` versions whose workflow is gone
// (ADR-0028). It talks to Temporal, so a Temporal outage fails the tick and
// Asynq retries it; the next tick tries again regardless.
func reconcileStalePublishes(svc publishReconciler, spec string) libjobs.Job {
	return libjobs.Job{Name: TypeReconcileStalePublishes, Spec: spec, Timeout: libjobs.EveryMinuteTimeout, Run: func(ctx context.Context) error {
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
	RepairDerivedData(ctx context.Context) (coursesvc.RepairResult, error)
}

// CourseJobs is what Build needs from the course service.
type CourseJobs interface {
	publishReconciler
	derivedRepairer
}

// repairDerivedData re-derives course_search_index rows and the Redis
// course-detail entries that drifted from Postgres (ADR-0025). A run that
// finds the advisory lock taken by another replica does nothing and is not an
// error. Counts per kind are logged only when something was checked and
// changed, or failed; there is no counter metric (see the course README).
func repairDerivedData(svc derivedRepairer, spec string) libjobs.Job {
	return libjobs.Job{Name: TypeRepairDerived, Spec: spec, Timeout: libjobs.HourlyTimeout, Run: func(ctx context.Context) error {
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
func reconcileEnrollmentCounts(db *gorm.DB, spec string) libjobs.Job {
	return libjobs.Job{Name: TypeEnrollmentCounts, Spec: spec, Timeout: libjobs.HourlyTimeout, Run: func(ctx context.Context) error {
		res, err := enrollmentsvc.ReconcileEnrollmentCounts(ctx, db)
		for _, d := range res.Repaired {
			slog.Warn("enrollment_count drift repaired",
				slog.String("course_id", d.CourseID.String()), slog.Int("stored", d.Stored), slog.Int("actual", d.Actual))
		}
		return err
	}}
}

// Build assembles the course service's scheduled jobs from cfg:
//
//   - stale-publish reconciliation (JOBS_RECONCILE_PUBLISHES_INTERVAL, 1 m);
//   - enrollment-count reconciliation (JOBS_ENROLLMENT_COUNT_INTERVAL);
//   - search-index and cache repair (JOBS_REPAIR_DERIVED_INTERVAL, 15 m);
//   - idempotency-key pruning (JOBS_IDEMPOTENCY_PRUNE_INTERVAL);
//   - processed_events pruning (JOBS_PRUNE_INTERVAL, the shared prune
//     interval), with processedRetention;
//   - flow_results pruning, on the same interval, with FLOW_RESULTS_RETENTION (it must exceed the Temporal namespace's workflow retention, or a retry arriving after the prune would run its step a second time).
//
// db must be the svc_course connection: every prune acts on the course schema.
func Build(db *gorm.DB, cfg *config.Config, svc CourseJobs) ([]libjobs.Job, error) {
	j := cfg.Jobs
	specs := map[string]string{}
	for name, interval := range map[string]time.Duration{
		"publishes": j.ReconcilePublishesInterval, "enrollments": j.EnrollmentCountInterval, "repair": j.RepairDerivedInterval,
		"idempotency": j.IdempotencyPruneInterval, "prune": j.PruneInterval,
	} {
		s, err := config.CronSpec(interval)
		if err != nil {
			return nil, fmt.Errorf("%s job interval: %w", name, err)
		}
		specs[name] = s
	}
	pruneProcessed, err := libjobs.PruneProcessedEvents(db, j.ProcessedEventsRetention, specs["prune"])
	if err != nil {
		return nil, err
	}
	pruneFlows, err := libjobs.PruneFlowResults(db, j.FlowResultsRetention, specs["prune"])
	if err != nil {
		return nil, err
	}
	return []libjobs.Job{
		reconcileStalePublishes(svc, specs["publishes"]),
		reconcileEnrollmentCounts(db, specs["enrollments"]),
		repairDerivedData(svc, specs["repair"]),
		libjobs.PruneIdempotencyKeys(db, specs["idempotency"]),
		pruneProcessed,
		pruneFlows,
	}, nil
}
