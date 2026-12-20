// Package jobs holds course-worker's scheduled jobs: housekeeping
// (flow_results and Idempotency-Key pruning), the stale-publish release, the
// restart of stopped archives and deletes, and the unused-file cleanup.
package jobs

import (
	"fmt"

	"gorm.io/gorm"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// Build returns course-worker's scheduled jobs from cfg.
// releaser starts ReleasePublishWorkflow (publish queue); lifecycle starts the
// archive and delete runs (course queue).
func Build(db *gorm.DB, cfg *config.Config, svc *coursesvc.Service, releaser, lifecycle eventflow.Starter) ([]libjobs.Job, error) {
	release, err := config.CronSpec(cfg.Jobs.ReconcilePublishesInterval)
	if err != nil {
		return nil, fmt.Errorf("stale-publish interval: %w", err)
	}
	prune, err := config.CronSpec(cfg.Jobs.PruneInterval)
	if err != nil {
		return nil, fmt.Errorf("prune interval: %w", err)
	}
	idem, err := config.CronSpec(cfg.Jobs.IdempotencyPruneInterval)
	if err != nil {
		return nil, fmt.Errorf("idempotency prune interval: %w", err)
	}
	flows, err := libjobs.PruneFlowResults(db, cfg.Jobs.FlowResultsRetention, prune)
	if err != nil {
		return nil, err
	}
	return []libjobs.Job{
		flows, libjobs.PruneIdempotencyKeys(db, idem),
		ReleaseStalePublishes(svc, releaser, release),
		RestartLifecycles(svc, lifecycle, release),
		CleanUnusedFiles(svc, prune),
	}, nil
}
