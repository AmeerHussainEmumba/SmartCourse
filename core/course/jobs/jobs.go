// Package jobs holds course-worker's scheduled jobs. Redesign PR 3 keeps the
// housekeeping (flow_results and Idempotency-Key pruning); the publish
// release, the archive and delete restarts and the unused-file cleanup come
// with their workflows (PRs 4 and 6).
package jobs

import (
	"fmt"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// Build returns course-worker's scheduled jobs from cfg.
func Build(db *gorm.DB, cfg *config.Config) ([]libjobs.Job, error) {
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
	return []libjobs.Job{flows, libjobs.PruneIdempotencyKeys(db, idem)}, nil
}
