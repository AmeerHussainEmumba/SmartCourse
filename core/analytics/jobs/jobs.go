// Package jobs holds analytics-worker's scheduled job: course tombstones are
// pruned 90 days after the deletion (the replay window).
package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"gorm.io/gorm"

	mirrorrepo "github.com/AmeerHussainEmumba/SmartCourse/core/analytics/repository/mirror"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
)

// TypePruneTombstones is the tombstone prune.
const TypePruneTombstones = "analytics:prune_tombstones"

// TombstoneAge is how long a deleted course's row is kept.
const TombstoneAge = 90 * 24 * time.Hour

// Build returns analytics-worker's scheduled jobs.
func Build(db *gorm.DB, cfg *config.Config) ([]libjobs.Job, error) {
	spec, err := config.CronSpec(cfg.Jobs.PruneInterval)
	if err != nil {
		return nil, fmt.Errorf("prune interval: %w", err)
	}
	return []libjobs.Job{{Name: TypePruneTombstones, Spec: spec, Timeout: time.Minute, Run: func(ctx context.Context) error {
		n, err := mirrorrepo.New(db).PruneTombstones(ctx, TombstoneAge)
		if n > 0 {
			slog.InfoContext(ctx, "course tombstones pruned", slog.Int64("count", n))
		}
		return err
	}}}, nil
}
