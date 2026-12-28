// Package jobs holds notification-worker's scheduled job: deliveries are
// deleted 30 days after they were created, whatever their status.
package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"

	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"
)

// TypePruneDeliveries is the delivery retention job.
const TypePruneDeliveries = "notification:prune_deliveries"

const pruneBatch = 5000

// Build returns notification-worker's scheduled jobs.
func Build(cfg *config.Config, svc *deliverysvc.Service) ([]libjobs.Job, error) {
	spec, err := config.CronSpec(cfg.Jobs.PruneInterval)
	if err != nil {
		return nil, fmt.Errorf("prune interval: %w", err)
	}
	return []libjobs.Job{{Name: TypePruneDeliveries, Spec: spec, Timeout: 5 * time.Minute, Run: func(ctx context.Context) error {
		total := int64(0)
		for {
			n, err := svc.Prune(ctx, pruneBatch)
			if err != nil {
				return err
			}
			total += n
			if n < pruneBatch {
				break
			}
		}
		if total > 0 {
			slog.InfoContext(ctx, "notification deliveries pruned", slog.Int64("count", total))
		}
		return nil
	}}}, nil
}
