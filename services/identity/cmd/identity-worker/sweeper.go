package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
)

// typeActivatePending is the Asynq task type and scheduler entry of the sweeper.
const typeActivatePending = "identity:activate-pending-users"

// sweepBatch bounds how many pending users one tick starts, so a long outage does
// not turn the first tick after it into a burst of thousands of workflow starts.
// The next tick takes the next batch.
const sweepBatch = 200

// pendingUsersJob is the sweeper: every JOBS_PENDING_USERS_INTERVAL it starts the
// activation workflow for each user that has been pending longer than
// PENDING_USER_GRACE (ADR-0038 (b)). The API saves a user as pending and then
// starts the workflow; if the API died between the two, or Temporal was
// unreachable, nothing would activate that user, so this job does. The workflow id
// names the user, so starting it for a user whose workflow is still running
// attaches to it. setStale (may be nil) sets the identity_pending_users_stale gauge: the
// number of users found pending past the grace period on the latest tick.
func pendingUsersJob(svc *identity.Service, cfg *config.Config, setStale func(float64)) (jobs.Job, error) {
	spec, err := config.CronSpec(cfg.Jobs.PendingUsersInterval)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("pending-user sweeper interval: %w", err)
	}
	grace := cfg.Jobs.PendingUserGrace
	return jobs.Job{Name: typeActivatePending, Spec: spec, Timeout: jobs.EveryMinuteTimeout, Run: func(ctx context.Context) error {
		n, started, err := svc.ActivatePendingUsers(ctx, grace, sweepBatch)
		if setStale != nil {
			setStale(float64(n))
		}
		if started > 0 {
			slog.Info("pending users: activation started", slog.Int("started", started), slog.Int64("stale", n), slog.Duration("grace", grace))
		}
		return err
	}}, nil
}
