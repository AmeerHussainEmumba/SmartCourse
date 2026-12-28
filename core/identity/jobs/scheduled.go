// Package jobs holds identity-worker's scheduled jobs: removing signups whose
// link expired, restarting stuck activations, and pruning ended sessions and
// old reset links (Scheduled), and deleting archived link mails
// (SweepArchivedLinks). The link mail is jobs/linkmail.
package jobs

import (
	"context"
	"fmt"
	"log/slog"

	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	libjobs "github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/prometheus/client_golang/prometheus"
)

// batch bounds one tick of a job, so a backlog after an outage is worked off
// over several ticks instead of one long transaction.
const batch = 500

// Scheduled returns identity-worker's scheduled jobs:
//   - identity:cleanup-signups deletes pending users whose link is more than 1
//     day old (a resend pushes the delete back);
//   - identity:restart-activations starts activation again for users who
//     clicked the link but are still pending, and sets stuck (the
//     identity_pending_users_stale gauge; nil when metrics are off) to how many
//     it found past domain.ActivationRestartGrace, at most one batch. A failed
//     read leaves the last value;
//   - identity:prune-sessions deletes ended sessions;
//   - identity:prune-reset-links deletes reset links past their lifetime.
//
// The activation restart reaches Temporal; an outage fails that tick only.
func Scheduled(users *usersvc.Service, sessions *sessionsvc.Service, cfg *config.Config, stuck prometheus.Gauge) ([]libjobs.Job, error) {
	every, err := config.CronSpec(cfg.Jobs.PendingUsersInterval)
	if err != nil {
		return nil, fmt.Errorf("identity jobs interval: %w", err)
	}
	prune, err := config.CronSpec(cfg.Jobs.PruneInterval)
	if err != nil {
		return nil, fmt.Errorf("identity prune interval: %w", err)
	}
	job := func(name, spec string, run func(ctx context.Context) (int64, error)) libjobs.Job {
		return libjobs.Job{Name: name, Spec: spec, Timeout: libjobs.EveryMinuteTimeout, Run: func(ctx context.Context) error {
			n, err := run(ctx)
			if n > 0 {
				slog.InfoContext(ctx, "identity job", slog.String("job", name), slog.Int64("rows", n))
			}
			return err
		}}
	}
	return []libjobs.Job{
		job("identity:cleanup-signups", every, func(ctx context.Context) (int64, error) { return users.CleanupExpiredSignups(ctx, batch) }),
		job("identity:restart-activations", every, func(ctx context.Context) (int64, error) {
			n, err := users.RestartStuckActivations(ctx, batch)
			if stuck != nil && (err == nil || n > 0) {
				stuck.Set(float64(n))
			}
			return int64(n), err
		}),
		job("identity:prune-sessions", prune, func(ctx context.Context) (int64, error) { return sessions.PruneExpired(ctx, batch) }),
		job("identity:prune-reset-links", prune, func(ctx context.Context) (int64, error) { return users.PruneResetLinks(ctx) }),
	}, nil
}
