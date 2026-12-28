package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	temporalclient "go.temporal.io/sdk/client"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/clients/mail"
	identityjobs "github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	sessionsvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/session"
	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
)

// asynqNamespace prefixes every Asynq queue this worker uses (identity:critical,
// identity:default, identity:low). Workers of different services share one Redis database
// and the same logical queue names; without the prefix they consume and archive
// each other's tasks ("handler not found"). Servers, scheduler, client and
// queue gauges must all use it.
const asynqNamespace = "identity"

const (
	// queueGaugeInterval is how often the Asynq queue gauges read Redis.
	queueGaugeInterval = 15 * time.Second
)

// wire registers the worker's components and readiness checks. identity-worker
// runs no workflow and publishes no event (ADR-0039): the orchestrator hosts the
// identity workflows and owns the Kafka producer. What is left is the housekeeping
// jobs, the link mails and the pending-user sweeper (the activation restart).
func wire(p *runtime.Process) error {
	cfg := p.Config

	// Dead letters: an Asynq job that used its whole retry budget is parked in
	// MongoDB only when it is configured (ADR-0031); otherwise it is logged and
	// dropped, and the job recurs on its next scheduled run.
	var park func(context.Context, asynqx.FailedTask) error
	if cfg.Mongo.Configured() {
		mc := &mongoConn{cfg: cfg.Mongo}
		park = newParkSink(mc, p.Obs.Metrics).ParkJob
		p.Go("mongo", func(ctx context.Context) error { return mc.run(ctx, p.Logger) })
	} else {
		p.Logger.Warn("MONGO_URI is not set: dead-letter parking is disabled; a job that gives up is logged and dropped")
	}

	// identity-worker reaches Temporal only to restart a stuck activation, through
	// its own client: an outage fails that job's tick, never the process.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled()})
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return fmt.Errorf("build temporal client: %w", err)
	}
	p.OnShutdown("temporal-client", func(context.Context) error { tc.Close(); return nil })
	p.Ready("temporal", func(ctx context.Context) error {
		_, err := tc.CheckHealth(ctx, &temporalclient.CheckHealthRequest{})
		return err
	}, runtime.NonFatal())

	deps := infra.Of(p.Deps)
	entries := auth.NewEntries(deps.Auth, cfg.AuthRedis)
	users := usersvc.NewService(deps.DB, entries, eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.IdentityTaskQueue})
	sessions := sessionsvc.NewService(deps.DB, entries, deps.Auth, cfg.JWT, cfg.Session, cfg.Argon, nil)
	var stuck prometheus.Gauge // identity_pending_users_stale; nil when metrics are off
	if p.Obs.Metrics != nil {
		stuck = p.Obs.Metrics.IdentityPendingUsersStale
	}
	scheduled, err := identityjobs.Scheduled(users, sessions, cfg, stuck)
	if err != nil {
		return err
	}
	sender := newSender(p, cfg)
	p.Go("jobs", func(ctx context.Context) error {
		return runJobs(ctx, p.Logger, deps, cfg, p.Obs, park, sender, scheduled...)
	})
	return nil
}

// newSender is the link mailer over SMTP, or nil without SMTP_HOST (the link
// jobs then wait in the queue, and a warning says so). Its one pooled SMTP
// client is closed on shutdown, after the jobs have stopped.
func newSender(proc *runtime.Process, cfg *config.Config) mail.Sender {
	logger := proc.Logger
	if !cfg.SMTP.Configured() {
		logger.Warn("SMTP_HOST is not set: verification and reset mails stay queued")
		return nil
	}
	p, err := smtp.New(cfg.SMTP)
	if err != nil {
		logger.Error("smtp provider not built; verification and reset mails stay queued", slog.Any("error", err))
		return nil
	}
	proc.OnShutdown("smtp", func(context.Context) error { return p.Close() })
	return mail.NewSMTPSender(p, cfg.AppPublicURL)
}

// buildJobs assembles identity's scheduled jobs from cfg: the flow_results prune
// plus extra (Scheduled).
func buildJobs(db *gorm.DB, cfg *config.Config, extra ...jobs.Job) ([]jobs.Job, error) {
	spec, err := config.CronSpec(cfg.Jobs.PruneInterval)
	if err != nil {
		return nil, fmt.Errorf("flow_results job interval: %w", err)
	}
	pruneFlowResults, err := jobs.PruneFlowResults(db, cfg.Jobs.FlowResultsRetention, spec)
	if err != nil {
		return nil, err
	}
	return append([]jobs.Job{pruneFlowResults}, extra...), nil
}

// buildAsynq builds the Asynq side: one server per queue with RFC §10.2's pool
// sizes from cfg, and the scheduler that enqueues js on their ticks. Without a
// sender the critical queue (the link mails) gets no server. Nothing is started
// here.
func buildAsynq(cfg *config.Config, logger *slog.Logger, js []jobs.Job, park func(context.Context, asynqx.FailedTask) error, sender mail.Sender) (*asynqx.Servers, *asynqx.Scheduler, error) {
	redis := asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB)
	a := cfg.Asynq
	pools := map[string]int{
		asynqx.QueueCritical: a.CriticalConcurrency,
		asynqx.QueueDefault:  a.DefaultConcurrency,
		asynqx.QueueLow:      a.LowConcurrency,
	}
	if sender == nil {
		// No mailer: the critical queue carries only the link mails, so it is
		// not consumed at all and they wait there for a worker that has one.
		// Pulling them with no handler would fail every attempt and, at the
		// end, archive and park the raw token and the address.
		delete(pools, asynqx.QueueCritical)
	}
	servers, err := asynqx.NewServers(asynqx.ServersConfig{
		Redis:           redis,
		Namespace:       asynqNamespace,
		Pools:           pools,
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
	if sender != nil {
		if err := servers.RegisterSensitive(linkmail.TaskSendLink, asynqx.QueueCritical, linkmail.SendLink(sender)); err != nil {
			scheduler.Shutdown()
			return nil, nil, err
		}
	}
	return servers, scheduler, nil
}

// runJobs runs the Asynq servers and the scheduler until ctx is cancelled, then
// stops the scheduler first (no new ticks) and drains the pools. Start does not
// fail while Redis is down: Asynq keeps trying and picks up when it returns.
func runJobs(ctx context.Context, logger *slog.Logger, deps *infra.Dependencies, cfg *config.Config, obs *infra.Observability, park func(context.Context, asynqx.FailedTask) error, sender mail.Sender, extra ...jobs.Job) error {
	// The inspector feeds the queue gauges and the archived-link sweep. It is
	// closed after the servers have drained (defers run last).
	inspector := asynqx.NewInspector(asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB), asynqx.WithNamespace(asynqNamespace))
	defer func() { _ = inspector.Close() }()
	extra = append(extra, identityjobs.SweepArchivedLinks(inspector))
	js, err := buildJobs(deps.DB, cfg, extra...)
	if err != nil {
		return fmt.Errorf("jobs not started: %w", err)
	}
	servers, scheduler, err := buildAsynq(cfg, logger, js, park, sender)
	if err != nil {
		return fmt.Errorf("asynq not started: %w", err)
	}
	if obs.Metrics != nil {
		stopPoll := telemetry.StartPoller(ctx, queueGaugeInterval, inspector.Gauges(obs.Metrics))
		defer stopPoll()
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
	logger.Info("asynq started", slog.Any("queues", servers.Queues()), slog.Int("scheduled_jobs", len(js)))
	<-ctx.Done()
	scheduler.Shutdown()
	servers.Shutdown()
	logger.Info("asynq stopped")
	return nil
}
