package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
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
	// reseedInterval is how often the re-seeder checks its sentinel key (one
	// Redis SET NX per tick while the sentinel exists).
	reseedInterval = 15 * time.Second
	// queueGaugeInterval is how often the Asynq queue gauges read Redis.
	queueGaugeInterval = 15 * time.Second
)

// wire registers the worker's components and readiness checks. identity-worker
// runs no workflow and publishes no event (ADR-0039): the orchestrator hosts the
// identity workflows and owns the Kafka producer. What is left is the token-version
// re-seeder, the housekeeping jobs and the pending-user sweeper.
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

	p.Go("token-version-reseeder", func(ctx context.Context) error {
		newService(infra.Of(p.Deps), cfg).RunTokenVersionReseeder(ctx, reseedInterval)
		return nil
	})

	// The pending-user sweeper starts the activation workflow for users the API
	// saved and could not start one for. It reaches Temporal through its own lazily
	// dialled client: a Temporal outage fails a tick, never the process. The client
	// only starts workflows; the orchestrator runs them. The tracing interceptor
	// makes the start a span the workflow run continues in the orchestrator.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled()})
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return fmt.Errorf("build temporal client for the pending-user sweeper: %w", err)
	}
	p.OnShutdown("temporal-sweeper-client", func(context.Context) error { tc.Close(); return nil })
	p.Ready("temporal", func(ctx context.Context) error {
		_, err := tc.CheckHealth(ctx, &temporalclient.CheckHealthRequest{})
		return err
	}, runtime.NonFatal())
	sweeper := newService(infra.Of(p.Deps), cfg).WithRunner(eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.IdentityTaskQueue})
	var setStale func(float64)
	if p.Obs.Metrics != nil {
		setStale = p.Obs.Metrics.IdentityPendingUsersStale.Set
	}
	sweep, err := pendingUsersJob(sweeper, cfg, setStale)
	if err != nil {
		return err
	}
	p.Go("jobs", func(ctx context.Context) error {
		return runJobs(ctx, p.Logger, infra.Of(p.Deps), cfg, p.Obs, park, sweep)
	})
	return nil
}

// newService is the identity service the re-seeder runs on. It only needs the
// database and Redis (ReseedTokenVersions touches nothing else), but is built
// the same way identity-api builds it.
func newService(deps *infra.Dependencies, cfg *config.Config) *identity.Service {
	return identity.NewService(identity.NewRepository(deps.DB), deps.Auth, cfg.JWT, cfg.Argon, identity.LoggingEmailSender{})
}

// buildJobs assembles identity's scheduled jobs from cfg: the flow_results prune
// (identity has no consumers, so no processed_events, and no idempotency table),
// plus extra (the pending-user sweeper).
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
// sizes from cfg, and the scheduler that enqueues js on their ticks. Nothing is
// started here.
func buildAsynq(cfg *config.Config, logger *slog.Logger, js []jobs.Job, park func(context.Context, asynqx.FailedTask) error) (*asynqx.Servers, *asynqx.Scheduler, error) {
	redis := asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB)
	a := cfg.Asynq
	servers, err := asynqx.NewServers(asynqx.ServersConfig{
		Redis:     redis,
		Namespace: asynqNamespace,
		Pools: map[string]int{
			asynqx.QueueCritical: a.CriticalConcurrency,
			asynqx.QueueDefault:  a.DefaultConcurrency,
			asynqx.QueueLow:      a.LowConcurrency,
		},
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

// runJobs runs the Asynq servers and the scheduler until ctx is cancelled, then
// stops the scheduler first (no new ticks) and drains the pools. Start does not
// fail while Redis is down: Asynq keeps trying and picks up when it returns.
func runJobs(ctx context.Context, logger *slog.Logger, deps *infra.Dependencies, cfg *config.Config, obs *infra.Observability, park func(context.Context, asynqx.FailedTask) error, extra ...jobs.Job) error {
	js, err := buildJobs(deps.DB, cfg, extra...)
	if err != nil {
		return fmt.Errorf("jobs not started: %w", err)
	}
	servers, scheduler, err := buildAsynq(cfg, logger, js, park)
	if err != nil {
		return fmt.Errorf("asynq not started: %w", err)
	}
	if obs.Metrics != nil {
		inspector := asynqx.NewInspector(asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB), asynqx.WithNamespace(asynqNamespace))
		stopPoll := telemetry.StartPoller(ctx, queueGaugeInterval, inspector.Gauges(obs.Metrics))
		defer func() {
			stopPoll()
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
	logger.Info("asynq started", slog.Any("queues", servers.Queues()), slog.Int("scheduled_jobs", len(js)))
	<-ctx.Done()
	scheduler.Shutdown()
	servers.Shutdown()
	logger.Info("asynq stopped")
	return nil
}
