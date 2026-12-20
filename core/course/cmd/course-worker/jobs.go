package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// asynqNamespace prefixes every Asynq queue this worker uses (course:critical,
// course:default, course:low). Workers of different services share one Redis database
// and the same logical queue names; without the prefix they consume and archive
// each other's tasks ("handler not found"). Servers, scheduler, client and
// queue gauges must all use it.
const asynqNamespace = "course"

// queueGaugeInterval is how often the Asynq queue gauges read Redis.
const queueGaugeInterval = 15 * time.Second

// buildAsynq builds the Asynq side: one pool on the low queue (the maintenance
// queue, RFC §6.7, where libs/jobs installs every job) sized by
// ASYNQ_LOW_CONCURRENCY, and the scheduler that enqueues js on their ticks.
// Nothing is started here.
func buildAsynq(cfg *config.Config, logger *slog.Logger, js []jobs.Job, park func(context.Context, asynqx.FailedTask) error) (*asynqx.Servers, *asynqx.Scheduler, error) {
	redis := asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB)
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
		inspector := asynqx.NewInspector(asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB), asynqx.WithNamespace(asynqNamespace))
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
