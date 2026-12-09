package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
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
	// publisherRetryMax caps the wait between attempts to reach Kafka at start.
	publisherRetryMax = 30 * time.Second
)

// publisherFactory builds the events' publisher (topics, schemas, producer) and
// the function that releases it. Tests replace it; production uses
// kafkaPublisher.
type publisherFactory func(ctx context.Context) (eventing.Publisher, func(), error)

// wire registers the worker's components and readiness checks.
func wire(p *runtime.Process) error {
	return wireWith(p, kafkaPublisher(p))
}

func wireWith(p *runtime.Process, newPublisher publisherFactory) error {
	cfg := p.Config
	if len(cfg.Kafka.Brokers) == 0 {
		return errors.New("KAFKA_BROKERS is required: identity-worker publishes identity events to Kafka")
	}
	// A Kafka outage delays events (the publish step retries) and never stops the
	// identity workflows, so Kafka degrades readiness and never fails it.
	p.Ready("kafka", kafka.HealthCheck(cfg.Kafka.Brokers), runtime.NonFatal())

	// Dead letters: parked in MongoDB only when it is configured (ADR-0031). Without
	// a store a sink would keep a poison event unpublished forever; with none the
	// publish step fails it without retry (the documented gap).
	var sink eventing.DeadLetterSink
	var park func(context.Context, asynqx.FailedTask) error // Asynq give-ups go to failed_events too
	if cfg.Mongo.Configured() {
		mc := &mongoConn{cfg: cfg.Mongo}
		ps := newParkSink(mc, p.Obs.Metrics)
		sink, park = ps, ps.ParkJob
		p.Go("mongo", func(ctx context.Context) error { return mc.run(ctx, p.Logger) })
	} else {
		p.Logger.Warn("MONGO_URI is not set: dead-letter parking is disabled; an event that cannot be published is logged and fails its workflow step")
	}

	// Temporal: the identity workflows' worker. Its publisher is built on first use
	// and retried, so a Kafka outage at start-up delays events, not the process.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled(), Metrics: p.Obs.Metrics})
	ts := &temporalState{}
	p.Ready("temporal", ts.check, runtime.NonFatal())
	pub := &lazyPublisher{newPublisher: newPublisher}
	p.OnShutdown("kafka-producer", func(context.Context) error { pub.close(); return nil })

	// Independent components: one failing is logged and shown degraded in
	// /health/ready, the others keep running (libs/runtime). The Temporal worker is
	// critical only for a configuration that can never work (see runTemporal).
	p.Go("temporal", func(ctx context.Context) error {
		return runTemporal(ctx, p.Logger, infra.Of(p.Deps), cfg, ts, &eventflow.Activities{Pub: pub, Sink: sink, Metrics: p.Obs.Metrics, Logger: p.Logger})
	}, runtime.Critical())
	p.Go("token-version-reseeder", func(ctx context.Context) error {
		newService(infra.Of(p.Deps), cfg).RunTokenVersionReseeder(ctx, reseedInterval)
		return nil
	})
	p.Go("jobs", func(ctx context.Context) error { return runJobs(ctx, p.Logger, infra.Of(p.Deps), cfg, p.Obs, park) })
	return nil
}

// newService is the identity service the re-seeder runs on. It only needs the
// database and Redis (ReseedTokenVersions touches nothing else), but is built
// the same way identity-api builds it.
func newService(deps *infra.Dependencies, cfg *config.Config) *identity.Service {
	return identity.NewService(identity.NewRepository(deps.DB), deps.RDB, cfg.JWT, cfg.Argon, identity.LoggingEmailSender{})
}

// kafkaPublisher is the production publisherFactory: it provisions the topics,
// reads the schema ids from the registry and builds the producer.
func kafkaPublisher(p *runtime.Process) publisherFactory {
	return func(ctx context.Context) (eventing.Publisher, func(), error) {
		k := p.Config.Kafka
		schemas, err := eventbus.Prepare(ctx, k.Brokers, k.SchemaRegistryURL)
		if err != nil {
			return nil, nil, err
		}
		pub, err := eventbus.NewPublisherFor(k, schemas, p.Obs.TracingEnabled())
		if err != nil {
			return nil, nil, err
		}
		return pub, pub.Close, nil
	}
}

// lazyPublisher is a eventing.Publisher that builds the real one on first use. A
// failure to build it (Kafka or the schema registry unreachable) is transient, so
// the publish step retries; the identity workflows themselves never wait for it.
type lazyPublisher struct {
	newPublisher publisherFactory
	mu           sync.Mutex
	pub          eventing.Publisher
	closePub     func()
}

func (l *lazyPublisher) Publish(ctx context.Context, evt eventing.DecodedEvent) error {
	l.mu.Lock()
	if l.pub == nil {
		pub, closePub, err := l.newPublisher(ctx)
		if err != nil {
			l.mu.Unlock()
			return eventing.Transient(fmt.Errorf("kafka publisher not ready: %w", err))
		}
		l.pub, l.closePub = pub, closePub
	}
	pub := l.pub
	l.mu.Unlock()
	return pub.Publish(ctx, evt)
}

func (l *lazyPublisher) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closePub != nil {
		l.closePub()
	}
}

// flowResultsRetention is how long a flow_results row is kept: it must comfortably
// exceed the Temporal namespace's workflow retention, because a row is only needed
// while Temporal can still retry the activity that wrote it.
const flowResultsRetention = 7 * 24 * time.Hour

// buildJobs assembles identity's scheduled jobs from cfg: the flow_results prune
// only (identity has no consumers, so no processed_events, and no idempotency
// table).
func buildJobs(db *gorm.DB, cfg *config.Config) ([]jobs.Job, error) {
	spec, err := config.CronSpec(cfg.Jobs.PruneInterval)
	if err != nil {
		return nil, fmt.Errorf("flow_results job interval: %w", err)
	}
	pruneFlowResults, err := jobs.PruneFlowResults(db, flowResultsRetention, spec)
	if err != nil {
		return nil, err
	}
	return []jobs.Job{pruneFlowResults}, nil
}

// buildAsynq builds the Asynq side: one server per queue with RFC §10.2's pool
// sizes from cfg, and the scheduler that enqueues js on their ticks. Nothing is
// started here.
func buildAsynq(cfg *config.Config, logger *slog.Logger, js []jobs.Job, park func(context.Context, asynqx.FailedTask) error) (*asynqx.Servers, *asynqx.Scheduler, error) {
	redis := asynqx.RedisClient(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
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
func runJobs(ctx context.Context, logger *slog.Logger, deps *infra.Dependencies, cfg *config.Config, obs *infra.Observability, park func(context.Context, asynqx.FailedTask) error) error {
	js, err := buildJobs(deps.DB, cfg)
	if err != nil {
		return fmt.Errorf("jobs not started: %w", err)
	}
	servers, scheduler, err := buildAsynq(cfg, logger, js, park)
	if err != nil {
		return fmt.Errorf("asynq not started: %w", err)
	}
	if obs.Metrics != nil {
		inspector := asynqx.NewInspector(asynqx.RedisClient(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB), asynqx.WithNamespace(asynqNamespace))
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
