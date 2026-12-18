package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	notificationia "github.com/AmeerHussainEmumba/SmartCourse/core/notification/handlers/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/plain"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/token"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"gorm.io/gorm"

	"github.com/AmeerHussainEmumba/SmartCourse/core/notification/consumers/dispatcher"
	notificationjobs "github.com/AmeerHussainEmumba/SmartCourse/core/notification/jobs"
	deliverysvc "github.com/AmeerHussainEmumba/SmartCourse/core/notification/services/delivery"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus/consume"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// asynqNamespace prefixes every Asynq queue this worker uses (notification:critical,
// notification:default, notification:low). Workers of different services share one Redis database
// and the same logical queue names; without the prefix they consume and archive
// each other's tasks ("handler not found"). Servers, scheduler, client and
// queue gauges must all use it.
const asynqNamespace = "notification"

// queueGaugeInterval is how often the Asynq queue gauges read Redis.
const queueGaugeInterval = 15 * time.Second

// lagGaugeInterval is how often the consumer lag gauges query the brokers, so
// the broker load does not depend on how often Prometheus scrapes.
const lagGaugeInterval = 15 * time.Second

// wire registers the notification worker's components on p: the Kafka
// consumers (notification-dispatcher plus its retry topic), the Asynq pools and
// scheduler, the pending-delivery sweeper and, optionally, the Mongo-backed
// dead-letter sink. Postgres and Redis readiness are fatal (libs/runtime); Kafka,
// MongoDB and SMTP are non-fatal.
func wire(p *runtime.Process) error {
	cfg, logger, db := p.Config, p.Logger, infra.Of(p.Deps).DB
	ctx := p.Context()

	// Dead-letter sink: only with MONGO_URI. Without it an event that exhausts
	// its budget is logged in full and dropped (the documented gap).
	var sink eventing.DeadLetterSink
	var park func(context.Context, asynqx.FailedTask) error // Asynq give-ups go to failed_events too
	if cfg.Mongo.Configured() {
		ms := newMongoSink(cfg.Mongo, p.Obs.Metrics)
		sink, park = ms, ms.ParkJob
		p.Go("mongodb", func(ctx context.Context) error { return ms.run(ctx, logger) })
		p.Ready("mongodb", ms.Ping, runtime.NonFatal())
	} else {
		logger.Warn("MONGO_URI is not set: events that exhaust their retries are logged and dropped, not parked")
	}

	// Consumers. Prepare provisions the topics (retry topics included) and
	// checks the registry, so a misconfigured worker stops here, not per event.
	k := cfg.Kafka
	if _, err := eventbus.Prepare(ctx, k.Brokers, k.SchemaRegistryURL); err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	consumers, err := consume.NewConsumers(k, dispatcher.Handlers(), db,
		consume.WithSink(sink), consume.WithLogger(logger),
		consume.WithTracing(p.Obs.TracingEnabled()), consume.WithMetrics(p.Obs.Metrics))
	if err != nil {
		return fmt.Errorf("kafka consumers: %w", err)
	}
	p.Go("consumers", func(ctx context.Context) error {
		if m := p.Obs.Metrics; m != nil {
			defer startLagGauges(ctx, logger, consumers, m)()
		}
		consumers.Run(ctx)
		return nil
	})
	p.Ready("kafka", kafka.HealthCheck(k.Brokers), runtime.NonFatal()) // the broker is not on the delivery path

	// Asynq: pools, housekeeping jobs and the delivery task.
	provider := newProvider(logger, cfg)
	if c, ok := provider.(io.Closer); ok {
		// One pooled SMTP client for every delivery; its idle connections
		// are QUIT once the Asynq servers have stopped.
		p.OnShutdown("smtp", func(context.Context) error { return c.Close() })
	}
	svc := deliverysvc.NewService(db, provider)
	js, err := notificationjobs.Build(cfg, svc)
	if err != nil {
		return err
	}
	servers, scheduler, err := buildAsynq(cfg, logger, js, park)
	if err != nil {
		return err
	}
	registered, err := registerDelivery(logger, servers, svc, provider != nil)
	if err != nil {
		scheduler.Shutdown()
		return err
	}
	if err := runInternalAPI(p, db); err != nil {
		return err
	}
	p.Go("asynq", servers.Run)
	p.Go("scheduler", scheduler.Run)

	// Queue depth and retry gauges (asynq_queue_depth, asynq_retry_count): the
	// pools are this binary's, so it reports them, as identity-worker and
	// course-worker do.
	if m := p.Obs.Metrics; m != nil {
		p.Go("queue-gauges", func(ctx context.Context) error {
			inspector := asynqx.NewInspector(asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB), asynqx.WithNamespace(asynqNamespace))
			defer func() { _ = inspector.Close() }()
			stop := telemetry.StartPoller(ctx, queueGaugeInterval, inspector.Gauges(m))
			<-ctx.Done()
			stop()
			return nil
		})
	}

	if registered {
		client := asynqx.NewClient(asynqx.RedisClient(cfg.Redis.Queues.Addr, cfg.Redis.Queues.Password, cfg.Redis.Queues.DB), asynqx.WithNamespace(asynqNamespace))
		p.OnShutdown("asynq-client", func(context.Context) error { return client.Close() })
		p.Go("sweeper", func(ctx context.Context) error {
			requeue := cfg.Jobs.NotificationRequeueAfter
			if requeue <= 0 {
				requeue = defaultRequeueAfter
			}
			svc.RunSweeper(ctx, notificationEnqueuer{c: client, bucket: requeue}, sweepInterval, sweepBatch)
			return nil
		})
		p.Ready("smtp", smtpCheck(cfg.SMTP), runtime.NonFatal())
	}
	return nil
}

// buildAsynq builds the Asynq side: one server per queue with the pool sizes
// from cfg, and the scheduler that enqueues js on their ticks. Nothing is started.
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

// startLagGauges runs the kafka_consumer_lag poller for the consumers' groups
// and returns the function that stops it. A reader that cannot be built is
// logged: the consumers run without the gauge.
func startLagGauges(ctx context.Context, logger *slog.Logger, c *consume.Consumers, m *telemetry.Metrics) (stop func()) {
	collector, closeReader, err := c.LagGauges(m)
	if err != nil {
		logger.Error("kafka_consumer_lag not exported", slog.Any("error", err))
		return func() {}
	}
	stopPoll := telemetry.StartPoller(ctx, lagGaugeInterval, collector)
	return func() {
		stopPoll()
		closeReader()
	}
}

// smtpCheck is the non-fatal readiness probe: a TCP dial to the SMTP host. A
// mail outage leaves deliveries pending (they are retried), it does not make
// the worker unready.
func smtpCheck(c config.SMTPConfig) runtime.Check {
	addr := net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	return func(ctx context.Context) error {
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return err
		}
		return conn.Close()
	}
}

// runInternalAPI serves the internal listener (INTERNAL_API_ADDR, default
// :8193): the recipients count of the 07:00 stats check, behind the service
// token.
func runInternalAPI(p *runtime.Process, db *gorm.DB) error {
	cfg := p.Config
	ring := token.KeyRing{CurrentID: cfg.InternalAPI.KeyID, Current: cfg.InternalAPI.SigningKey, Previous: cfg.InternalAPI.PreviousKeys}
	v, err := token.NewVerifier("notification", ring, cfg.InternalAPI.Issuers...)
	if err != nil {
		return fmt.Errorf("internal API: %w", err)
	}
	r, err := router.NewWithOptions(router.Options{Env: cfg.Env, MaxBodyBytes: 1 << 20, Observe: p.Obs.Middleware()})
	if err != nil {
		return fmt.Errorf("invalid internal router configuration: %w", err)
	}
	notificationia.Register(r.Group("/", plain.RequireToken(v)), db)
	srv := router.NewServer(cfg.InternalAPI.Addr, r, router.ServerOptions{ReadTimeout: 10 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 60 * time.Second})
	p.Go("internal-api", func(ctx context.Context) error {
		errc := make(chan error, 1)
		go func() { errc <- srv.ListenAndServe() }()
		select {
		case err := <-errc:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			return srv.Shutdown(sctx)
		}
	}, runtime.Critical())
	return nil
}
