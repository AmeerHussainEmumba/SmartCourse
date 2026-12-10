package main

import (
	"context"
	"fmt"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
)

// wire registers course-worker's components (see main.go). Every component is
// non-critical except the Temporal worker (see runTemporal): a failure is
// logged, shown in /health/ready as degraded and leaves the others running.
// Readiness: Postgres and Redis are fatal (the runtime adds them), Kafka is
// non-fatal because workflows keep retrying publishes through an outage (ADR-0037), and so is Temporal.
//
// Start-up fails (and nothing runs) when the topics cannot be provisioned or a
// schema subject is missing from the registry: a misconfigured worker stops at
// start instead of failing row by row.
func wire(p *runtime.Process) error {
	cfg, logger, deps, obs := p.Config, p.Logger, infra.Of(p.Deps), p.Obs
	k := cfg.Kafka

	// Temporal clients (the jobs' and the worker's) get the tracing and
	// workflow_* metrics interceptors only when built after this call.
	libtemporal.Observe(libtemporal.Observability{Tracing: obs.TracingEnabled(), Metrics: obs.Metrics})

	// Dead letters: parked in MongoDB only when it is configured. Without a
	// store a sink would keep every poison event unpublished forever; with none
	// the transport logs the event in full and drops it (the documented gap).
	var sink eventing.DeadLetterSink
	var park func(context.Context, asynqx.FailedTask) error // Asynq give-ups go to failed_events too
	if cfg.Mongo.Configured() {
		mc := &mongoConn{cfg: cfg.Mongo}
		ps := newParkSink(mc, obs.Metrics)
		sink, park = ps, ps.ParkJob
		p.Go("mongo", func(ctx context.Context) error { return mc.run(ctx, logger) })
	} else {
		logger.Warn("MONGO_URI is not set: dead-letter parking is disabled; an event whose retries are spent is logged and dropped")
	}

	// Kafka: topics, schema ids and the producer are set up on the first publish
	// and retried, so a worker starts while Kafka or the schema registry is down
	// and events flow once they are back (a failed publish step is retried).
	pub := &eventbus.LazyPublisher{New: eventbus.KafkaPublisherFactory(k, obs.TracingEnabled())}
	p.OnShutdown("kafka-producer", func(context.Context) error { pub.Close(); return nil })
	p.Ready("kafka", kafka.HealthCheck(k.Brokers), runtime.NonFatal())

	// Temporal client of the consumers and the jobs: lazily dialled, so a Temporal
	// outage fails the handler or the tick that needs it, never the process.
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return fmt.Errorf("build temporal client for the consumers and jobs: %w", err)
	}
	p.OnShutdown("temporal-jobs-client", func(context.Context) error { tc.Close(); return nil })
	runner := eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.CourseTaskQueue}

	// (b) the consumers: one set for every handler this service owns.
	consumers, err := buildConsumers(k, deps.DB, sink, runner, logger, obs)
	if err != nil {
		return fmt.Errorf("kafka consumers: %w", err)
	}
	p.Go("consumers", func(ctx context.Context) error {
		provisionTopics(ctx, k.Brokers, logger)
		return runConsumers(ctx, logger, consumers, obs.Metrics)
	})

	// (c) the jobs. The stale-publish reconciliation asks Temporal about
	// workflows and starts the release workflow, so the jobs share the lazy
	// client built above: a Temporal outage fails that job's tick, never the
	// process.
	js, err := buildJobs(deps.DB, cfg, newCourseService(deps, cfg, tc))
	if err != nil {
		return fmt.Errorf("jobs: %w", err)
	}
	servers, scheduler, err := buildAsynq(cfg, logger, js, park)
	if err != nil {
		return fmt.Errorf("asynq: %w", err)
	}
	p.Go("jobs", func(ctx context.Context) error {
		return runJobs(ctx, logger, cfg, servers, scheduler, len(js), obs.Metrics)
	})

	// (d) the Temporal worker: the publish workflow and its activities.
	// Temporal is non-fatal for readiness: the other components keep running.
	ts := &temporalState{}
	p.Ready("temporal", ts.check, runtime.NonFatal())
	p.Go("temporal", func(ctx context.Context) error {
		return runTemporal(ctx, logger, deps, cfg, ts, &eventflow.Activities{Pub: pub, Sink: sink, Metrics: obs.Metrics, Logger: logger})
	}, runtime.Critical())
	return nil
}
