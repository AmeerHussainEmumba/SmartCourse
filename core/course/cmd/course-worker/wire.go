package main

import (
	"log/slog"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	coursejobs "github.com/AmeerHussainEmumba/SmartCourse/core/course/jobs"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"

	"context"
	"fmt"

	temporalclient "go.temporal.io/sdk/client"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
)

// wire registers course-worker's components (see main.go): the Kafka consumers
// of the service and its scheduled jobs. It runs no Temporal worker and publishes
// no events: the course workflows and the Kafka publish run in the orchestrator
// (ADR-0039), and this process only STARTS workflows (the certificate issuer
// consumer, the stale-publish reconciler) through a lazily dialled Temporal client.
// Every component is non-critical: a failure is logged, shown in /health/ready as
// degraded and leaves the others running. Readiness: Postgres and Redis are fatal
// (the runtime adds them); Kafka and Temporal are non-fatal because the consumers
// retry and a Temporal outage fails only the handler or the tick that needs it.
func wire(p *runtime.Process) error {
	cfg, logger, deps, obs := p.Config, p.Logger, infra.Of(p.Deps), p.Obs
	k := cfg.Kafka

	// Temporal clients get the tracing interceptor only when built after this call
	// (the trace context of a consumer's span reaches the workflow it starts). The
	// workflow_* counters belong to the process that runs workflows: the orchestrator.
	libtemporal.Observe(libtemporal.Observability{Tracing: obs.TracingEnabled()})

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

	// Kafka is consumed only: a worker starts while Kafka is down and its consumers
	// retry until it is back.
	p.Ready("kafka", kafka.HealthCheck(k.Brokers), runtime.NonFatal())

	// Temporal client of the consumers and the jobs: lazily dialled, so a Temporal
	// outage fails the handler or the tick that needs it, never the process.
	tc, err := libtemporal.Connect(cfg)
	if err != nil {
		return fmt.Errorf("build temporal client for the consumers and jobs: %w", err)
	}
	p.OnShutdown("temporal-jobs-client", func(context.Context) error { tc.Close(); return nil })
	p.Ready("temporal", temporalReachable(tc), runtime.NonFatal())

	// (b) the consumers: one set for every handler this service owns.
	consumers, err := buildConsumers(k, deps.DB, sink, logger, obs)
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
	// The release job starts ReleasePublishWorkflow on the publish queue.
	releaser := eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.PublishFlowTaskQueue}
	// The lifecycle restart starts archive and delete on the course queue; the
	// cleanup and the restart need the asset store (nil: the cleanup skips).
	lifecycle := eventflow.TemporalRunner{Client: tc, Queue: cfg.Temporal.CourseTaskQueue}
	var store objectstore.Store
	if s, err := objectstore.New(cfg.MinIO); err != nil {
		logger.Error("asset storage unavailable: the unused-file cleanup is off", slog.Any("error", err))
	} else {
		store = s
	}
	svc := coursesvc.NewService(deps.DB).WithPublishing(coursesvc.Publishing{Store: store})
	js, err := coursejobs.Build(deps.DB, cfg, svc, releaser, lifecycle)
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

	return nil
}

// temporalReachable is the non-fatal "temporal" readiness check: the client this
// process starts workflows with can reach the server.
func temporalReachable(tc temporalclient.Client) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := tc.CheckHealth(ctx, &temporalclient.CheckHealthRequest{})
		return err
	}
}

// newCourseService builds the course service the stale-publish job uses: the
// repository and Redis for its reads, and the Temporal client that starts the
// release workflow. It needs no object storage (the publish steps that read it run
// behind course-api's internal API, ADR-0039).
