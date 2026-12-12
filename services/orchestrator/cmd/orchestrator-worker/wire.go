package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/kafka"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	libtemporal "github.com/AmeerHussainEmumba/SmartCourse/libs/temporal"
	"github.com/AmeerHussainEmumba/SmartCourse/services/orchestrator/activities"
)

// wire registers the worker's components and readiness checks.
func wire(p *runtime.Process) error {
	cfg := p.Config

	// Dead letters: an event that cannot be published is parked in MongoDB only
	// when it is configured (ADR-0031). Without a store the publish step logs the
	// event and fails it without retry (the documented gap), rather than retrying a
	// poison event forever.
	var sink eventing.DeadLetterSink
	if cfg.Mongo.Configured() {
		mc := &mongoConn{cfg: cfg.Mongo}
		sink = newParkSink(mc, p.Obs.Metrics)
		p.Go("mongo", func(ctx context.Context) error { return mc.run(ctx, p.Logger) })
	} else {
		p.Logger.Warn("MONGO_URI is not set: dead-letter parking is disabled; an event that cannot be published is logged and fails its workflow step")
	}

	// Kafka: the producer and the schema ids are set up on the first publish and
	// retried, so the worker starts while Kafka or the registry is down.
	pub := &eventbus.LazyPublisher{New: eventbus.KafkaPublisherFactory(cfg.Kafka, p.Obs.TracingEnabled())}
	p.OnShutdown("kafka-producer", func(context.Context) error { pub.Close(); return nil })
	p.Ready("kafka", kafka.HealthCheck(cfg.Kafka.Brokers), runtime.NonFatal())

	// The services' internal APIs: the steps of the publish, course and identity
	// flows.
	ring := internalapi.KeyRing{CurrentID: cfg.InternalAPI.KeyID, Current: cfg.InternalAPI.SigningKey, Previous: cfg.InternalAPI.PreviousKeys}
	signer, err := internalapi.NewSigner("orchestrator", ring, 0)
	if err != nil {
		return fmt.Errorf("internal API signer: %w", err)
	}
	courseClient, err := internalapi.NewClient(internalapi.ClientConfig{
		BaseURL: cfg.InternalAPI.CourseURL, Audience: "course", Signer: signer, Timeout: cfg.InternalAPI.Timeout,
	})
	if err != nil {
		return fmt.Errorf("course internal API client: %w", err)
	}
	p.Ready("course-internal-api", reachable("course", cfg.InternalAPI.CourseURL), runtime.NonFatal())
	identityClient, err := internalapi.NewClient(internalapi.ClientConfig{
		BaseURL: cfg.InternalAPI.IdentityURL, Audience: "identity", Signer: signer, Timeout: cfg.InternalAPI.Timeout,
	})
	if err != nil {
		return fmt.Errorf("identity internal API client: %w", err)
	}
	p.Ready("identity-internal-api", reachable("identity", cfg.InternalAPI.IdentityURL), runtime.NonFatal())

	// Temporal. The Kafka publish activity runs on a queue of its own.
	libtemporal.Observe(libtemporal.Observability{Tracing: p.Obs.TracingEnabled(), Metrics: p.Obs.Metrics})
	eventflow.SetPublishActivityQueue(cfg.Temporal.PublishTaskQueue)
	ts := &temporalState{}
	p.Ready("temporal", ts.check, runtime.NonFatal())
	ev := &eventflow.Activities{Pub: pub, Sink: sink, Metrics: p.Obs.Metrics, Logger: p.Logger}
	p.Go("temporal", func(ctx context.Context) error {
		return runTemporal(ctx, p.Logger, cfg, ts, activities.NewPublish(courseClient), activities.NewCourse(courseClient), activities.NewIdentity(identityClient), ev)
	}, runtime.Critical())
	return nil
}

// reachable is a readiness probe that passes when baseURL answers at all (the
// internal listener answers 404 to a path it does not serve, which is fine): it
// reports a service that cannot be reached, never one that refuses a call.
func reachable(service, baseURL string) func(context.Context) error {
	hc := &http.Client{Timeout: 2 * time.Second}
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL, nil)
		if err != nil {
			return err
		}
		resp, err := hc.Do(req)
		if err != nil {
			slog.Debug("internal API not reachable", slog.Any("error", err))
			return fmt.Errorf("%s internal API not reachable: %w", service, err)
		}
		return resp.Body.Close()
	}
}
