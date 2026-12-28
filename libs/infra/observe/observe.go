// Package observe is the tracing and metrics runtime every binary shares
// (ADR-0032). It knows nothing about Postgres or Redis: a binary that has them
// passes the pieces it owns (Options.SQLDB, Options.OnTracing), so a binary with
// no database (the audit binaries) links the telemetry
// SDK but no database driver. libs/infra re-exports these names and adds the
// database wiring (infra.Dependencies.Observe).
package observe

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
)

// Options tells New what this binary exposes.
type Options struct {
	// Service is the default service.name ("course-api"); OTEL_SERVICE_NAME
	// overrides it.
	Service string
	// Workflows keeps workflow_started/completed/failed_total, which only the
	// binary running the Temporal workflow worker feeds (course-worker). Without it the
	// three counters are left out of /metrics instead of reading a permanent
	// zero that looks like "no workflows ran".
	Workflows bool
	// SpanExporter replaces the OTLP/HTTP exporter built from
	// OTEL_EXPORTER_OTLP_ENDPOINT. It exists for tests (an in-memory
	// exporter); tracing is still gated by the config (an endpoint, or any
	// non-empty one, must be set and OTEL_SDK_DISABLED must not be true).
	SpanExporter sdktrace.SpanExporter
	// SQLDB is the binary's database, or nil when it has none. It adds the
	// db_connections_* series; without it none is exported.
	SQLDB *sql.DB
	// OnTracing runs once, only when tracing was set up: the place for the
	// binary to install its own client hooks (GORM, go-redis), so that disabled
	// tracing means zero overhead on the query path. It may be nil.
	OnTracing func()
}

// Observability is a binary's tracing and metrics runtime (ADR-0032). The zero
// value, and the value Observe returns when everything is disabled, is inert:
// no middleware, no routes, nothing to shut down.
//
// Telemetry never stops a service: Observe has no error return, a tracing
// set-up failure is logged and the service runs untraced, and an unreachable
// collector only makes the exporter drop spans (logged at WARN).
type Observability struct {
	// Metrics is nil when METRICS_ENABLED=false. Other packages feed their
	// own counters through it (workflows, dead letters, Asynq gauges).
	Metrics *telemetry.Metrics

	reg      *prometheus.Registry
	provider *telemetry.Provider
	tracing  bool
	stopPoll func()
}

// New builds the runtime from cfg.Telemetry.
//
//   - Tracing (OTEL_EXPORTER_OTLP_ENDPOINT set and OTEL_SDK_DISABLED not true):
//     installs the tracer provider and then runs Options.OnTracing (the GORM and
//     go-redis hooks of a binary that has a database). Without tracing no hook is
//     registered.
//   - Metrics (METRICS_ENABLED, default true): a registry with the Go runtime
//     and process collectors, the RED metrics, db_connections_in_use/max
//     (Options.SQLDB).
//
// ctx bounds the background poller; call Shutdown before exit to flush spans.
func New(ctx context.Context, cfg *config.Config, o Options) *Observability {
	obs := &Observability{}
	t := cfg.Telemetry

	if t.TracingEnabled() {
		name := t.ServiceName
		if name == "" {
			name = o.Service
		}
		tc := telemetry.Config{
			Enabled:     true,
			ServiceName: name,
			Environment: cfg.Env,
			Endpoint:    t.OTLPEndpoint,
			Insecure:    true, // applies to host:port only; an https:// URL carries its own scheme
			SampleRatio: t.SampleRatio,
		}
		var p *telemetry.Provider
		var err error
		if o.SpanExporter != nil {
			p, err = telemetry.SetupWithExporter(tc, o.SpanExporter)
		} else {
			p, err = telemetry.Setup(ctx, tc)
		}
		if err != nil {
			slog.Warn("tracing disabled: set-up failed", slog.String("error", err.Error()))
		} else {
			obs.provider, obs.tracing = p, true
			if o.OnTracing != nil {
				o.OnTracing()
			}
			slog.Info("tracing enabled", slog.String("service", name), slog.Float64("sample_ratio", t.SampleRatio))
		}
	}

	if t.MetricsEnabled {
		if err := obs.initMetrics(ctx, o); err != nil {
			slog.Warn("metrics disabled: set-up failed", slog.String("error", err.Error()))
			obs.Metrics, obs.reg = nil, nil
		}
	}
	return obs
}

func (o *Observability) initMetrics(ctx context.Context, opts Options) error {
	reg := telemetry.NewRegistry()
	m, err := telemetry.NewMetrics(reg)
	if err != nil {
		return err
	}
	// A binary with no database exports no db_* series.
	sqlDB := opts.SQLDB
	if sqlDB != nil {
		if err := telemetry.RegisterDBStats(reg, sqlDB); err != nil {
			return err
		}
	}
	o.reg, o.Metrics = reg, m
	// A metric this binary never feeds must be absent, not a constant 0. The
	// collectors stay usable (they just are not exported).
	if !opts.Workflows {
		reg.Unregister(m.WorkflowStartedTotal)
		reg.Unregister(m.WorkflowCompletedTotal)
		reg.Unregister(m.WorkflowFailedTotal)
	}
	return nil
}

// TracingEnabled reports whether spans are being recorded and exported.
// Register adds a library's collectors (e.g. ratelimit.FailOpen) to the
// binary's registry, the one /metrics serves. With metrics off it does nothing.
func (o *Observability) Register(cs ...prometheus.Collector) error {
	if o == nil || o.reg == nil {
		return nil
	}
	for _, c := range cs {
		if err := o.reg.Register(c); err != nil {
			return err
		}
	}
	return nil
}

func (o *Observability) TracingEnabled() bool { return o != nil && o.tracing }

// Middleware returns the Gin middleware to pass as router.Options.Observe:
// request tracing (when enabled) then RED metrics (when enabled). It is empty
// when both are off.
func (o *Observability) Middleware() []gin.HandlerFunc {
	if o == nil {
		return nil
	}
	var mw []gin.HandlerFunc
	if o.tracing {
		mw = append(mw, telemetry.HTTPTracing())
	}
	if o.Metrics != nil {
		mw = append(mw, telemetry.HTTPMetrics(o.Metrics))
	}
	return mw
}

// MetricsHandler is the /metrics handler for a binary that serves it on its
// own internal listener (libs/runtime), or nil when metrics are disabled.
func (o *Observability) MetricsHandler() http.Handler {
	if o == nil || o.reg == nil {
		return nil
	}
	return telemetry.Handler(o.reg)
}

// ForceFlush exports buffered spans now (tests, and a deliberate flush before
// a long wait). It is a no-op when tracing is off.
func (o *Observability) ForceFlush(ctx context.Context) error {
	if o == nil {
		return nil
	}
	return o.provider.ForceFlush(ctx)
}

// Gatherer is the metrics registry, or nil when metrics are disabled. Tests
// pass it to telemetry.CheckLabels.
func (o *Observability) Gatherer() prometheus.Gatherer {
	if o == nil || o.reg == nil {
		return nil
	}
	return o.reg
}

// Shutdown flushes buffered spans. ctx should
// carry a deadline; an unreachable collector therefore costs at most that
// long at exit. Safe on a nil or inert value and idempotent.
func (o *Observability) Shutdown(ctx context.Context) {
	if o == nil {
		return
	}
	if o.stopPoll != nil {
		o.stopPoll()
		o.stopPoll = nil
	}
	if err := o.provider.Shutdown(ctx); err != nil {
		slog.Warn("flushing spans on shutdown failed", slog.String("error", err.Error()))
	}
}
