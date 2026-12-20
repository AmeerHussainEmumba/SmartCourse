//go:build integration

// The trace of a real course-api request shows its HTTP server span and a
// Postgres child span in that same trace (ADR-0032), and the request is a RED
// series labelled by the route template. That the trace and the actor reach the
// events a request produces (through Temporal, no longer through an outbox row) is
// the E2E scenario E02's job.
package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/router"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestCourseDetail_RequestTraceCoversHTTPAndDatabase(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	deps := &infra.Dependencies{DB: env.DB, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}
	cfg := &config.Config{
		Env: "test",
		JWT: config.JWTConfig{SigningKey: "test-signing-key-at-least-32-bytes-long!!", Issuer: "smartcourse-test", AccessTokenTTL: 15 * time.Minute},
		Telemetry: config.TelemetryConfig{
			OTLPEndpoint: "jaeger:4318", SampleRatio: 1, MetricsEnabled: true,
		},
	}
	exp := tracetest.NewInMemoryExporter()
	obs := deps.Observe(context.Background(), cfg, infra.ObserveOptions{Service: "course-api", SpanExporter: exp})
	t.Cleanup(func() { obs.Shutdown(context.Background()) })

	r, err := router.NewWithOptions(router.Options{Env: "test", Observe: obs.Middleware()})
	if err != nil {
		t.Fatal(err)
	}
	registerRoutes(r, deps, cfg, nil, nil)

	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	req := httptest.NewRequest(http.MethodGet, "/api/v1/courses/no-such-course", nil)
	req.Header.Set("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("detail of an unknown course returned %d: %s", rec.Code, rec.Body)
	}
	if err := obs.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}

	var server, db bool
	for _, s := range exp.GetSpans() {
		if s.SpanContext.TraceID().String() != traceID {
			t.Errorf("span %q left the request's trace: %s", s.Name, s.SpanContext.TraceID())
		}
		if s.Name == "GET /api/v1/courses/:slug" {
			server = true
		}
		for _, a := range s.Attributes {
			if a.Key == "db.system.name" && a.Value.AsString() == "postgresql" {
				db = true
			}
		}
	}
	if !server {
		t.Fatalf("no server span named after the route template among %d spans", len(exp.GetSpans()))
	}
	if !db {
		t.Error("want a Postgres child span in the request's trace")
	}

	// The same request is a RED series labelled by the route template, and the
	// service exposes the DB pool gauges but no outbox gauges (it has no outbox).
	m := httptest.NewRecorder()
	obs.MetricsHandler().ServeHTTP(m, httptest.NewRequest(http.MethodGet, "/metrics", nil)) // the internal listener serves this handler
	body := m.Body.String()
	for _, want := range []string{
		`http_requests_total{method="GET",route="/api/v1/courses/:slug",status="404"} 1`,
		"http_request_duration_seconds_bucket", "db_connections_in_use",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("course-api /metrics lacks %q", want)
		}
	}
	if strings.Contains(body, "no-such-course") {
		t.Error("a slug leaked into a metric label")
	}
	if err := telemetry.CheckLabels(obs.Gatherer()); err != nil {
		t.Error(err)
	}
}
