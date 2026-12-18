//go:build integration

// identity-api with telemetry wired the way wire.go does it: a registration runs
// through the identity workflow (in process here, no Temporal server) and
// /metrics exposes the route-template RED series and the DB gauges. That the
// request's trace continues into the workflow and the published event is the
// end-to-end suite's check (E02), which has a real Temporal.
package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestIdentityAPI_RegisterRunsTheWorkflowAndExposesMetrics(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	deps := &infra.Dependencies{DB: db, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}
	cfg := &config.Config{
		Env:   "test",
		JWT:   config.JWTConfig{SigningKey: "integration-test-signing-key-32-bytes!!", AccessTokenTTL: 15 * time.Minute, RefreshTokenTTL: time.Hour, Issuer: "smartcourse-test"},
		Argon: config.Argon2Config{MemoryKiB: 8 * 1024, Iterations: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32},
		Telemetry: config.TelemetryConfig{
			OTLPEndpoint: "jaeger:4318", SampleRatio: 1, MetricsEnabled: true,
		},
	}
	exp := tracetest.NewInMemoryExporter()
	obs := deps.Observe(context.Background(), cfg, infra.ObserveOptions{Service: "identity-api", SpanExporter: exp})
	t.Cleanup(func() { obs.Shutdown(context.Background()) })

	// The workflow steps only need the database; a second service instance on the
	// same connection runs them.
	stepSvc := identity.NewService(identity.NewRepository(db), env.RDB, cfg.JWT, cfg.Argon, identity.LoggingEmailSender{})
	flows := identitytest.NewInline(stepSvc)
	r, err := newRouter(cfg, deps, obs, flows)
	if err != nil {
		t.Fatal(err)
	}
	// /metrics is the internal listener's (libs/runtime), not the public router's.
	health := runtime.NewHealth()
	health.Started()
	internal := runtime.NewInternalServer("127.0.0.1:0", obs.MetricsHandler(), health).Handler

	const traceID = "0af7651916cd43dd8448eb211c80319c"
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/register",
		strings.NewReader(`{"email":"trace@example.com","password":"correct horse battery","full_name":"Trace Test"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", "00-"+traceID+"-b7ad6b7169203331-01")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("register returned %d: %s", rec.Code, rec.Body)
	}

	if evs := flows.Events(); len(evs) != 1 || evs[0].EventType != "identity.user_registered" {
		t.Fatalf("events = %+v, want one identity.user_registered", evs)
	}

	m := httptest.NewRecorder()
	internal.ServeHTTP(m, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	b, _ := io.ReadAll(m.Body)
	body := string(b)
	for _, want := range []string{
		`http_requests_total{method="POST",route="/api/v1/auth/register",status="202"} 1`,
		"http_request_duration_seconds_bucket",
		"db_connections_in_use", "db_connections_max",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("identity-api internal /metrics lacks %q", want)
		}
	}
	if strings.Contains(body, "trace@example.com") {
		t.Error("an email leaked into /metrics")
	}
	if err := telemetry.CheckLabels(obs.Gatherer()); err != nil {
		t.Error(err)
	}
}
