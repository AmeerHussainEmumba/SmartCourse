//go:build integration

// identity-api with telemetry wired the way wire.go does it: a signup queues
// its link mail, and /metrics exposes the route-template RED series and the DB
// gauges. That a trace continues into the workflows and the published events is
// the end-to-end suite's check (E02), which has a real Temporal.
package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/test/identitytest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/telemetry"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestIdentityAPI_SignupQueuesTheMailAndExposesMetrics(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")
	deps := &infra.Dependencies{DB: db, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}
	cfg := &config.Config{
		Env:     "test",
		JWT:     identitytest.JWT(t),
		Session: identitytest.Session(),
		Argon:   identitytest.Argon(),
		Telemetry: config.TelemetryConfig{
			OTLPEndpoint: "jaeger:4318", SampleRatio: 1, MetricsEnabled: true,
		},
	}
	exp := tracetest.NewInMemoryExporter()
	obs := deps.Observe(context.Background(), cfg, infra.ObserveOptions{Service: "identity-api", SpanExporter: exp})
	t.Cleanup(func() { obs.Shutdown(context.Background()) })

	kit := identitytest.New(t, db, env.RDB)
	r, err := newRouter(cfg, deps, obs, kit.Flows, kit.Queue)
	if err != nil {
		t.Fatal(err)
	}
	// /metrics is the internal listener's (libs/runtime), not the public router's.
	health := runtime.NewHealth()
	health.Started()
	internal := runtime.NewInternalServer("127.0.0.1:0", obs.MetricsHandler(), health).Handler

	const traceID = "0af7651916cd43dd8448eb211c80319c"
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/register",
		strings.NewReader(`{"email":"trace@example.com"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", "00-"+traceID+"-b7ad6b7169203331-01")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("register returned %d: %s", rec.Code, rec.Body)
	}

	if len(kit.Queue.Jobs) != 1 {
		t.Fatalf("queued jobs = %d, want the one link mail", len(kit.Queue.Jobs))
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
