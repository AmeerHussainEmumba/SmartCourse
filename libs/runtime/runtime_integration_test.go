//go:build integration

package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/postgres"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// With dependencies: Run connects Postgres and Redis itself, adds their
// readiness checks (fatal), exposes db_* on the
// internal listener, and closes the connections at shutdown.
func TestRun_ConnectsDependenciesAndReportsThemOnTheInternalListener(t *testing.T) {
	env := testenv.Setup(t)
	dsn := env.DB.Dialector.(*postgres.Dialector).Config.DSN
	addr := freeAddr(t)
	cfg := &config.Config{
		Env:       "test",
		Postgres:  config.PostgresConfig{DSN: dsn, MaxOpenConns: 5, MaxIdleConns: 2, SearchPath: "platform,public"},
		Redis:     config.RedisConfig{Auth: config.RedisEndpoint{Addr: env.RDB.Options().Addr}, Queues: config.RedisEndpoint{Addr: env.RDB.Options().Addr}, Cache: config.RedisEndpoint{Addr: env.RDB.Options().Addr}},
		Telemetry: config.TelemetryConfig{MetricsAddr: addr, MetricsEnabled: true, SampleRatio: 1},
	}
	h := &harness{t: t, addr: addr, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	var sawDeps bool
	go func() {
		h.err = runtime.Run(ctx, "it-svc", func(p *runtime.Process) error {
			d := infra.Of(p.Deps)
			sawDeps = d != nil && d.DB != nil && d.Auth != nil && d.Queues != nil && d.Cache != nil && p.Obs != nil
			p.Go("idle", func(ctx context.Context) error { <-ctx.Done(); return nil })
			return nil
		}, runtime.WithConfig(func() (*config.Config, error) { return cfg, nil }), runtime.WithDependencies(infra.Connect), runtime.WithLogger(quiet))
		close(h.done)
	}()
	t.Cleanup(func() { cancel(); <-h.done })

	eventually(t, "ready with both dependencies", func() bool {
		code, m := h.ready()
		checks, _ := m["checks"].(map[string]any)
		return code == 200 && checks["postgres"] == "ok" && checks["redis-auth"] == "ok" && checks["redis-queues"] == "ok" && checks["redis-cache"] == "ok"
	})
	if !sawDeps {
		t.Fatal("the wiring function did not receive connected dependencies")
	}
	var body string
	deadline := time.Now().Add(20 * time.Second)
	for {
		_, body = h.get("/metrics")
		if strings.Contains(body, "db_connections_in_use") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/metrics lacks db_connections_in_use:\n%.600s", body)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Contains(body, "workflow_started_total") {
		t.Error("workflow counters exported without WithWorkflows")
	}
	h.cancel()
	if !h.wait(10*time.Second) || h.err != nil {
		t.Fatalf("Run: %v", h.err)
	}
}
