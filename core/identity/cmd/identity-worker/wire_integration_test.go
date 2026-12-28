//go:build integration

package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"

	identityjobs "github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/core/identity/jobs/linkmail"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/asynqx"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/runtime"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func get(url string) (int, string) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// startWorker runs the worker's real wiring (runtime.Run + wire) against real
// Postgres (as svc_identity) and Redis. Temporal is unreachable (127.0.0.1:1),
// which must degrade readiness and nothing else. It returns the internal
// listener's base URL.
func startWorker(t *testing.T, env *testenv.Env) string {
	t.Helper()
	intAddr := freeAddr(t)
	t.Setenv("POSTGRES_DSN", env.ServiceDSN(t, "identity"))
	t.Setenv("POSTGRES_SEARCH_PATH", "identity,public")
	t.Setenv("REDIS_AUTH_ADDR", env.RDB.Options().Addr)
	t.Setenv("REDIS_QUEUES_ADDR", env.RDB.Options().Addr)
	t.Setenv("REDIS_CACHE_ADDR", env.RDB.Options().Addr)
	t.Setenv("MINIO_ENDPOINT", "unused:9000")
	t.Setenv("MINIO_ACCESS_KEY_ID", "unused")
	t.Setenv("MINIO_SECRET_ACCESS_KEY", "unused")
	t.Setenv("ARGON2_MEMORY_KIB", "8192")
	t.Setenv("ARGON2_ITERATIONS", "1")
	t.Setenv("ARGON2_PARALLELISM", "1")
	t.Setenv("TEMPORAL_HOST_PORT", "127.0.0.1:1")                                    // unreachable: must degrade readiness and nothing else
	t.Setenv("TEMPORAL_PAYLOAD_KEY", "bW90LWEtcmVhbC1rZXktanVzdC0zMi1ieXRlcy0hISE=") // the payload codec key (ADR-0038)
	t.Setenv("METRICS_HTTP_ADDR", intAddr)
	t.Setenv("OTEL_SDK_DISABLED", "true")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runtime.Run(ctx, "identity-worker", wire, options()...)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(40 * time.Second):
			t.Error("identity-worker did not stop")
		}
	})
	base := "http://" + intAddr
	eventually(t, "readiness to answer", func() bool { code, _ := get(base + "/health/ready"); return code == 200 })
	return base
}

// The worker's components run in one process: an enqueued signup cleanup
// deletes an expired signup and an enqueued flow_results prune deletes an old
// row and keeps a recent one, while Temporal being unreachable shows up as
// degraded, never unready. The worker needs no Kafka and hosts no Temporal
// worker (ADR-0039).
func TestIdentityWorker_RunsItsJobsAndAnUnreachableTemporalDoesNotStopThem(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "identity")

	// Fixtures: a signup whose link expired, and an old and a recent flow_results row.
	uid := uuid.New()
	if err := db.Exec(`INSERT INTO users (id, email, status) VALUES (?, 'late@example.com', 'pending')`, uid).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO email_verification_tokens (user_id, token_hash, created_at) VALUES (?, 'h', now() - interval '2 days')`, uid).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO flow_results (key, result, created_at) VALUES ('old', '{}', now() - interval '8 days'), ('recent', '{}', now())`).Error; err != nil {
		t.Fatal(err)
	}

	base := startWorker(t, env)

	// Jobs: the Asynq servers are up and run a job when its task is enqueued.
	c := asynqx.NewClient(asynqx.RedisClient(env.RDB.Options().Addr, "", 0), asynqx.WithNamespace("identity"))
	defer c.Close()
	if _, err := c.Enqueue(context.Background(), asynqx.Job{Type: "identity:cleanup-signups", ID: "wiring-cleanup", Queue: asynqx.QueueLow}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the cleanup to delete the expired signup", func() bool {
		var n int
		env.Owner.Raw(`SELECT count(*) FROM identity.users`).Row().Scan(&n)
		return n == 0
	})
	if _, err := c.Enqueue(context.Background(), asynqx.Job{Type: jobs.TypeFlowResultsPrune, ID: "wiring-prune", Queue: asynqx.QueueLow}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the prune to delete the old flow_results row", func() bool {
		var n int
		env.Owner.Raw(`SELECT count(*) FROM identity.flow_results WHERE key = 'old'`).Row().Scan(&n)
		return n == 0
	})
	var kept int
	env.Owner.Raw(`SELECT count(*) FROM identity.flow_results WHERE key = 'recent'`).Row().Scan(&kept)
	if kept != 1 {
		t.Error("the prune deleted a recent row")
	}

	// Archived link mails: a link mail Asynq archived without its handler (a
	// lease expiry) is deleted by the sweep; another archived task is kept.
	// No SMTP is configured, so nothing consumes the critical queue.
	raw := asynq.NewInspector(asynqx.RedisClient(env.RDB.Options().Addr, "", 0))
	defer raw.Close()
	insp := asynqx.NewInspector(asynqx.RedisClient(env.RDB.Options().Addr, "", 0), asynqx.WithNamespace("identity"))
	defer insp.Close()
	for id, typ := range map[string]string{"archived-link": linkmail.TaskSendLink, "archived-other": "identity:other"} {
		if _, err := c.Enqueue(context.Background(), asynqx.Job{Type: typ, ID: id, Queue: asynqx.QueueCritical, Payload: []byte(`{"token":"t"}`)}); err != nil {
			t.Fatal(err)
		}
		if err := raw.ArchiveTask("identity:critical", id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Enqueue(context.Background(), asynqx.Job{Type: identityjobs.TaskSweepArchivedLinks, ID: "wiring-sweep", Queue: asynqx.QueueLow}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the sweep to delete the archived link mail", func() bool {
		_, found, err := insp.TaskState(asynqx.QueueCritical, "archived-link")
		return err == nil && !found
	})
	if s, found, err := insp.TaskState(asynqx.QueueCritical, "archived-other"); err != nil || !found || s != "archived" {
		t.Errorf("the other archived task = %q found=%v err=%v, want it left archived", s, found, err)
	}

	// Readiness: Postgres and Redis ok (fatal), Temporal unreachable but non-fatal;
	// no Kafka check at all, the worker publishes nothing.
	code, body := get(base + "/health/ready")
	if code != 200 || !strings.Contains(body, `"degraded"`) || !strings.Contains(body, `"temporal":"failed"`) ||
		!strings.Contains(body, `"postgres":"ok"`) || !strings.Contains(body, `"redis-auth":"ok"`) || strings.Contains(body, "kafka") {
		t.Errorf("ready = %d %s", code, body)
	}
	// The worker hosts no workflow: no workflow counters on its /metrics.
	if code, m := get(base + "/metrics"); code != 200 || strings.Contains(m, "workflow_started_total") {
		t.Errorf("internal /metrics = %d, exports workflow counters it should not (hosts no workflow)", code)
	}
}
