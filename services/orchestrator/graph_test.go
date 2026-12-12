package orchestrator_test

import (
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

// The orchestrator has no database access (ADR-0039): the binary links no Postgres
// driver, none of this repository's database, cache or infra connector packages,
// no Redis client, and no service module. scripts/check-link-graph.sh enforces the
// same rule in CI; this test makes it fail in a plain `go test` too, so a change
// that adds a database dependency is caught where it is written.
//
// That includes gorm itself: the producer side of libs/eventing, libs/eventbus and
// libs/eventflow is split from the code that runs a handler or a step in a database
// transaction (eventing/delivery, eventbus/consume, eventflow/step), so no gorm
// package is linked at all. database/sql from the standard library does appear
// (Prometheus's collectors import it); it is not a driver.
func TestOrchestratorWorkerLinksNoDatabaseAccess(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go is not on PATH")
	}
	cmd := exec.Command("go", "list", "-deps", "./cmd/orchestrator-worker")
	cmd.Env = append(cmd.Environ(), "GOWORK=off")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	const mod = `github\.com/AmeerHussainEmumba/SmartCourse/`
	forbidden := regexp.MustCompile(`^(` + mod + `services/(identity|course|analytics|audit|notification)(/|$)|` + mod + `libs/(db|cache|auth|idempotency|asynqx|jobs)(/|$)|` + mod + `libs/infra$|github\.com/jackc/|gorm\.io/|github\.com/redis/|github\.com/go-redis/)`)
	var hits []string
	for _, pkg := range strings.Fields(string(out)) {
		if forbidden.MatchString(pkg) {
			hits = append(hits, pkg)
		}
	}
	if len(hits) > 0 {
		t.Fatalf("orchestrator-worker links packages it must not (it has no database access):\n  %s", strings.Join(hits, "\n  "))
	}
}
