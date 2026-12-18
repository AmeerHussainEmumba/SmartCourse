package identityflow_test

import (
	"os/exec"
	"strings"
	"testing"
)

// The workflows that use this contract run in the orchestrator, which links no
// database code; this test keeps the contract itself free of data access: the
// package may import no other package of this repository except libs/eventflow
// and no database, cache or messaging client (ADR-0037, ADR-0039). It checks the
// package's own imports: the libs it is allowed to use are reviewed as libraries.
func TestWorkflowImportsNoServiceOrDataAccessCode(t *testing.T) {
	out, err := exec.Command("go", "list", "-f", `{{range .Imports}}{{println .}}{{end}}`, ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	const repo = "github.com/AmeerHussainEmumba/SmartCourse/"
	for _, pkg := range strings.Fields(string(out)) {
		if pkg == repo+"libs/eventflow" {
			continue
		}
		for _, bad := range []string{
			repo, "gorm.io/", "github.com/jackc/pgx", "github.com/redis/go-redis",
			"github.com/twmb/franz-go", "go.mongodb.org/", "github.com/hibiken/asynq",
		} {
			if strings.HasPrefix(pkg, bad) {
				t.Errorf("identityflow imports %s", pkg)
			}
		}
	}
}
