package publishflow_test

import (
	"os/exec"
	"strings"
	"testing"
)

// The workflow runs in course-worker beside the database code, so nothing but this
// test keeps it deterministic and free of data access: the package may import no
// other package of this repository except libs/eventflow (the publish step)
// publish step and the database-free parts of a flow) and no database, cache or
// messaging client (ADR-0036, ADR-0037; the old services/publishing module
// enforced this with its own go.mod). It checks the package's own imports: the
// libs it is allowed to use are reviewed as libraries.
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
				t.Errorf("publishflow imports %s", pkg)
			}
		}
	}
}
