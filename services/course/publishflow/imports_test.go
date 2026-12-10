package publishflow_test

import (
	"os/exec"
	"strings"
	"testing"
)

// The workflow runs in course-worker beside the database code, so nothing but
// this test keeps it deterministic and free of data access: the package may
// import no other package of this repository and no database, cache or
// messaging client (ADR-0036; the old services/publishing module enforced this
// with its own go.mod).
func TestWorkflowImportsNoServiceOrDataAccessCode(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	const self = "github.com/AmeerHussainEmumba/SmartCourse/services/course/publishflow"
	for _, pkg := range strings.Fields(string(out)) {
		if pkg == self {
			continue
		}
		for _, bad := range []string{
			"github.com/AmeerHussainEmumba/SmartCourse/",
			"gorm.io/", "github.com/jackc/pgx", "github.com/redis/go-redis",
			"github.com/twmb/franz-go", "go.mongodb.org/", "github.com/hibiken/asynq",
		} {
			if strings.HasPrefix(pkg, bad) {
				t.Errorf("publishflow imports %s", pkg)
			}
		}
	}
}
