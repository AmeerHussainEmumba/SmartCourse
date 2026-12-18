package publishflow

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestWorkflowIDs(t *testing.T) {
	d, r := uuid.New(), uuid.New()
	id := WorkflowID(d, r)
	if !strings.HasPrefix(id, "publish-"+d.String()+"-") || !strings.HasSuffix(id, r.String()) {
		t.Errorf("WorkflowID = %q", id)
	}
	if WorkflowID(d, uuid.New()) == id {
		t.Error("a new request must get a new workflow id")
	}
	if ReleaseWorkflowID(id) != "release-"+id {
		t.Errorf("ReleaseWorkflowID = %q", ReleaseWorkflowID(id))
	}
	seen := map[string]bool{}
	for _, n := range ActivityNames() {
		if seen[n] {
			t.Errorf("duplicate activity %s", n)
		}
		seen[n] = true
	}
}
