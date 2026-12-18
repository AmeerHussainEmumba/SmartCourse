package courseflow

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestWorkflowIDs(t *testing.T) {
	s, c := uuid.New(), uuid.New()
	a, b := EnrollWorkflowID(s, c, "k1"), EnrollWorkflowID(s, c, "k2")
	if a == b || a != EnrollWorkflowID(s, c, "k1") || strings.Contains(a, "k1") {
		t.Errorf("enroll ids: %q %q", a, b)
	}
	e, l := uuid.New(), uuid.New()
	if !strings.HasPrefix(WithdrawWorkflowID(e, uuid.New()), "withdraw-"+e.String()+"-") || CompleteWorkflowID(e, l) != "complete-"+e.String()+"-"+l.String() {
		t.Error("withdraw or complete id")
	}
	if RecheckWorkflowID("publish-x") != "recheck-publish-x" {
		t.Error("recheck id")
	}
}
