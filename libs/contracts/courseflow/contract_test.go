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
	if !strings.HasPrefix(WithdrawWorkflowID(e, uuid.New()), "withdraw-"+e.String()+"-") {
		t.Error("withdraw id")
	}
	r1, r2 := uuid.New(), uuid.New()
	if c1 := CompleteWorkflowID(e, l, r1); c1 != "complete-"+e.String()+"-"+l.String()+"-"+r1.String() || c1 == CompleteWorkflowID(e, l, r2) {
		t.Error("complete id: each click is its own request, so a refusal is never replayed for a later click")
	}
	if RecheckWorkflowID("publish-x") != "recheck-publish-x" {
		t.Error("recheck id")
	}
}
