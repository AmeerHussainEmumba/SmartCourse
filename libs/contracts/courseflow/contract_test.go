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

func TestLifecycleIDsRoundTrip(t *testing.T) {
	c, r := uuid.New(), uuid.New()
	for _, tc := range []struct {
		id                string
		name              string
		del, sys, demoted bool
	}{
		{ArchiveWorkflowID(c, r), ArchiveWorkflowName, false, false, false},
		{SystemArchiveWorkflowID(c, r), ArchiveWorkflowName, false, true, false},
		{DemotionArchiveWorkflowID(c, r), ArchiveWorkflowName, false, true, true},
		{DeleteWorkflowID(c, r), DeleteWorkflowName, true, false, false},
	} {
		name, in, ok := InputFromWorkflowID(c, tc.id)
		if !ok || name != tc.name || in.Delete != tc.del || in.BySystem != tc.sys || in.Demoted != tc.demoted || in.CourseID != c {
			t.Errorf("%s: %v %+v %v", tc.id, name, in, ok)
		}
	}
	if _, _, ok := InputFromWorkflowID(uuid.New(), ArchiveWorkflowID(c, r)); ok {
		t.Error("another course's id")
	}
}

func TestDeleteCategoryWorkflowID(t *testing.T) {
	c, r := uuid.New(), uuid.New()
	id := DeleteCategoryWorkflowID(c, r)
	if id != "category-delete-"+c.String()+"-"+r.String() || id == DeleteCategoryWorkflowID(c, uuid.New()) {
		t.Errorf("category delete id %q", id)
	}
	if _, _, ok := InputFromWorkflowID(c, id); ok {
		t.Error("a category delete id is not a course lifecycle id")
	}
}
