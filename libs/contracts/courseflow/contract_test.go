package courseflow

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestWorkflowIDs(t *testing.T) {
	s, c := uuid.New(), uuid.New()
	a, b := EnrollmentID(s, c, "k1"), EnrollmentID(s, c, "k2")
	if a == b || a != EnrollmentID(s, c, "k1") || a == EnrollmentID(uuid.New(), c, "k1") || a == EnrollmentID(s, uuid.New(), "k1") {
		t.Errorf("enrollment ids: %s %s", a, b)
	}
	if id := EnrollWorkflowID(a); id != "enroll-"+a.String() || strings.Contains(id, "k1") {
		t.Errorf("enroll workflow id %q", id)
	}
	e, l := uuid.New(), uuid.New()
	if WithdrawWorkflowID(e) != "withdraw-"+e.String() || RemoveWorkflowID(e) != "remove-"+e.String() {
		t.Error("withdraw and remove ids: one per enrollment and kind")
	}
	if c1 := CompleteWorkflowID(e, l); c1 != "complete-"+e.String()+"-"+l.String() {
		t.Error("complete id: the enrollment and the last lesson")
	}
	at := time.Date(2026, 12, 28, 10, 0, 0, 123456000, time.UTC)
	if u := UnarchiveWorkflowID(c, at); u != "unarchive-"+c.String()+"-1798452000123456" || u == UnarchiveWorkflowID(c, at.Add(time.Microsecond)) {
		t.Errorf("unarchive id %q: one per archived period", u)
	}
	if _, _, ok := InputFromWorkflowID(c, UnarchiveWorkflowID(c, at)); ok {
		t.Error("an unarchive id is not an archive or delete id")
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
	c := uuid.New()
	id := DeleteCategoryWorkflowID(c)
	if id != "category-delete-"+c.String() || id == DeleteCategoryWorkflowID(uuid.New()) {
		t.Errorf("category delete id %q", id)
	}
	if _, _, ok := InputFromWorkflowID(c, id); ok {
		t.Error("a category delete id is not a course lifecycle id")
	}
}
