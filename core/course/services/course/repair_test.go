package course

import (
	"testing"

	"github.com/google/uuid"

	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
)

func TestEvictable(t *testing.T) {
	cases := []struct {
		name       string
		st         courserepo.CacheKeyState
		keyVersion int
		want       bool
	}{
		{"deleted course", courserepo.CacheKeyState{}, 1, true},
		{"archived course", courserepo.CacheKeyState{Known: true, Archived: true, PublishedNumber: 2}, 2, true},
		{"unpublished, nothing in flight", courserepo.CacheKeyState{Known: true}, 1, true},
		{"unpublished, key's version is publishing", courserepo.CacheKeyState{Known: true, KeyPublishing: true}, 1, false},
		{"published version's own key", courserepo.CacheKeyState{Known: true, PublishedNumber: 2}, 2, false},
		{"superseded version", courserepo.CacheKeyState{Known: true, PublishedNumber: 2}, 1, true},
		{"version not promoted yet", courserepo.CacheKeyState{Known: true, PublishedNumber: 2}, 3, false},
	}
	for _, c := range cases {
		if got := evictable(c.st, c.keyVersion); got != c.want {
			t.Errorf("%s: evictable = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestParseDetailKey_InvertsCacheKeyForVersion(t *testing.T) {
	id := uuid.New()
	got, n, ok := parseDetailKey(cacheKeyForVersion(id, 12))
	if !ok || got != id || n != 12 {
		t.Fatalf("parse = %v %d %v", got, n, ok)
	}
	for _, bad := range []string{
		"", "course:detail:", "course:detail:x:v1", "course:detail:" + id.String(), "course:detail:" + id.String() + ":v0",
		"course:detail:" + id.String() + ":v-1", "course:detail:" + id.String() + ":v01", "course:outline:" + id.String() + ":v1",
	} {
		if _, _, ok := parseDetailKey(bad); ok {
			t.Errorf("parseDetailKey(%q) accepted", bad)
		}
	}
}

func TestSameDetail_IgnoresTheCourseBlockOnly(t *testing.T) {
	base := `{"course":{"id":"a","enrollment_count":1},"version":{"id":"v","state":"ready","title":"T","description":"","tags":[]},"modules":[]}`
	liveCounter := `{"course":{"id":"a","enrollment_count":99},"version":{"id":"v","state":"ready","title":"T","description":"","tags":[]},"modules":[]}`
	otherTitle := `{"course":{"id":"a","enrollment_count":1},"version":{"id":"v","state":"ready","title":"X","description":"","tags":[]},"modules":[]}`
	if !sameDetail([]byte(base), []byte(liveCounter)) {
		t.Error("a different live counter must not count as drift")
	}
	if sameDetail([]byte(base), []byte(otherTitle)) {
		t.Error("a different version title must count as drift")
	}
	if sameDetail([]byte("{not json"), []byte(base)) {
		t.Error("unparsable entry must count as drift")
	}
}
