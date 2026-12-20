//go:build integration

package securitytest_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
)

// A Redis flush (sequence doc, flow 2): every authorization entry is gone, so
// course-api refuses every token with 401 auth_entry_missing and a Retry-After
// (spread 1 to 5 s), never a 5xx and never letting a request through
// unchecked. Once identity writes the entries again (a refresh), the same user
// works with no new login.
func TestCourseAPI_AfterARedisFlush_RefusesUntilTheEntriesAreBack(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	id := w.actors[instrA].id
	create := func(token string) (int, string, string) {
		rec := w.doRaw(token, "POST", "/api/v1/courses", map[string]any{
			"title": "Flush", "slug": "flush-" + strings.ToLower(uuid.NewString()[:8]),
		})
		return rec.Code, rec.Body.String(), rec.Header().Get("Retry-After")
	}
	tok := w.actors[instrA].token
	if code, body, _ := create(tok); !okStatus(code) {
		t.Fatalf("before the flush: want success, got %d %s", code, body)
	}
	if err := w.env.RDB.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	code, body, retry := create(tok)
	if code != 401 || !strings.Contains(body, `"code":"auth_entry_missing"`) || retry == "" {
		t.Fatalf("after a flush: want 401 auth_entry_missing with Retry-After, got %d %s (Retry-After %q)", code, body, retry)
	}
	assertNoInternalLeak(t, "flush", w.doRaw(tok, "POST", "/api/v1/courses", map[string]any{"title": "x", "slug": "flush-leak"}))

	// Identity's refresh writes the entries again (a new session id here).
	fresh := authtest.Token(t, w.env.RDB, id, "instructor")
	if code, body, _ := create(fresh); !okStatus(code) {
		t.Fatalf("after the entries are back: want success, got %d %s", code, body)
	}
}
