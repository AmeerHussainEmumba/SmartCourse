//go:build integration

package course_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	coursecontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/course"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// ACCEPTED LIMITATION (security finding S-09, owner decision 2026-11-26,
// docs/plans/week-3-findings-security.md): this test asserts documented
// behaviour, it is not a bug reproducer. Do not "fix" it without reopening
// the decision.
//
// Course-api's instructor writes read the role and status from the auth Redis
// on every request (libs/auth). The window the old token-version check left
// open after a Redis flush (S-09: a suspended instructor's stale token could
// write until a re-seeder ran) is closed: a missing entry never grants access.
//
//   - a suspended instructor's already-issued access token cannot write (401);
//   - after a Redis flush the same token still cannot write (401
//     auth_entry_missing): only a refresh through identity, which reads
//     Postgres, writes the entry again, and it writes the suspended status.
func TestS09_NoWindowAfterARedisFlush(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, nil, "")
	gin.SetMode(gin.TestMode)
	r := gin.New()
	coursecontroller.RegisterRoutes(r.Group("/api/v1"), svc, coursetest.Authenticator(env.RDB))
	instr := coursetest.SeedInstructor(t, env)
	tok := authtest.TokenWithStatus(t, env.RDB, instr, "instructor", "suspended")
	post := func(slug string) *httptest.ResponseRecorder {
		body := `{"title":"T","slug":"` + slug + `"}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/courses", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}
	if got := post("s09-before").Code; got != http.StatusUnauthorized {
		t.Fatalf("a suspended instructor's token must not write: got %d, want 401", got)
	}
	if err := env.RDB.FlushAll(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	rec := post("s09-after-flush")
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "auth_entry_missing") {
		t.Fatalf("after a flush the token must still not write: got %d %s", rec.Code, rec.Body.String())
	}
}
