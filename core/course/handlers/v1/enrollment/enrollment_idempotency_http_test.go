//go:build integration

// What this file checks, over real HTTP and real Postgres (RFC §8.1 step 2,
// §15.1; acceptance row P1-3): that POST /enrollments honours Idempotency-Key.
// A retried request with the same key gets the first response back instead of
// the 409 a plain duplicate gets, and ten concurrent requests with one key
// leave exactly one enrollment row.
package enrollment_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	enrollmentcontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/enrollment"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/idempotency"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func newIdempotentEngine(env *testenv.Env) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	idem := idempotency.Middleware(env.DB, idempotency.Options{
		UserID: func(c *gin.Context) (uuid.UUID, bool) {
			id, ok := auth.FromContext(c.Request.Context())
			return id.UserID, ok
		},
	})
	enrollmentcontroller.RegisterRoutes(r.Group("/api/v1"), enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB)), coursetest.Authenticator(env.RDB), idem)
	return r
}

func postEnroll(r *gin.Engine, token, key, courseID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/enrollments", strings.NewReader(`{"course_id":"`+courseID+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(idempotency.Header, key)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func enrollmentRows(t *testing.T, env *testenv.Env, studentID uuid.UUID) int {
	t.Helper()
	var n int
	if err := env.DB.Raw(`SELECT count(*) FROM enrollments WHERE student_id = ?`, studentID).Scan(&n).Error; err != nil {
		t.Fatalf("count enrollments: %v", err)
	}
	return n
}

func TestPostEnroll_SameKeyTwice_ReplaysFirstResponse(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	r := newIdempotentEngine(env)
	courseID := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)
	token, _ := coursetest.IssueToken(t, studentID, "student")

	first := postEnroll(r, token, "enroll-1", courseID.String())
	second := postEnroll(r, token, "enroll-1", courseID.String())
	if first.Code != http.StatusAccepted {
		t.Fatalf("first: %d %s", first.Code, first.Body.String())
	}
	if second.Code != http.StatusAccepted || second.Header().Get(idempotency.ReplayedHeader) != "true" {
		t.Fatalf("retry: %d replayed=%q body=%s; want the stored 202", second.Code, second.Header().Get(idempotency.ReplayedHeader), second.Body.String())
	}
	if second.Body.String() != first.Body.String() {
		t.Fatalf("the retry's body %s differs from the first %s: a retried key must return the same enrollment id", second.Body.String(), first.Body.String())
	}
	if first.Header().Get("Location") == "" || second.Header().Get("Location") != first.Header().Get("Location") {
		t.Fatalf("Location: first %q, retry %q, want the same status URL", first.Header().Get("Location"), second.Header().Get("Location"))
	}
	if n := enrollmentRows(t, env, studentID); n != 1 {
		t.Fatalf("%d enrollment rows, want 1", n)
	}

	// A new key for the same course is a genuine duplicate and is still refused.
	if third := postEnroll(r, token, "enroll-2", courseID.String()); third.Code != http.StatusConflict {
		t.Fatalf("duplicate under a new key: %d want 409", third.Code)
	}
}

func TestPostEnroll_TenConcurrentSameKey_OneRow(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	r := newIdempotentEngine(env)
	courseID := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)
	token, _ := coursetest.IssueToken(t, studentID, "student")

	codes := make([]int, 10)
	var wg sync.WaitGroup
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i] = postEnroll(r, token, "enroll-race", courseID.String()).Code
		}()
	}
	wg.Wait()
	created := 0
	for _, c := range codes {
		switch c {
		case http.StatusAccepted:
			created++
		case http.StatusConflict:
		default:
			t.Errorf("unexpected status %d in %v", c, codes)
		}
	}
	if created == 0 {
		t.Fatalf("no request got the 201: %v", codes)
	}
	if n := enrollmentRows(t, env, studentID); n != 1 {
		t.Fatalf("%d enrollment rows after 10 concurrent requests, want 1 (%v)", n, codes)
	}
}

// The row-count test above allows 409 and does not look at bodies. This one
// pins the rest of the RFC §15.1 / DR-023 promise: exactly one request runs,
// none gets a 5xx, and every caller ends up with the one stored response, byte
// for byte. A caller that arrives while the owner is in flight is answered 409
// with Retry-After (never a second execution), so each worker retries on 409
// the way a client honouring Retry-After does.
func TestPostEnroll_TenConcurrentSameKeySameBody_OneExecutionOneStoredResponse(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	r := newIdempotentEngine(env)
	courseID := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)
	token, _ := coursetest.IssueToken(t, studentID, "student")

	const workers = 10
	first := make([]int, workers)
	final := make([]*httptest.ResponseRecorder, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for attempt := 0; attempt < 50; attempt++ {
				rec := postEnroll(r, token, "enroll-race-bytes", courseID.String())
				if attempt == 0 {
					first[i] = rec.Code
				}
				final[i] = rec
				if rec.Code != http.StatusConflict {
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
		}()
	}
	wg.Wait()

	for i, code := range first {
		if code >= 500 {
			t.Errorf("worker %d got %d on its first request; none may get a 5xx", i, code)
		}
	}
	if n := enrollmentRows(t, env, studentID); n != 1 {
		t.Fatalf("%d enrollment rows, want exactly one execution (first-round codes %v)", n, first)
	}
	owner := -1
	for i, rec := range final {
		if rec == nil || rec.Code != http.StatusAccepted {
			t.Fatalf("worker %d ended with %v, want the stored 202", i, rec)
		}
		if rec.Header().Get(idempotency.ReplayedHeader) != "true" {
			if owner >= 0 {
				t.Fatalf("workers %d and %d both executed the handler", owner, i)
			}
			owner = i
		}
	}
	if owner < 0 {
		t.Fatal("no worker executed the handler")
	}
	want := final[owner]
	for i, rec := range final {
		if rec.Body.String() != want.Body.String() {
			t.Errorf("worker %d body %q != owner's %q", i, rec.Body.String(), want.Body.String())
		}
		if rec.Header().Get("Content-Type") != want.Header().Get("Content-Type") {
			t.Errorf("worker %d Content-Type %q != owner's %q", i, rec.Header().Get("Content-Type"), want.Header().Get("Content-Type"))
		}
	}
}

// DR-023: a key reused with a different request is refused (422
// idempotency_key_reused) and runs nothing, whether the first request is
// finished or still being stored.
func TestPostEnroll_SameKeyDifferentBody_Refused(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	r := newIdempotentEngine(env)
	courseA := enrollmenttest.SeedCourse(t, env, nil)
	courseB := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)
	token, _ := coursetest.IssueToken(t, studentID, "student")

	if rec := postEnroll(r, token, "enroll-reuse", courseA.String()); rec.Code != http.StatusAccepted {
		t.Fatalf("first: %d %s", rec.Code, rec.Body.String())
	}
	rec := postEnroll(r, token, "enroll-reuse", courseB.String())
	if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "idempotency_key_reused") {
		t.Fatalf("same key, different body: %d %s; want 422 idempotency_key_reused", rec.Code, rec.Body.String())
	}
	if n := enrollmentRows(t, env, studentID); n != 1 {
		t.Fatalf("%d enrollment rows, want 1: the refused request must not enroll", n)
	}
}
