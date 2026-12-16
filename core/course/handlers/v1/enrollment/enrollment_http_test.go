//go:build integration

// What this file checks, against a real gin.Engine and real Postgres (RFC
// §18.2): that this module's routes actually boot, that request binding
// enforces EnrollRequest's validation tags over real HTTP (not just that
// the struct has binding tags), and that RequireAuth is actually wired
// onto this route group — none of which any Service-level integration
// test in this package can catch, since those call Service methods
// directly and never go through handler.go's BindJSON/route dispatch at
// all. First test in this module to boot a real gin.Engine; see
// docs/guides/testing.md for the new HTTP-level tier this establishes.
package enrollment_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	enrollmentcontroller "github.com/AmeerHussainEmumba/SmartCourse/core/course/controllers/v1/enrollment"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func testJWTCfg() config.JWTConfig {
	return config.JWTConfig{
		SigningKey:      "test-signing-key-at-least-32-bytes-long!!",
		AccessTokenTTL:  15 * time.Minute,
		RefreshTokenTTL: 7 * 24 * time.Hour,
		Issuer:          "smartcourse-test",
	}
}

// newTestEngine boots the real router the same way core/course/cmd/course-api does
// (core/course/cmd/course-api's registerRoutes), just scoped to this one module — this
// call succeeding at all is the regression test for the class of bug that
// bit core/course/course live: two routes sharing a path depth with
// conflicting gin wildcard names panics at exactly this point, not later.
func newTestEngine(svc *enrollmentsvc.Service) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	api := r.Group("/api/v1")
	enrollmentcontroller.RegisterRoutes(api, svc, testJWTCfg())
	return r
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func doRequest(t *testing.T, r *gin.Engine, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode request body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func TestEnrollmentRoutes_RegisterRoutesBootsCleanly(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	// newTestEngine itself panics on a route-registration conflict —
	// reaching this line at all is the assertion.
	_ = newTestEngine(svc)
}

func TestEnrollmentRoutes_PostEnroll_NoAuthHeader_Returns401(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	r := newTestEngine(svc)

	rec := doRequest(t, r, http.MethodPost, "/api/v1/enrollments", "", apiv1.EnrollRequest{CourseID: uuid.New().String()})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with no Authorization header, got %d: %s", rec.Code, rec.Body.String())
	}
	var body errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if body.Code != "unauthorized" {
		t.Fatalf("expected code 'unauthorized', got %q", body.Code)
	}
}

func TestEnrollmentRoutes_PostEnroll_MissingCourseID_Returns400(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	r := newTestEngine(svc)

	studentID := enrollmenttest.SeedStudent(t, env)
	token, err := auth.IssueAccessToken(testJWTCfg(), studentID, "student", 1)
	if err != nil {
		t.Fatalf("IssueAccessToken: %v", err)
	}

	// course_id omitted entirely — EnrollRequest's `binding:"required,uuid"` must reject this.
	rec := doRequest(t, r, http.MethodPost, "/api/v1/enrollments", token, map[string]any{})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing course_id, got %d: %s", rec.Code, rec.Body.String())
	}

	// course_id present but not a valid UUID — same binding tag, different violation.
	rec = doRequest(t, r, http.MethodPost, "/api/v1/enrollments", token, map[string]any{"course_id": "not-a-uuid"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed course_id, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestEnrollmentRoutes_FullAuthenticatedRoundTrip proves routing, binding,
// RequireAuth, the real Service, and response serialization all work
// together over a real HTTP request/response — not just that each layer
// passes its own tests in isolation.
func TestEnrollmentRoutes_FullAuthenticatedRoundTrip(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(flowtest.Runner(env.DB))
	r := newTestEngine(svc)

	courseID := enrollmenttest.SeedCourse(t, env, nil)
	studentID := enrollmenttest.SeedStudent(t, env)
	token, err := auth.IssueAccessToken(testJWTCfg(), studentID, "student", 1)
	if err != nil {
		t.Fatalf("IssueAccessToken: %v", err)
	}

	rec := doRequest(t, r, http.MethodPost, "/api/v1/enrollments", token, apiv1.EnrollRequest{CourseID: courseID.String()})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on a started enroll, got %d: %s", rec.Code, rec.Body.String())
	}
	var created apiv1.EnrollmentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created enrollment: %v", err)
	}
	if created.CourseID != courseID.String() || created.Status != "pending" || created.ID == "" {
		t.Fatalf("unexpected 202 response: %+v", created)
	}
	if loc := rec.Header().Get("Location"); loc != "/api/v1/enrollments/"+created.ID {
		t.Fatalf("Location = %q, want the status URL of the enrollment", loc)
	}

	// Confirm it actually landed in Postgres, not just in the HTTP response echo.
	var count int64
	if err := env.DB.Raw(`SELECT count(*) FROM enrollments WHERE id = ? AND student_id = ? AND course_id = ?`,
		created.ID, studentID, courseID).Row().Scan(&count); err != nil {
		t.Fatalf("read back enrollment: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected the enrollment created over HTTP to exist in Postgres, found %d matching rows", count)
	}

	// The status read answers from the row once the workflow has created it.
	rec = doRequest(t, r, http.MethodGet, "/api/v1/enrollments/"+created.ID, token, nil)
	var polled apiv1.EnrollmentResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &polled) != nil || polled.Status != "active" || polled.CourseID != courseID.String() {
		t.Fatalf("GET /enrollments/{id} = %d %s, want 200 active", rec.Code, rec.Body.String())
	}

	// GET /enrollments (listMine) over the same real engine confirms the read path too.
	rec = doRequest(t, r, http.MethodGet, "/api/v1/enrollments", token, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from listMine, got %d: %s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Items []apiv1.EnrollmentResponse `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("unmarshal list response: %v", err)
	}
	found := false
	for _, item := range listResp.Items {
		if item.ID == created.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected the just-created enrollment to appear in GET /enrollments, got %+v", listResp.Items)
	}
}
