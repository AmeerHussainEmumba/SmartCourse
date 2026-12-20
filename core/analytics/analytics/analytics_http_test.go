//go:build integration

// What this file checks, against a real gin.Engine and real Postgres (RFC
// §18.2): that RegisterRoutes actually boots without panicking (this
// repo's first HTTP-level test tier — a router-registration panic found
// live elsewhere in this project would never have been caught by any
// Service-level test, only by actually starting the server), that
// GET /analytics/platform requires a signed-in user (the access token and
// its authorization entries in Redis), and that a real HTTP
// request returns a real seeded snapshot row's data end to end through
// routing, middleware, and JSON serialization — not just what Service
// returns when called directly in Go.
package analytics_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/core/analytics/analytics"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
)

// newTestEngine registers the routes behind an Authenticator that reads the
// authorization entries from rdb (the test's own Redis).
func newTestEngine(t *testing.T, svc *analytics.Service, rdb *redis.Client) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	api := r.Group("/api/v1")
	analytics.RegisterRoutes(api, svc, authtest.Authenticator(rdb))
	return r
}

func TestRegisterRoutes_BootsWithoutPanicking(t *testing.T) {
	env := setup(t)
	svc := analytics.NewService(analytics.NewRepository(env.DB))
	_ = newTestEngine(t, svc, env.RDB) // the test is that this line doesn't panic
}

func TestGetPlatformSnapshot_NoAuthHeader_Rejected(t *testing.T) {
	env := setup(t)
	svc := analytics.NewService(analytics.NewRepository(env.DB))
	r := newTestEngine(t, svc, env.RDB)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/analytics/platform", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with no Authorization header, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestGetPlatformSnapshot_RealRequest_ReflectsSeededRow(t *testing.T) {
	env := setup(t)
	svc := analytics.NewService(analytics.NewRepository(env.DB))
	r := newTestEngine(t, svc, env.RDB)

	// Seed a real platform_snapshot row directly, same as
	// service_integration_test.go's own convention for this module.
	if err := env.DB.Exec(`
		INSERT INTO platform_snapshot (id, total_students, total_instructors, total_courses_published, avg_courses_per_student, updated_at)
		VALUES (true, 7, 2, 3, 1.5, now())
	`).Error; err != nil {
		t.Fatalf("seed platform_snapshot: %v", err)
	}

	token := authtest.Token(t, env.RDB, uuid.New(), "instructor")

	req := httptest.NewRequest(http.MethodGet, "/api/v1/analytics/platform", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var body struct {
		TotalStudents         float64 `json:"total_students"`
		TotalInstructors      float64 `json:"total_instructors"`
		TotalCoursesPublished float64 `json:"total_courses_published"`
		AvgCoursesPerStudent  float64 `json:"avg_courses_per_student"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if body.TotalStudents != 7 || body.TotalInstructors != 2 || body.TotalCoursesPublished != 3 || body.AvgCoursesPerStudent != 1.5 {
		t.Fatalf("expected response to reflect the seeded row (7,2,3,1.5), got %+v", body)
	}
}

// TestGetCourseStats_RealRequest_ReflectsSeededRow is the HTTP-level
// counterpart to service_integration_test.go's GetCourseStats coverage —
// GET /analytics/courses/{id} previously didn't exist at all.
func TestGetCourseStats_RealRequest_ReflectsSeededRow(t *testing.T) {
	env := setup(t)
	svc := analytics.NewService(analytics.NewRepository(env.DB))
	r := newTestEngine(t, svc, env.RDB)
	courseID := uuid.Must(uuid.NewV7())

	if err := env.DB.Exec(`
		INSERT INTO course_stats (course_id, total_enrollments, active_enrollments, completions, completion_rate, avg_completion_s)
		VALUES (?, 10, 4, 6, 0.6, 3600)
	`, courseID).Error; err != nil {
		t.Fatalf("seed course_stats: %v", err)
	}

	instructorID := uuid.New()
	if err := env.DB.Exec(`INSERT INTO course_mirror (course_id, published, instructor_id) VALUES (?, true, ?)`, courseID, instructorID).Error; err != nil {
		t.Fatalf("seed course_mirror: %v", err)
	}
	token := authtest.Token(t, env.RDB, instructorID, "instructor")

	req := httptest.NewRequest(http.MethodGet, "/api/v1/analytics/courses/"+courseID.String(), nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var body struct {
		TotalEnrollments  float64 `json:"total_enrollments"`
		ActiveEnrollments float64 `json:"active_enrollments"`
		Completions       float64 `json:"completions"`
		CompletionRate    float64 `json:"completion_rate"`
		AvgCompletionS    float64 `json:"avg_completion_s"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if body.TotalEnrollments != 10 || body.ActiveEnrollments != 4 || body.Completions != 6 || body.CompletionRate != 0.6 || body.AvgCompletionS != 3600 {
		t.Fatalf("expected response to reflect the seeded row, got %+v", body)
	}
}
