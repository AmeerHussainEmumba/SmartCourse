//go:build integration

// What this file checks: the real registerRoutes boots against real Postgres
// and Redis without a route-shape panic (every /courses/<param> route shares
// one wildcard name), the public catalogue answers without a token, and the
// authoring routes need an instructor.
package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func bootEngine(t *testing.T) (*gin.Engine, *testenv.Env) {
	t.Helper()
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	gin.SetMode(gin.TestMode)
	r := gin.New()
	cfg := &config.Config{JWT: authtest.JWT()}
	registerRoutes(r, &infra.Dependencies{DB: env.DB, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}, cfg, nil, nil, nil)
	return r, env
}

func call(r *gin.Engine, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestRegisterRoutes_PublicCatalogueAndGuardedAuthoring(t *testing.T) {
	r, env := bootEngine(t)
	for _, path := range []string{"/api/v1/courses", "/api/v1/courses/search?q=go", "/api/v1/categories"} {
		if w := call(r, "GET", path, "", ""); w.Code != http.StatusOK {
			t.Errorf("GET %s without a token = %d %s, want 200", path, w.Code, w.Body.String())
		}
	}
	if w := call(r, "GET", "/api/v1/courses/no-such-course", "", ""); w.Code != http.StatusNotFound {
		t.Errorf("unknown slug = %d, want 404", w.Code)
	}
	if w := call(r, "POST", "/api/v1/courses", "", "{}"); w.Code != http.StatusUnauthorized {
		t.Errorf("create without a token = %d, want 401", w.Code)
	}
	student := authtest.Token(t, env.RDB, uuid.New(), "student")
	if w := call(r, "POST", "/api/v1/courses", student, "{}"); w.Code != http.StatusForbidden {
		t.Errorf("create as a student = %d, want 403", w.Code)
	}
	admin := authtest.Token(t, env.RDB, uuid.New(), "admin")
	if w := call(r, "POST", "/api/v1/admin/categories", admin, `{"name":"Law"}`); w.Code != http.StatusCreated {
		t.Errorf("admin creates a category = %d %s, want 201", w.Code, w.Body.String())
	}
	if w := call(r, "POST", "/api/v1/admin/categories", student, `{"name":"Law2"}`); w.Code != http.StatusForbidden {
		t.Errorf("student creates a category = %d, want 403", w.Code)
	}
}

// The enrollment and certificate routes are mounted with their guards; the
// public verification needs no token.
func TestRegisterRoutes_EnrollmentAndCertificateRoutes(t *testing.T) {
	r, env := bootEngine(t)
	student := authtest.Token(t, env.RDB, uuid.New(), "student")
	instructor := authtest.Token(t, env.RDB, uuid.New(), "instructor")
	body := `{"course_id":"` + uuid.NewString() + `"}`
	if w := call(r, "POST", "/api/v1/enrollments", instructor, body); w.Code != http.StatusForbidden {
		t.Errorf("enroll as an instructor = %d, want 403", w.Code)
	}
	if w := call(r, "POST", "/api/v1/enrollments", student, body); w.Code != http.StatusBadRequest {
		t.Errorf("enroll without an Idempotency-Key = %d %s, want 400", w.Code, w.Body.String())
	}
	enroll := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/api/v1/enrollments", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+student)
		req.Header.Set("Idempotency-Key", uuid.NewString())
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w
	}
	if w := enroll(body); w.Code != http.StatusConflict {
		t.Errorf("enroll in a course that does not exist = %d %s, want 409 at once", w.Code, w.Body.String())
	}
	c, _ := coursetest.Course(t, env.DB, uuid.New(), "Live")
	coursetest.GoLive(t, env.DB, c.ID)
	if w := enroll(`{"course_id":"` + c.ID.String() + `"}`); w.Code != http.StatusServiceUnavailable {
		t.Errorf("enroll without a runner = %d %s, want 503", w.Code, w.Body.String())
	}
	for _, path := range []string{"/api/v1/enrollments", "/api/v1/certificates"} {
		if w := call(r, "GET", path, student, ""); w.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", path, w.Code)
		}
	}
	if w := call(r, "GET", "/api/v1/enrollments/"+uuid.NewString(), student, ""); w.Code != http.StatusNotFound {
		t.Errorf("unknown enrollment = %d, want 404", w.Code)
	}
	if w := call(r, "GET", "/api/v1/certificates/verify/NOPE", "", ""); w.Code != http.StatusNotFound {
		t.Errorf("verify an unknown code = %d, want 404", w.Code)
	}
	if w := call(r, "DELETE", "/api/v1/courses/"+uuid.NewString()+"/students/"+uuid.NewString(), student, ""); w.Code != http.StatusForbidden {
		t.Errorf("remove as a student = %d, want 403", w.Code)
	}
	if w := call(r, "DELETE", "/api/v1/courses/"+uuid.NewString()+"/students/"+uuid.NewString(), instructor, ""); w.Code != http.StatusNotFound {
		t.Errorf("remove from someone else's course = %d, want 404", w.Code)
	}
}

// Archive, unarchive and delete are the owner's; without a runner they are 503.
func TestRegisterRoutes_LifecycleRoutes(t *testing.T) {
	r, env := bootEngine(t)
	student := authtest.Token(t, env.RDB, uuid.New(), "student")
	instructor := authtest.Token(t, env.RDB, uuid.New(), "instructor")
	id := uuid.NewString()
	for _, c := range []struct{ method, path string }{{"POST", "/api/v1/courses/" + id + "/archive"}, {"POST", "/api/v1/courses/" + id + "/unarchive"}, {"DELETE", "/api/v1/courses/" + id}} {
		if w := call(r, c.method, c.path, student, ""); w.Code != http.StatusForbidden {
			t.Errorf("%s %s as a student = %d, want 403", c.method, c.path, w.Code)
		}
		if w := call(r, c.method, c.path, instructor, ""); w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s without a runner = %d, want 503", c.method, c.path, w.Code)
		}
	}
}
