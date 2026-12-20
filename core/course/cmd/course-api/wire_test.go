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
	registerRoutes(r, &infra.Dependencies{DB: env.DB, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}, cfg, nil, nil)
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
