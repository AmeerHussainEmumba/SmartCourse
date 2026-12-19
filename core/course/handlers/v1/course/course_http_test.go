//go:build integration

// What this file checks, over real HTTP (RFC §18 — a gap closed here for
// the first time in this repo): that RegisterRoutes actually boots against
// a real gin.Engine without panicking (the regression test for a real bug
// — two GET routes with conflicting wildcard names crashed course-api at
// startup, caught only by actually running the server, not by any test —
// see handler.go's :slug/publish-status comment and ADR-0025), that
// request binding rejects a malformed body with 400 before ever reaching
// the service layer, and that RequireAuth/RequireRole actually reject an
// unauthenticated or wrong-role request when wired into this module's real
// routes (not just the middleware in isolation — that's covered
// separately in libs/auth). Every other test in this package
// calls Service methods directly; this file is the one place the full
// chain — routing, binding, middleware, service, JSON response — is
// exercised together.
package course_test

import (
	"encoding/json"
	"net/http"
	"testing"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
	"github.com/google/uuid"
)

func TestRegisterRoutes_BootsWithoutPanic(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	_ = coursetest.NewTestEngine(svc) // panics here, not in a later test, if any route registration conflicts (e.g. :slug vs :id at the same depth)
}

func TestCreateCourse_HTTP_RequiresAuth(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	r := coursetest.NewTestEngine(svc)

	rec := coursetest.DoJSON(t, r, http.MethodPost, "/api/v1/courses", "", apiv1.CreateCourseRequest{Title: "X", Slug: "x"})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with no Authorization header, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestCreateCourse_HTTP_RequiresInstructorRole(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	r := coursetest.NewTestEngine(svc)

	studentToken := coursetest.BearerToken(t, uuid.Must(uuid.NewV7()), "student")
	rec := coursetest.DoJSON(t, r, http.MethodPost, "/api/v1/courses", studentToken, apiv1.CreateCourseRequest{Title: "X", Slug: "x"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for a student token, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestCreateCourse_HTTP_RejectsMalformedBody(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	r := coursetest.NewTestEngine(svc)

	instructorID := coursetest.SeedInstructor(t, env)
	token := coursetest.BearerToken(t, instructorID, "instructor")

	// Missing required "title" and "slug" (CreateCourseRequest's binding tags).
	rec := coursetest.DoJSON(t, r, http.MethodPost, "/api/v1/courses", token, map[string]any{"description": "no title or slug"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for a body missing required fields, got %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if body.Code != "validation_failed" {
		t.Fatalf("expected error code 'validation_failed', got %q", body.Code)
	}
}

func TestCreateCourse_HTTP_SuccessRoundTrip(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := coursesvc.NewService(courserepo.NewRepository(env.DB), env.RDB, env.RDB, nil, "")
	r := coursetest.NewTestEngine(svc)

	instructorID := coursetest.SeedInstructor(t, env)
	token := coursetest.BearerToken(t, instructorID, "instructor")

	createRec := coursetest.DoJSON(t, r, http.MethodPost, "/api/v1/courses", token, apiv1.CreateCourseRequest{
		Title: "HTTP Round Trip", Slug: "http-round-trip", Description: "created over real HTTP",
	})
	if createRec.Code != http.StatusCreated {
		t.Fatalf("expected 201 creating a course, got %d: %s", createRec.Code, createRec.Body.String())
	}
	var created struct {
		Course struct {
			Slug string `json:"slug"`
		} `json:"course"`
	}
	if err := json.Unmarshal(createRec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.Course.Slug != "http-round-trip" {
		t.Fatalf("expected slug 'http-round-trip' in create response, got %q", created.Course.Slug)
	}

	// Created courses have no published version yet, so the public detail
	// route correctly 404s — a real round trip through routing + service +
	// response serialization, not a 200 that would mean nothing here.
	detailRec := coursetest.DoJSON(t, r, http.MethodGet, "/api/v1/courses/http-round-trip", "", nil)
	if detailRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for an unpublished course's detail, got %d: %s", detailRec.Code, detailRec.Body.String())
	}
}
