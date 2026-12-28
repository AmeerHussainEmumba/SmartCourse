//go:build integration

// What this file checks: the student, certificate, catalogue and category
// routes through the real registerRoutes: paging with the opaque cursor (each
// item once, a bad cursor is 400), the catalogue filters (a bad category id
// or level is 400), malformed path ids (400 before any work), the enroll
// answer before the workflow has decided (202 pending), progress, and a
// database failure behind any of these routes (a 5xx, never a 404 or an empty
// page).
package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
)

// acceptingFlows accepts every start (nothing runs) and finds no run.
type acceptingFlows struct{}

func (acceptingFlows) Start(context.Context, string, string, any, ...eventflow.StartOption) error {
	return nil
}

func (acceptingFlows) Lookup(context.Context, string) (eventflow.FlowStatus, error) {
	return eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil
}

func faultyEngine(t *testing.T) (*gin.Engine, coursetest.Env, *coursetest.Faults) {
	t.Helper()
	env := coursetest.Setup(t)
	fdb, faults := coursetest.Faulty(t, env.DB)
	gin.SetMode(gin.TestMode)
	r := gin.New()
	registerRoutes(r, &infra.Dependencies{DB: fdb, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}, &config.Config{JWT: authtest.JWT()}, nil, nil, acceptingFlows{})
	return r, env, faults
}

// pages follows next_cursor from path until the last page and returns every
// item's "id".
func pages(t *testing.T, r *gin.Engine, path, token string) []string {
	t.Helper()
	var ids []string
	next := ""
	for range 20 {
		p := path
		if next != "" {
			sep := "?"
			if strings.Contains(p, "?") {
				sep = "&"
			}
			p += sep + "cursor=" + next
		}
		w := call(r, "GET", p, token, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var body struct {
			Items []struct {
				ID       string `json:"id"`
				CourseID string `json:"course_id"`
			} `json:"items"`
			NextCursor string `json:"next_cursor"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		for _, it := range body.Items {
			id := it.ID
			if id == "" {
				id = it.CourseID
			}
			ids = append(ids, id)
		}
		if body.NextCursor == "" {
			return ids
		}
		next = body.NextCursor
	}
	t.Fatal("too many pages")
	return nil
}

func unique(t *testing.T, ids []string, n int) {
	t.Helper()
	seen := map[string]bool{}
	for _, id := range ids {
		require.False(t, seen[id], "%s appears twice", id)
		seen[id] = true
	}
	require.Len(t, ids, n)
}

func TestStudentRoutes_PagingFiltersAndBadInput(t *testing.T) {
	r, env, _ := faultyEngine(t)
	ann := uuid.New()
	tok := authtest.Token(t, env.RDB, ann, "student")
	var courses []uuid.UUID
	for _, title := range []string{"Paging One", "Paging Two", "Paging Three"} {
		c, _ := coursetest.Course(t, env.DB, uuid.New(), title)
		coursetest.GoLive(t, env.DB, c.ID)
		coursetest.Enroll(t, env.DB, c.ID, ann)
		courses = append(courses, c.ID)
		require.NoError(t, env.DB.Exec(`INSERT INTO certificates (id, verification_code, enrollment_id, student_id, course_id, student_name, course_title)
			VALUES (?, ?, ?, ?, ?, 'Ann', ?)`, uuid.New(), strings.ToUpper(uuid.NewString()[:12]), uuid.New(), ann, c.ID, title).Error)
	}

	unique(t, pages(t, r, "/api/v1/enrollments?limit=2", tok), 3)
	unique(t, pages(t, r, "/api/v1/certificates?limit=2", tok), 3)
	unique(t, pages(t, r, "/api/v1/courses?limit=2", ""), 3)
	unique(t, pages(t, r, "/api/v1/courses/search?q=paging&limit=2", ""), 3)
	unique(t, pages(t, r, "/api/v1/courses?limit=5&level=beginner&category_id="+coursetest.Engineering.String(), ""), 3)

	for _, p := range []string{
		"/api/v1/enrollments?cursor=@@@", "/api/v1/certificates?cursor=bm90IGpzb24", "/api/v1/courses?cursor=!",
		"/api/v1/courses/search?q=x&cursor=!", "/api/v1/courses?category_id=nope", "/api/v1/courses?level=expert",
		"/api/v1/courses/search?q=x&level=expert",
	} {
		token := ""
		if strings.HasPrefix(p, "/api/v1/enrollments") || strings.HasPrefix(p, "/api/v1/certificates") {
			token = tok
		}
		require.Equal(t, http.StatusBadRequest, call(r, "GET", p, token, "").Code, p)
	}
	for _, c := range []struct{ method, path string }{
		{"GET", "/api/v1/enrollments/nope"}, {"POST", "/api/v1/enrollments/nope/withdraw"},
		{"GET", "/api/v1/enrollments/nope/progress"},
		{"POST", "/api/v1/enrollments/nope/lessons/" + uuid.NewString() + "/complete"},
		{"POST", "/api/v1/enrollments/" + uuid.NewString() + "/lessons/nope/complete"},
		{"GET", "/api/v1/certificates/nope"},
	} {
		require.Equal(t, http.StatusBadRequest, call(r, c.method, c.path, tok, "").Code, c.path)
	}
	inst := authtest.Token(t, env.RDB, uuid.New(), "instructor")
	require.Equal(t, http.StatusBadRequest, call(r, "DELETE", "/api/v1/courses/nope/students/"+uuid.NewString(), inst, "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "DELETE", "/api/v1/courses/"+uuid.NewString()+"/students/nope", inst, "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "GET", "/api/v1/courses/nope/students/"+uuid.NewString(), inst, "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "GET", "/api/v1/courses/"+uuid.NewString()+"/students/nope", inst, "").Code)
	admin := authtest.Token(t, env.RDB, uuid.New(), "admin")
	require.Equal(t, http.StatusBadRequest, call(r, "DELETE", "/api/v1/admin/categories/nope", admin, "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "GET", "/api/v1/admin/categories/nope", admin, "").Code)
	require.Equal(t, http.StatusBadRequest, call(r, "POST", "/api/v1/admin/categories", admin, `{"name":`).Code)

	// Progress of an enrollment with nothing done.
	rows := pages(t, r, "/api/v1/enrollments?limit=10", tok)
	w := call(r, "GET", "/api/v1/enrollments/"+rows[0]+"/progress", tok, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"status":"active","course_completed":false,"completed_lesson_keys":[],"lessons_completed":0,"lessons_total":1,"percent":0}`, w.Body.String())
}

// Enroll answers 202 at once, before the workflow has decided: the id the
// workflow will create (from the student, the course and the key) and a
// Location naming its status read.
func TestEnroll_Answers202AtOnce(t *testing.T) {
	r, env, _ := faultyEngine(t)
	student := uuid.New()
	tok := authtest.Token(t, env.RDB, student, "student")
	c, _ := coursetest.Course(t, env.DB, uuid.New(), "Pending")
	coursetest.GoLive(t, env.DB, c.ID)
	req := httptest.NewRequest("POST", "/api/v1/enrollments", strings.NewReader(`{"course_id":"`+c.ID.String()+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Idempotency-Key", "k-1")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	id := courseflow.EnrollmentID(student, c.ID, "k-1")
	require.Equal(t, "/api/v1/enrollments/"+id.String(), w.Header().Get("Location"))
	require.JSONEq(t, `{"id":"`+id.String()+`","course_id":"`+c.ID.String()+`","status":"pending"}`, w.Body.String())
}

// A database failure behind any of these routes is a 5xx: the first database
// call of the request fails.
func TestStudentRoutes_ADatabaseFailureIs5xx(t *testing.T) {
	r, env, faults := faultyEngine(t)
	ann := uuid.New()
	tok := authtest.Token(t, env.RDB, ann, "student")
	inst := uuid.New()
	instTok := authtest.Token(t, env.RDB, inst, "instructor")
	admin := authtest.Token(t, env.RDB, uuid.New(), "admin")
	c, l := coursetest.Course(t, env.DB, inst, "Faulty")
	coursetest.GoLive(t, env.DB, c.ID)
	e := coursetest.Enroll(t, env.DB, c.ID, ann).String()
	for _, x := range []struct{ method, path, token, body string }{
		{"GET", "/api/v1/enrollments", tok, ""},
		{"GET", "/api/v1/enrollments/" + e, tok, ""},
		{"POST", "/api/v1/enrollments/" + e + "/withdraw", tok, ""},
		{"GET", "/api/v1/enrollments/" + e + "/progress", tok, ""},
		{"POST", "/api/v1/enrollments/" + e + "/lessons/" + l.LessonKey.String() + "/complete", tok, ""},
		{"DELETE", "/api/v1/courses/" + c.ID.String() + "/students/" + ann.String(), instTok, ""},
		{"GET", "/api/v1/courses/" + c.ID.String() + "/students/" + ann.String(), instTok, ""},
		{"GET", "/api/v1/admin/categories/" + uuid.NewString(), admin, ""},
		{"GET", "/api/v1/certificates", tok, ""},
		{"GET", "/api/v1/certificates/" + uuid.NewString(), tok, ""},
		{"GET", "/api/v1/certificates/verify/ABCDEFGHJKLM", "", ""},
		{"GET", "/api/v1/courses", "", ""},
		{"GET", "/api/v1/courses/search?q=faulty", "", ""},
		{"GET", "/api/v1/courses/" + c.Slug, "", ""},
		{"GET", "/api/v1/categories", "", ""},
		{"POST", "/api/v1/admin/categories", admin, `{"name":"Fresh"}`},
		{"DELETE", "/api/v1/admin/categories/" + uuid.NewString(), admin, ""},
	} {
		faults.FailAt(1)
		w := call(r, x.method, x.path, x.token, x.body)
		require.True(t, faults.Hit(), "%s %s reached the database", x.method, x.path)
		require.GreaterOrEqual(t, w.Code, 500, "%s %s: %d %s", x.method, x.path, w.Code, w.Body.String())
	}
	faults.FailAt(0)
}
