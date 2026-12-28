//go:build integration

// What this file checks: the enrollment calls that start a workflow answer 202
// at once through the real registerRoutes (owner decision 2026-12-28), with a
// Location header naming the status read and a body naming what changes; the
// status read answers pending (or withdrawing, completing) while the workflow
// runs, then the final state, or the refusal's reason; a repeat (the same
// Idempotency-Key, a second click) joins the run. The workflows run their
// deciding steps in process (eventflowtest.Inline), held where a test reads
// the pending state.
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

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/infra"
)

// asyncEngine is registerRoutes with flows that run the enrollment steps in
// process, the request's caller as the flows' actor (as requestActor does).
func asyncEngine(t *testing.T) (*gin.Engine, coursetest.Env, *eventflowtest.Inline) {
	t.Helper()
	env := coursetest.Setup(t)
	deps := &infra.Dependencies{DB: env.DB, Auth: env.RDB, Queues: env.RDB, Cache: env.RDB}
	cfg := &config.Config{JWT: authtest.JWT()}
	steps := newEnrollmentService(deps, cfg, nil)
	actor := func(ctx context.Context) context.Context {
		if id, ok := auth.FromContext(ctx); ok {
			return eventflow.WithActor(ctx, id.UserID)
		}
		return ctx
	}
	flows := eventflowtest.NewInline().
		On(courseflow.EnrollWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.EnrollInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			res, ev, err := steps.StepEnroll(actor(ctx), f, in)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			return eventflow.NewOutcome(res, ev)
		}).
		On(courseflow.WithdrawWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.WithdrawInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			res, ev, err := steps.StepWithdraw(actor(ctx), f, in)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			return eventflow.NewOutcome(res, ev)
		}).
		On(courseflow.CompleteCourseWorkflowName, func(ctx context.Context, f step.Flow, raw json.RawMessage) (eventflow.Outcome, error) {
			var in courseflow.CompleteInput
			if err := json.Unmarshal(raw, &in); err != nil {
				return eventflow.Outcome{}, err
			}
			res, evs, err := steps.StepComplete(actor(ctx), f, in)
			if err != nil {
				return eventflow.Outcome{}, err
			}
			out, err := eventflow.NewOutcome(res, nil)
			out.Events = evs
			return out, err
		})
	gin.SetMode(gin.TestMode)
	r := gin.New()
	registerRoutes(r, deps, cfg, nil, nil, flows)
	return r, env, flows
}

// callKey is call with an Idempotency-Key.
func callKey(r *gin.Engine, method, path, token, body, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

// accepted checks w is a 202 with the Location and the exact JSON body.
func accepted(t *testing.T, w *httptest.ResponseRecorder, location, body string) {
	t.Helper()
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, location, w.Header().Get("Location"))
	require.JSONEq(t, body, w.Body.String())
}

// read GETs path and returns the decoded 200 body.
func read(t *testing.T, r *gin.Engine, path, token string) map[string]any {
	t.Helper()
	w := call(r, "GET", path, token, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	return decode(t, w)
}

// lastRequest is body's last_request (nil when absent).
func lastRequest(body map[string]any) map[string]any {
	m, _ := body["last_request"].(map[string]any)
	return m
}

// twoLessonCourse is a live course of instructor with two lessons.
func twoLessonCourse(t *testing.T, env coursetest.Env, instructor uuid.UUID, title string) (domain.Course, uuid.UUID, uuid.UUID) {
	t.Helper()
	c, l := coursetest.Course(t, env.DB, instructor, title)
	coursetest.GoLive(t, env.DB, c.ID)
	var second uuid.UUID
	require.NoError(t, env.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 1, 'Two', 'text') RETURNING lesson_key::text`, l.ModuleID, l.VersionID).Row().Scan(&second))
	return c, l.LessonKey, second
}

func TestEnrollOverHTTP_AcceptedThenTheStatusRead(t *testing.T) {
	r, env, flows := asyncEngine(t)
	ann, bob := uuid.New(), uuid.New()
	annTok, bobTok := authtest.Token(t, env.RDB, ann, "student"), authtest.Token(t, env.RDB, bob, "student")
	coursetest.Name(t, env.DB, ann, "Ann")
	coursetest.Name(t, env.DB, bob, "Bob")
	small, _ := coursetest.Course(t, env.DB, uuid.New(), "Small")
	coursetest.GoLive(t, env.DB, small.ID)
	require.NoError(t, env.DB.Exec(`UPDATE courses SET enrollment_limit = 1 WHERE id = ?`, small.ID).Error)
	body := `{"course_id":"` + small.ID.String() + `"}`

	// Committed at once (not held): the read is active.
	annID := courseflow.EnrollmentID(ann, small.ID, "k1")
	loc := "/api/v1/enrollments/" + annID.String()
	accepted(t, callKey(r, "POST", "/api/v1/enrollments", annTok, body, "k1"), loc,
		`{"id":"`+annID.String()+`","course_id":"`+small.ID.String()+`","status":"pending"}`)
	got := read(t, r, loc, annTok)
	require.Equal(t, "active", got["status"])
	require.NotEmpty(t, got["enrolled_at"])
	require.Nil(t, lastRequest(got))
	// The same key after the commit: the same 202, from the row.
	accepted(t, callKey(r, "POST", "/api/v1/enrollments", annTok, body, "k1"), loc,
		`{"id":"`+annID.String()+`","course_id":"`+small.ID.String()+`","status":"pending"}`)

	// Refused by the deciding step: the read is rejected with the reason.
	bobID := courseflow.EnrollmentID(bob, small.ID, "k1")
	bobLoc := "/api/v1/enrollments/" + bobID.String()
	accepted(t, callKey(r, "POST", "/api/v1/enrollments", bobTok, body, "k1"), bobLoc,
		`{"id":"`+bobID.String()+`","course_id":"`+small.ID.String()+`","status":"pending"}`)
	got = read(t, r, bobLoc, bobTok)
	require.Equal(t, "rejected", got["status"])
	require.Equal(t, "course_full", got["reason"])
	require.NotEmpty(t, got["message"])
	require.Nil(t, got["enrolled_at"], "no row")
	require.Equal(t, http.StatusNotFound, call(r, "GET", bobLoc, annTok, "").Code, "another student's refusal")

	// Checks that need no workflow answer at once.
	w := callKey(r, "POST", "/api/v1/enrollments", bobTok, `{"course_id":"`+uuid.NewString()+`"}`, "k1")
	require.Equal(t, http.StatusConflict, w.Code)
	require.Equal(t, "course_unavailable", decode(t, w)["code"])
	require.Equal(t, http.StatusBadRequest, call(r, "POST", "/api/v1/enrollments", bobTok, body).Code, "no Idempotency-Key")
	require.Equal(t, http.StatusNotFound, call(r, "GET", "/api/v1/enrollments/"+uuid.NewString(), bobTok, "").Code)

	// Held: pending, a repeat with the same key joins, then active.
	open, _ := coursetest.Course(t, env.DB, uuid.New(), "Open")
	coursetest.GoLive(t, env.DB, open.ID)
	flows.Hold(courseflow.EnrollWorkflowName)
	openBody := `{"course_id":"` + open.ID.String() + `"}`
	id := courseflow.EnrollmentID(bob, open.ID, "k2")
	loc = "/api/v1/enrollments/" + id.String()
	want := `{"id":"` + id.String() + `","course_id":"` + open.ID.String() + `","status":"pending"}`
	accepted(t, callKey(r, "POST", "/api/v1/enrollments", bobTok, openBody, "k2"), loc, want)
	w = call(r, "GET", loc, bobTok, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, want, w.Body.String(), "pending: the id, the course and the status")
	require.Equal(t, http.StatusNotFound, call(r, "GET", loc, annTok, "").Code, "another student's pending enrollment")
	accepted(t, callKey(r, "POST", "/api/v1/enrollments", bobTok, openBody, "k2"), loc, want)
	require.NoError(t, flows.Release(courseflow.EnrollWorkflowID(id)))
	got = read(t, r, loc, bobTok)
	require.Equal(t, "active", got["status"])
	require.Equal(t, open.ID.String(), got["course_id"])
}

func TestWithdrawAndRemoveOverHTTP_AcceptedThenTheStatusRead(t *testing.T) {
	r, env, flows := asyncEngine(t)
	ann, cy := uuid.New(), uuid.New()
	annTok := authtest.Token(t, env.RDB, ann, "student")
	inst := uuid.New()
	instTok := authtest.Token(t, env.RDB, inst, "instructor")
	otherInst := authtest.Token(t, env.RDB, uuid.New(), "instructor")
	authtest.Token(t, env.RDB, cy, "student")
	c, _ := coursetest.Course(t, env.DB, inst, "Go")
	coursetest.GoLive(t, env.DB, c.ID)
	annE := coursetest.Enroll(t, env.DB, c.ID, ann)
	coursetest.Enroll(t, env.DB, c.ID, cy)

	// Withdraw, held: withdrawing; refused once the student is suspended
	// (the deciding step re-reads the entry); asked again: withdrawn.
	flows.Hold(courseflow.WithdrawWorkflowName)
	loc := "/api/v1/enrollments/" + annE.String()
	want := `{"id":"` + annE.String() + `","status":"withdrawing"}`
	accepted(t, call(r, "POST", loc+"/withdraw", annTok, ""), loc, want)
	require.Equal(t, "withdrawing", read(t, r, loc, annTok)["status"])
	accepted(t, call(r, "POST", loc+"/withdraw", annTok, ""), loc, want) // a second click joins
	authtest.TokenWithStatus(t, env.RDB, ann, "student", "suspended")
	require.NoError(t, flows.Release(courseflow.WithdrawWorkflowID(annE)))
	annTok = authtest.Token(t, env.RDB, ann, "student")
	got := read(t, r, loc, annTok)
	require.Equal(t, "active", got["status"])
	require.Equal(t, map[string]any{"action": "withdraw", "status": "rejected", "reason": "not_authorized", "message": lastRequest(got)["message"]}, lastRequest(got))
	require.NotEmpty(t, lastRequest(got)["message"])
	accepted(t, call(r, "POST", loc+"/withdraw", annTok, ""), loc, want)
	require.NoError(t, flows.Release(courseflow.WithdrawWorkflowID(annE)))
	got = read(t, r, loc, annTok)
	require.Equal(t, "withdrawn", got["status"])
	require.NotEmpty(t, got["withdrawn_at"])
	require.Nil(t, lastRequest(got))
	w := call(r, "POST", loc+"/withdraw", annTok, "")
	require.Equal(t, http.StatusConflict, w.Code)
	require.Equal(t, "enrollment_not_active", decode(t, w)["code"])
	require.Equal(t, http.StatusNotFound, call(r, "POST", loc+"/withdraw", authtest.Token(t, env.RDB, uuid.New(), "student"), "").Code)

	// Remove (same workflow, held): the instructor's status read.
	var cyE uuid.UUID
	require.NoError(t, env.DB.Raw(`SELECT id::text FROM enrollments WHERE student_id = ?`, cy).Row().Scan(&cyE))
	sloc := "/api/v1/courses/" + c.ID.String() + "/students/" + cy.String()
	got = read(t, r, sloc, instTok)
	require.Equal(t, cyE.String(), got["enrollment_id"])
	require.Equal(t, "active", got["status"])
	require.Equal(t, http.StatusForbidden, call(r, "GET", sloc, annTok, "").Code, "a student")
	require.Equal(t, http.StatusNotFound, call(r, "GET", sloc, otherInst, "").Code, "another instructor")
	require.Equal(t, http.StatusNotFound, call(r, "GET", "/api/v1/courses/"+c.ID.String()+"/students/"+uuid.NewString(), instTok, "").Code)
	require.Equal(t, http.StatusNotFound, call(r, "DELETE", sloc, otherInst, "").Code)

	rwant := `{"enrollment_id":"` + cyE.String() + `","course_id":"` + c.ID.String() + `","student_id":"` + cy.String() + `","status":"withdrawing"}`
	accepted(t, call(r, "DELETE", sloc, instTok, ""), sloc, rwant)
	require.Equal(t, "withdrawing", read(t, r, sloc, instTok)["status"])
	accepted(t, call(r, "DELETE", sloc, instTok, ""), sloc, rwant) // a second click joins
	authtest.TokenWithStatus(t, env.RDB, inst, "instructor", "suspended")
	require.NoError(t, flows.Release(courseflow.RemoveWorkflowID(cyE)))
	instTok = authtest.Token(t, env.RDB, inst, "instructor")
	got = read(t, r, sloc, instTok)
	require.Equal(t, "active", got["status"])
	require.Equal(t, "remove", lastRequest(got)["action"])
	require.Equal(t, "rejected", lastRequest(got)["status"])
	require.Equal(t, "not_authorized", lastRequest(got)["reason"])
	accepted(t, call(r, "DELETE", sloc, instTok, ""), sloc, rwant)
	require.NoError(t, flows.Release(courseflow.RemoveWorkflowID(cyE)))
	got = read(t, r, sloc, instTok)
	require.Equal(t, "withdrawn", got["status"])
	require.NotEmpty(t, got["withdrawn_at"])
	require.Nil(t, lastRequest(got))
	require.Equal(t, http.StatusNotFound, call(r, "DELETE", sloc, instTok, "").Code, "not active any more")
}

func TestCompleteLessonOverHTTP_RecordedCompletingCompleted(t *testing.T) {
	r, env, flows := asyncEngine(t)
	ann, ghost := uuid.New(), uuid.New()
	annTok, ghostTok := authtest.Token(t, env.RDB, ann, "student"), authtest.Token(t, env.RDB, ghost, "student")
	coursetest.Name(t, env.DB, ann, "Ann")
	c, first, second := twoLessonCourse(t, env, uuid.New(), "Go")
	e := coursetest.Enroll(t, env.DB, c.ID, ann)
	base := "/api/v1/enrollments/" + e.String()
	ploc := base + "/progress"
	lesson := func(k uuid.UUID) string { return base + "/lessons/" + k.String() + "/complete" }
	body := func(k uuid.UUID, status string) string {
		return `{"enrollment_id":"` + e.String() + `","lesson_key":"` + k.String() + `","status":"` + status + `"}`
	}

	accepted(t, call(r, "POST", lesson(first), annTok, ""), ploc, body(first, "recorded"))
	w := call(r, "GET", ploc, annTok, "")
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"status":"active","course_completed":false,"completed_lesson_keys":["`+first.String()+`"],"lessons_completed":1,"lessons_total":2,"percent":50}`, w.Body.String())

	flows.Hold(courseflow.CompleteCourseWorkflowName)
	accepted(t, call(r, "POST", lesson(second), annTok, ""), ploc, body(second, "completing"))
	got := read(t, r, ploc, annTok)
	require.Equal(t, "completing", got["status"])
	require.Equal(t, false, got["course_completed"])
	accepted(t, call(r, "POST", lesson(second), annTok, ""), ploc, body(second, "completing")) // a double click joins
	require.NoError(t, flows.Release(courseflow.CompleteWorkflowID(e, second)))
	w = call(r, "GET", ploc, annTok, "")
	require.Equal(t, http.StatusOK, w.Code)
	got = decode(t, w)
	require.Equal(t, "completed", got["status"])
	require.Equal(t, true, got["course_completed"])
	require.EqualValues(t, 100, got["percent"])
	require.Nil(t, lastRequest(got))
	accepted(t, call(r, "POST", lesson(second), annTok, ""), ploc, body(second, "completed"))
	certs := read(t, r, "/api/v1/certificates", annTok)
	require.Len(t, certs["items"], 1, "the certificate is issued")

	// A student the directory has no name for: the completion is refused
	// (name_pending), shown as the progress read's last request.
	g := coursetest.Enroll(t, env.DB, c.ID, ghost)
	require.NoError(t, env.DB.Exec(`INSERT INTO lesson_progress (enrollment_id, lesson_key) VALUES (?, ?)`, g, first).Error)
	gloc := "/api/v1/enrollments/" + g.String() + "/progress"
	w = call(r, "POST", "/api/v1/enrollments/"+g.String()+"/lessons/"+second.String()+"/complete", ghostTok, "")
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	require.Equal(t, gloc, w.Header().Get("Location"))
	require.Equal(t, "completing", decode(t, w)["status"])
	require.NoError(t, flows.Release(courseflow.CompleteWorkflowID(g, second)))
	got = read(t, r, gloc, ghostTok)
	require.Equal(t, "active", got["status"])
	require.Equal(t, "complete_course", lastRequest(got)["action"])
	require.Equal(t, "rejected", lastRequest(got)["status"])
	require.Equal(t, courseflow.CodeNamePending, lastRequest(got)["reason"])

	require.Equal(t, http.StatusNotFound, call(r, "POST", lesson(second), ghostTok, "").Code, "another student's enrollment")
}
