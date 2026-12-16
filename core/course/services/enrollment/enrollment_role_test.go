//go:build integration

// Who may enroll: POST /enrollments admits students only, and the instructor of a
// course cannot enroll in it. Over real HTTP with the real middleware, and at the
// service against real Postgres.
package enrollment_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func roleFixture(t *testing.T) (*testenv.Env, *enrollmentsvc.Service, *eventflowtest.Inline) {
	t.Helper()
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	return env, enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(runner), runner
}

func courseEnrollmentRows(t *testing.T, env *testenv.Env, courseID uuid.UUID) int64 {
	t.Helper()
	var n int64
	if err := env.DB.Raw(`SELECT count(*) FROM enrollments WHERE course_id = ?`, courseID).Row().Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func enrollmentCount(t *testing.T, env *testenv.Env, courseID uuid.UUID) int64 {
	t.Helper()
	var n int64
	if err := env.DB.Raw(`SELECT enrollment_count FROM courses WHERE id = ?`, courseID).Row().Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Over real HTTP: a student enrolls (202); an instructor and an admin are refused
// with the standard 403; no token is 401. A refused request creates nothing.
func TestEnrollRoute_StudentsOnly(t *testing.T) {
	env, svc, runner := roleFixture(t)
	r := newTestEngine(svc)
	courseID := seedCourse(t, env, nil)
	body := apiv1.EnrollRequest{CourseID: courseID.String()}

	tokenFor := func(role string) string {
		tok, err := auth.IssueAccessToken(testJWTCfg(), uuid.Must(uuid.NewV7()), role, 1)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}

	for _, role := range []string{"instructor", "admin"} {
		rec := doRequest(t, r, http.MethodPost, "/api/v1/enrollments", tokenFor(role), body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s: POST /enrollments = %d %s, want 403", role, rec.Code, rec.Body.String())
		}
		var e errorBody
		if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e.Code != "forbidden" {
			t.Fatalf("%s: error body %q (err %v), want the standard code forbidden", role, rec.Body.String(), err)
		}
	}
	if n := courseEnrollmentRows(t, env, courseID); n != 0 || len(runner.Events()) != 0 {
		t.Fatalf("refused requests created %d enrollment(s) and %d event(s), want none", n, len(runner.Events()))
	}

	if rec := doRequest(t, r, http.MethodPost, "/api/v1/enrollments", "", body); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d, want 401", rec.Code)
	}

	rec := doRequest(t, r, http.MethodPost, "/api/v1/enrollments", tokenFor("student"), body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("student: POST /enrollments = %d %s, want 202", rec.Code, rec.Body.String())
	}
	if n := courseEnrollmentRows(t, env, courseID); n != 1 {
		t.Fatalf("%d enrollment row(s) after the student's request, want 1", n)
	}
}

// At the service: the instructor of the course is rejected (403
// instructor_cannot_enroll) even when the caller got past the route, nothing is
// committed (no row, no event, the seat counter unchanged), and another student
// still enrolls in the same course.
func TestEnroll_CourseInstructorIsRejected_OthersStillEnroll(t *testing.T) {
	env, svc, runner := roleFixture(t)
	ctx := t.Context()
	instructorID := uuid.Must(uuid.NewV7())
	limit := 5
	courseID := seedCourseOf(t, env, &limit, instructorID)

	_, err := flowtest.Enroll(ctx, svc, instructorID, courseID)
	var appErr *apperrors.AppError
	if !errors.As(err, &appErr) || appErr.HTTPStatus != http.StatusForbidden || appErr.Code != "instructor_cannot_enroll" {
		t.Fatalf("Enroll by the course's instructor = %v, want 403 instructor_cannot_enroll", err)
	}
	if n := courseEnrollmentRows(t, env, courseID); n != 0 {
		t.Errorf("%d enrollment row(s) after the rejection, want 0", n)
	}
	if got := enrollmentCount(t, env, courseID); got != 0 {
		t.Errorf("enrollment_count = %d after the rejection, want 0", got)
	}
	if len(runner.Events()) != 0 {
		t.Errorf("%d event(s) after the rejection, want none", len(runner.Events()))
	}

	if _, err := flowtest.Enroll(ctx, svc, seedStudent(t, env), courseID); err != nil {
		t.Fatalf("another student's Enroll: %v", err)
	}
	if n := courseEnrollmentRows(t, env, courseID); n != 1 || enrollmentCount(t, env, courseID) != 1 {
		t.Errorf("after one student: %d row(s), enrollment_count %d, want 1 and 1", n, enrollmentCount(t, env, courseID))
	}
}

// An instructor of another course is not blocked by the service check: it only
// concerns their own course (the route's role check is what keeps instructors
// out of POST /enrollments altogether).
func TestEnroll_InstructorCheckIsPerCourse(t *testing.T) {
	env, svc, _ := roleFixture(t)
	other := uuid.Must(uuid.NewV7())
	courseID := seedCourseOf(t, env, nil, uuid.Must(uuid.NewV7()))
	if _, err := flowtest.Enroll(t.Context(), svc, other, courseID); err != nil {
		t.Fatalf("a user who is not this course's instructor: %v", err)
	}
}
