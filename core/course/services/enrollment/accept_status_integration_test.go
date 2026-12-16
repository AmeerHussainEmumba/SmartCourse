//go:build integration

// POST /enrollments answers 202 and GET /enrollments/{id} reports the outcome
// (ADR-0038): what the API checks before it starts the workflow, what it starts,
// and every state the status read can report before the enrollment row exists.
// Against real Postgres, with a fake Temporal.
package enrollment_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/google/uuid"

	apiv1 "github.com/AmeerHussainEmumba/SmartCourse/core/course/api/v1"
	enrollmentrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/enrollment"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/enrollmenttest"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

type accepted struct {
	name, id string
	in       any
	memo     map[string]any
}

// fakeFlows is a Flows and a FlowLookup that record what they are asked.
type fakeFlows struct {
	mu           sync.Mutex
	accepts      []accepted
	acceptErr    error
	status       eventflow.FlowStatus
	lookupErr    error
	lookups      []string
	beforeLookup func()
}

func (f *fakeFlows) Run(context.Context, string, string, any) (json.RawMessage, error) {
	return nil, errors.New("fakeFlows: enrolling must not wait for the workflow")
}

func (f *fakeFlows) Start(_ context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	memo := eventflow.ResolveStartOptions(opts...).Memo
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.acceptErr != nil {
		return f.acceptErr
	}
	f.accepts = append(f.accepts, accepted{name, id, in, memo})
	return nil
}

func (f *fakeFlows) Lookup(_ context.Context, id string) (eventflow.FlowStatus, error) {
	f.mu.Lock()
	f.lookups = append(f.lookups, id)
	hook := f.beforeLookup
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return f.status, f.lookupErr
}

func fakeFixture(t *testing.T) (*testenv.Env, *enrollmentsvc.Service, *fakeFlows) {
	t.Helper()
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	f := &fakeFlows{}
	return env, enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB)).WithRunner(f).WithLookup(f), f
}

func errCodeOf(err error) string {
	if ae, ok := apperrors.As(err); ok {
		return ae.Code
	}
	return ""
}

func insertEnrollment(t *testing.T, env *testenv.Env, student, course uuid.UUID, status string) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	var q string
	switch status {
	case "withdrawn":
		q = `INSERT INTO enrollments (id, student_id, course_id, status, enrolled_at, withdrawn_at) VALUES (?, ?, ?, ?, now(), now())`
	case "completed":
		q = `INSERT INTO enrollments (id, student_id, course_id, status, enrolled_at, completed_at) VALUES (?, ?, ?, ?, now(), now())`
	default:
		q = `INSERT INTO enrollments (id, student_id, course_id, status, enrolled_at) VALUES (?, ?, ?, ?, now())`
	}
	if err := env.DB.Exec(q, id, student, course, status).Error; err != nil {
		t.Fatal(err)
	}
	return id
}

// The API starts one run, named for the enrollment id it hands back, with the
// student and course in its memo, and creates no row itself: the workflow's
// database step does.
func TestStartEnroll_StartsTheRunAndCreatesNoRow(t *testing.T) {
	env, svc, f := fakeFixture(t)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)

	acc, err := svc.StartEnroll(context.Background(), student, course)

	if err != nil {
		t.Fatal(err)
	}
	if len(f.accepts) != 1 {
		t.Fatalf("%d workflows started, want 1", len(f.accepts))
	}
	a := f.accepts[0]
	if a.name != courseflow.EnrollWorkflowName || a.id != "enroll-"+acc.ID.String() {
		t.Errorf("started %s as %s, want %s as enroll-%s", a.name, a.id, courseflow.EnrollWorkflowName, acc.ID)
	}
	in, ok := a.in.(courseflow.EnrollInput)
	if !ok || in.EnrollmentID != acc.ID || in.StudentID != student || in.CourseID != course {
		t.Errorf("input = %+v, want the enrollment id, student and course", a.in)
	}
	if a.memo[courseflow.MemoStudentID] != student.String() || a.memo[courseflow.MemoCourseID] != course.String() {
		t.Errorf("memo = %v, want the student and the course", a.memo)
	}
	if acc.CourseID != course || acc.ID == uuid.Nil {
		t.Errorf("accepted = %+v", acc)
	}
	if n := enrollmenttest.CourseEnrollmentRows(t, env, course); n != 0 {
		t.Errorf("%d enrollment rows exist after StartEnroll, want 0 (the workflow creates it)", n)
	}
}

// What the API can see on its own is refused at once, with the same codes as
// before; nothing is started.
func TestStartEnroll_CheapRefusals_StartNothing(t *testing.T) {
	env, svc, f := fakeFixture(t)
	ctx := context.Background()
	student := enrollmenttest.SeedStudent(t, env)

	unpublished := uuid.Must(uuid.NewV7())
	if err := env.DB.Exec(`INSERT INTO courses (id, instructor_id, slug) VALUES (?, ?, ?)`, unpublished, uuid.New(), unpublished.String()).Error; err != nil {
		t.Fatal(err)
	}
	archived := enrollmenttest.SeedCourse(t, env, nil)
	env.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, archived)
	instructor := uuid.Must(uuid.NewV7())
	own := enrollmenttest.SeedCourseOf(t, env, nil, instructor)
	active, completed := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedCourse(t, env, nil)
	insertEnrollment(t, env, student, active, "active")
	insertEnrollment(t, env, student, completed, "completed")

	for _, c := range []struct {
		name    string
		student uuid.UUID
		course  uuid.UUID
		code    string
	}{
		{"unknown course", student, uuid.New(), "course_not_found"},
		{"not published", student, unpublished, "course_not_published"},
		{"archived", student, archived, "course_not_published"},
		{"the course's own instructor", instructor, own, "instructor_cannot_enroll"},
		{"already actively enrolled", student, active, "already_enrolled"},
		{"already completed", student, completed, "already_enrolled"},
	} {
		if _, err := svc.StartEnroll(ctx, c.student, c.course); errCodeOf(err) != c.code {
			t.Errorf("%s: %v, want %s", c.name, err, c.code)
		}
	}
	if len(f.accepts) != 0 {
		t.Errorf("%d workflows started for refused requests, want 0", len(f.accepts))
	}
}

// A withdrawn enrollment does not block enrolling again.
func TestStartEnroll_AfterAWithdrawal_IsAccepted(t *testing.T) {
	env, svc, f := fakeFixture(t)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	insertEnrollment(t, env, student, course, "withdrawn")

	if _, err := svc.StartEnroll(context.Background(), student, course); err != nil {
		t.Fatalf("re-enrolling after a withdrawal: %v", err)
	}
	if len(f.accepts) != 1 {
		t.Fatalf("%d workflows started, want 1", len(f.accepts))
	}
}

// The seat limit is decided by the workflow under the course row lock, not by the
// API's unlocked read: a full course is still accepted here and ends as a
// rejection the client reads from the status.
func TestStartEnroll_FullCourseIsStillAccepted_TheWorkflowDecides(t *testing.T) {
	env, svc, f := fakeFixture(t)
	limit := 1
	course := enrollmenttest.SeedCourse(t, env, &limit)
	env.DB.Exec(`UPDATE courses SET enrollment_count = 1 WHERE id = ?`, course)

	if _, err := svc.StartEnroll(context.Background(), enrollmenttest.SeedStudent(t, env), course); err != nil {
		t.Fatalf("a full course must be accepted and decided by the workflow: %v", err)
	}
	if len(f.accepts) != 1 {
		t.Fatalf("%d workflows started, want 1", len(f.accepts))
	}
}

// Temporal cannot be reached: the caller gets the error (a 503 from the real
// runner) and no id is handed out.
func TestStartEnroll_StartFailureIsReturned(t *testing.T) {
	env, svc, f := fakeFixture(t)
	f.acceptErr = apperrors.ErrUnavailable
	acc, err := svc.StartEnroll(context.Background(), enrollmenttest.SeedStudent(t, env), enrollmenttest.SeedCourse(t, env, nil))
	if err == nil || acc != nil {
		t.Fatalf("StartEnroll = %v, %v; want the start error and no id", acc, err)
	}
}

func statusOf(t *testing.T, svc *enrollmentsvc.Service, student, id uuid.UUID) (*apiv1.EnrollmentResponse, error) {
	t.Helper()
	return svc.Status(context.Background(), student, id)
}

// When the row exists, it is the answer and Temporal is never asked.
func TestStatus_RowExists_NeverAsksTemporal(t *testing.T) {
	env, svc, f := fakeFixture(t)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	id := insertEnrollment(t, env, student, course, "active")

	resp, err := statusOf(t, svc, student, id)

	if err != nil || resp.Status != "active" || resp.CourseID != course.String() || resp.EnrolledAt == "" {
		t.Fatalf("Status = %+v, %v; want the active row", resp, err)
	}
	if len(f.lookups) != 0 {
		t.Errorf("Temporal was asked %v for an enrollment that has a row", f.lookups)
	}
}

// A run that is still going is pending, with the course from its memo.
func TestStatus_NoRow_RunningIsPending(t *testing.T) {
	_, svc, f := fakeFixture(t)
	student, course, id := uuid.New(), uuid.New(), uuid.New()
	f.status = eventflow.FlowStatus{State: eventflow.FlowRunning, Memo: map[string]string{courseflow.MemoStudentID: student.String(), courseflow.MemoCourseID: course.String()}}

	resp, err := statusOf(t, svc, student, id)

	if err != nil || resp.Status != "pending" || resp.ID != id.String() || resp.CourseID != course.String() {
		t.Fatalf("Status = %+v, %v; want pending for the course", resp, err)
	}
	if len(f.lookups) != 1 || f.lookups[0] != "enroll-"+id.String() {
		t.Errorf("looked up %v, want enroll-%s", f.lookups, id)
	}
}

// An id is never confirmed to anyone but the student it belongs to: another
// student, or a run with no owner in its memo, is a 404, like an unknown id.
func TestStatus_NoRow_AnotherStudentOrNoMemoIs404(t *testing.T) {
	_, svc, f := fakeFixture(t)
	owner, other, id := uuid.New(), uuid.New(), uuid.New()
	f.status = eventflow.FlowStatus{State: eventflow.FlowRunning, Memo: map[string]string{courseflow.MemoStudentID: owner.String()}}

	if _, err := statusOf(t, svc, other, id); errCodeOf(err) != apperrors.ErrNotFound.Code {
		t.Errorf("another student: %v, want 404", err)
	}
	f.status = eventflow.FlowStatus{State: eventflow.FlowRunning}
	if _, err := statusOf(t, svc, owner, id); errCodeOf(err) != apperrors.ErrNotFound.Code {
		t.Errorf("a run without an owner memo: %v, want 404", err)
	}
	f.status = eventflow.FlowStatus{State: eventflow.FlowRejected, Rejection: apperrors.New(409, "course_full", "full"), Memo: map[string]string{courseflow.MemoStudentID: owner.String()}}
	if _, err := statusOf(t, svc, other, id); errCodeOf(err) != apperrors.ErrNotFound.Code {
		t.Errorf("another student's rejection must not be shown: %v, want 404", err)
	}
}

func TestStatus_NoRow_UnknownWorkflowIs404(t *testing.T) {
	_, svc, f := fakeFixture(t)
	f.status = eventflow.FlowStatus{State: eventflow.FlowNotFound}
	if _, err := statusOf(t, svc, uuid.New(), uuid.New()); errCodeOf(err) != apperrors.ErrNotFound.Code {
		t.Fatalf("unknown id: %v, want 404", err)
	}
}

// A refused request reports its stable code and message.
func TestStatus_NoRow_RejectedCarriesTheRefusal(t *testing.T) {
	_, svc, f := fakeFixture(t)
	student, course, id := uuid.New(), uuid.New(), uuid.New()
	f.status = eventflow.FlowStatus{
		State: eventflow.FlowRejected, Rejection: apperrors.New(http.StatusConflict, "course_full", "This course has reached its enrollment limit."),
		Memo: map[string]string{courseflow.MemoStudentID: student.String(), courseflow.MemoCourseID: course.String()},
	}

	resp, err := statusOf(t, svc, student, id)

	if err != nil || resp.Status != "rejected" || resp.Code != "course_full" || resp.Message != "This course has reached its enrollment limit." || resp.CourseID != course.String() {
		t.Fatalf("Status = %+v, %v; want rejected with course_full", resp, err)
	}
}

// Any other end is "failed", without the failure's text.
func TestStatus_NoRow_OtherEndIsFailed(t *testing.T) {
	_, svc, f := fakeFixture(t)
	student := uuid.New()
	f.status = eventflow.FlowStatus{State: eventflow.FlowFailed, Memo: map[string]string{courseflow.MemoStudentID: student.String()}}

	resp, err := statusOf(t, svc, student, uuid.New())

	if err != nil || resp.Status != "failed" || resp.Code != "" || resp.Message != "" {
		t.Fatalf("Status = %+v, %v; want failed and nothing else", resp, err)
	}
}

// A completed run whose row is not visible yet is pending, never an error; and
// when the row appears between the first read and the lookup, the row is the
// answer.
func TestStatus_NoRow_CompletedBeforeTheRowIsVisible(t *testing.T) {
	env, svc, f := fakeFixture(t)
	student, course, id := enrollmenttest.SeedStudent(t, env), enrollmenttest.SeedCourse(t, env, nil), uuid.Must(uuid.NewV7())
	f.status = eventflow.FlowStatus{State: eventflow.FlowCompleted, Memo: map[string]string{courseflow.MemoStudentID: student.String(), courseflow.MemoCourseID: course.String()}}

	resp, err := statusOf(t, svc, student, id)
	if err != nil || resp.Status != "pending" {
		t.Fatalf("completed without a visible row: %+v, %v; want pending", resp, err)
	}

	f.beforeLookup = func() { // the commit lands just after the first read
		env.DB.Exec(`INSERT INTO enrollments (id, student_id, course_id, status, enrolled_at) VALUES (?, ?, ?, 'active', now())`, id, student, course)
	}
	resp, err = statusOf(t, svc, student, id)
	if err != nil || resp.Status != "active" {
		t.Fatalf("row visible on the second read: %+v, %v; want active", resp, err)
	}
}

// Temporal cannot be asked and there is no row: the state is unknown, so 503.
func TestStatus_NoRow_TemporalUnreachableIs503(t *testing.T) {
	_, svc, f := fakeFixture(t)
	f.lookupErr = errors.New("connection refused")
	_, err := statusOf(t, svc, uuid.New(), uuid.New())
	if ae, ok := apperrors.As(err); !ok || ae.HTTPStatus != http.StatusServiceUnavailable {
		t.Fatalf("Status = %v, want 503", err)
	}
}

// Without a lookup configured, an id with no row is a plain 404.
func TestStatus_NoRow_WithoutALookupIs404(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	svc := enrollmentsvc.NewService(enrollmentrepo.NewRepository(env.DB))
	if _, err := statusOf(t, svc, uuid.New(), uuid.New()); errCodeOf(err) != apperrors.ErrNotFound.Code {
		t.Fatalf("no lookup: %v, want 404", err)
	}
}

// Someone else's enrollment row is still refused, as before: the status read adds
// nothing for ids that have a row.
func TestStatus_RowOfAnotherStudent_StaysRefused(t *testing.T) {
	env, svc, _ := fakeFixture(t)
	course, owner := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	id := insertEnrollment(t, env, owner, course, "active")
	if _, err := statusOf(t, svc, enrollmenttest.SeedStudent(t, env), id); errCodeOf(err) != "not_your_enrollment" {
		t.Fatalf("another student's row: %v, want not_your_enrollment", err)
	}
}

// The database step creates the enrollment under the id the API chose, and a
// retried step (the same workflow run) leaves one row, not two.
func TestDoEnroll_UsesTheGivenEnrollmentID_AndARetryLeavesOneRow(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)
	id := uuid.Must(uuid.NewV7())
	in := courseflow.EnrollInput{EnrollmentID: id, StudentID: student, CourseID: course}

	for i := 0; i < 2; i++ {
		if err := runner.Start(context.Background(), courseflow.EnrollWorkflowName, courseflow.EnrollWorkflowID(id), in); err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
	}

	var n int64
	if err := env.DB.Raw(`SELECT count(*) FROM enrollments WHERE id = ? AND student_id = ? AND course_id = ?`, id, student, course).Row().Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d rows under the given id (err %v), want 1", n, err)
	}
	if total := enrollmenttest.CourseEnrollmentRows(t, env, course); total != 1 {
		t.Fatalf("%d rows for the course after a retried step, want 1", total)
	}
	if got := len(runner.Events()); got != 1 {
		t.Errorf("%d events recorded, want 1", got)
	}
}

// A run started before the API chose the id carries the zero id: the step picks one.
func TestDoEnroll_ZeroEnrollmentID_GetsOne(t *testing.T) {
	env := testenv.Setup(t)
	env.DB = env.ServiceDB(t, "course")
	runner := flowtest.Runner(env.DB)
	course, student := enrollmenttest.SeedCourse(t, env, nil), enrollmenttest.SeedStudent(t, env)

	err := runner.Start(context.Background(), courseflow.EnrollWorkflowName, "enroll-legacy",
		courseflow.EnrollInput{StudentID: student, CourseID: course})

	if err != nil {
		t.Fatal(err)
	}
	var id uuid.UUID
	if err := env.DB.Raw(`SELECT id FROM enrollments WHERE student_id = ? AND course_id = ?`, student, course).Row().Scan(&id); err != nil || id == uuid.Nil {
		t.Fatalf("enrollment id %v, err %v", id, err)
	}
}
