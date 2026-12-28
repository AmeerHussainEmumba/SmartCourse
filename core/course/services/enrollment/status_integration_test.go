//go:build integration

// What this file checks: the public calls answer at once with the id of what
// they started (owner decision 2026-12-28), and the status reads (Get,
// Progress, StudentStatus) show the run: pending or withdrawing or completing
// while it runs, then the row's state, or the refusal's code.
package enrollment_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/services/flowstate"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// requireRequest checks r is action's request in state with reason (the
// message is the refusal's own text, only checked to be there).
func requireRequest(t *testing.T, r *domain.Request, action, state, reason string) {
	t.Helper()
	require.NotNil(t, r, "a %s request", action)
	require.Equal(t, action, r.Action)
	require.Equal(t, state, r.State)
	require.Equal(t, reason, r.Reason)
	if state != domain.RequestPending {
		require.NotEmpty(t, r.Message)
	}
}

func (e env) startCount() int {
	e.runner.mu.Lock()
	defer e.runner.mu.Unlock()
	return len(e.runner.starts)
}

func TestEnroll_TheIDIsDeterministicAndTheReadShowsTheRun(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann, bob := e.student(t, "Ann"), e.student(t, "Bob")
	c, _ := liveCourse(t, e, "Go")

	e.runner.hold(courseflow.EnrollWorkflowName)
	got, err := e.svc.Enroll(ctx, ann, c.ID, "key-1")
	require.NoError(t, err)
	want := courseflow.EnrollmentID(ann, c.ID, "key-1")
	require.Equal(t, enrollmentsvc.Accepted{EnrollmentID: want, CourseID: c.ID}, got)
	run := e.runner.run(courseflow.EnrollWorkflowID(want))
	require.NotNil(t, run)
	require.Equal(t, map[string]string{courseflow.EnrollMemoStudent: ann.String(), courseflow.EnrollMemoCourse: c.ID.String()}, run.memo,
		"the memo names the student and the course, as strings")

	// Pending while it runs: the id and course from the memo, no row.
	v, err := e.svc.Get(ctx, ann, want)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentPending, v.Status)
	require.Equal(t, want, v.Enrollment.ID)
	require.Equal(t, c.ID, v.Enrollment.CourseID)
	require.Nil(t, v.Request)
	_, err = e.svc.Get(ctx, bob, want)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "another student's pending enrollment is a 404")
	_, err = e.svc.Get(ctx, ann, uuid.New())
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "an id nothing knows is a 404")

	// The same key while it runs: the same id, the same run.
	again, err := e.svc.Enroll(ctx, ann, c.ID, "key-1")
	require.NoError(t, err)
	require.Equal(t, got, again)
	require.Equal(t, domain.EnrollmentPending, e.mustGet(t, ann, want).Status)

	e.runner.release(t, courseflow.EnrollWorkflowID(want))
	v = e.mustGet(t, ann, want)
	require.Equal(t, domain.EnrollmentActive, v.Status)
	require.NotZero(t, v.Enrollment.EnrolledAt)
	_, err = e.svc.Get(ctx, bob, want)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "another student's row is a 404")

	// A repeat after the commit answers from the row without starting.
	n := e.startCount()
	again, err = e.svc.Enroll(ctx, ann, c.ID, "key-1")
	require.NoError(t, err)
	require.Equal(t, got, again)
	require.Equal(t, n, e.startCount(), "nothing was started")

	// Another key is another id.
	other, err := e.svc.Enroll(ctx, bob, c.ID, "key-1")
	require.NoError(t, err)
	require.NotEqual(t, want, other.EnrollmentID, "the id names the student too")
}

func (e env) mustGet(t *testing.T, student, id uuid.UUID) enrollmentsvc.View {
	t.Helper()
	v, err := e.svc.Get(context.Background(), student, id)
	require.NoError(t, err)
	return v
}

func TestGet_RejectedWithTheReasonAndFailed(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann, bob := e.student(t, "Ann"), e.student(t, "Bob")
	c, _ := liveCourse(t, e, "Small")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET enrollment_limit = 1 WHERE id = ?`, c.ID).Error)

	first, err := e.svc.Enroll(ctx, ann, c.ID, "k1")
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, e.mustGet(t, ann, first.EnrollmentID).Status)

	rejected := func(student uuid.UUID, course uuid.UUID, key, reason string) {
		t.Helper()
		got, err := e.svc.Enroll(ctx, student, course, key)
		require.NoError(t, err, "a refusal of the deciding step is not the call's error")
		v := e.mustGet(t, student, got.EnrollmentID)
		require.Equal(t, domain.EnrollmentRejected, v.Status)
		require.Equal(t, got.EnrollmentID, v.Enrollment.ID)
		require.Equal(t, course, v.Enrollment.CourseID)
		requireRequest(t, v.Request, enrollmentsvc.ActionEnroll, domain.RequestRejected, reason)
		_, err = e.svc.Get(ctx, uuid.New(), got.EnrollmentID)
		require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "another student's refusal is a 404")
	}
	rejected(bob, c.ID, "k1", "course_full")
	roomy, _ := liveCourse(t, e, "Roomy")
	_, err = e.enroll(ctx, ann, roomy.ID, "k1")
	require.NoError(t, err)
	rejected(ann, roomy.ID, "k2", "already_enrolled")
	adv, _ := liveCourse(t, e, "Advanced")
	require.NoError(t, e.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, adv.ID, c.ID).Error)
	rejected(bob, adv.ID, "k1", "prerequisite_not_met")
	closed, _ := liveCourse(t, e, "Closed")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET enrollment_open = false WHERE id = ?`, closed.ID).Error)
	rejected(bob, closed.ID, "k1", "enrollment_closed")

	// The same key after a refusal answers the refusal again (it stands).
	again, err := e.svc.Enroll(ctx, bob, c.ID, "k1")
	require.NoError(t, err)
	requireRequest(t, e.mustGet(t, bob, again.EnrollmentID).Request, enrollmentsvc.ActionEnroll, domain.RequestRejected, "course_full")

	// A run that ended without deciding is failed, workflow_failed.
	e.runner.hold(courseflow.EnrollWorkflowName)
	open, _ := liveCourse(t, e, "Open")
	got, err := e.svc.Enroll(ctx, bob, open.ID, "k1")
	require.NoError(t, err)
	e.runner.fail(courseflow.EnrollWorkflowID(got.EnrollmentID))
	v := e.mustGet(t, bob, got.EnrollmentID)
	require.Equal(t, domain.EnrollmentFailed, v.Status)
	requireRequest(t, v.Request, enrollmentsvc.ActionEnroll, domain.RequestFailed, flowstate.CodeWorkflowFailed)
}

func TestWithdraw_WithdrawingThenWithdrawnAndARefusal(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e, "Go")
	got, err := e.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	id := got.EnrollmentID
	wid := courseflow.WithdrawWorkflowID(id)

	// Refused by the deciding step (no actor behind the request): the row
	// stays active and the refusal is the read's request.
	w, err := e.svc.Withdraw(ctx, ann, id)
	require.NoError(t, err)
	require.Equal(t, id, w)
	v := e.mustGet(t, ann, id)
	require.Equal(t, domain.EnrollmentActive, v.Status)
	requireRequest(t, v.Request, enrollmentsvc.ActionWithdraw, domain.RequestRejected, "not_authorized")

	// Asked again (RetryFailedRuns): the refused run runs again, held here.
	e.runner.hold(courseflow.WithdrawWorkflowName)
	w, err = e.svc.Withdraw(as(ann), ann, id)
	require.NoError(t, err)
	require.Equal(t, id, w)
	require.True(t, e.runner.run(wid).retry)
	v = e.mustGet(t, ann, id)
	require.Equal(t, domain.EnrollmentWithdrawing, v.Status)
	require.Nil(t, v.Request)
	// A second click while it runs joins it.
	n := len(e.runner.events)
	w, err = e.svc.Withdraw(as(ann), ann, id)
	require.NoError(t, err)
	require.Equal(t, id, w)

	e.runner.release(t, wid)
	v = e.mustGet(t, ann, id)
	require.Equal(t, domain.EnrollmentWithdrawn, v.Status)
	require.NotNil(t, v.Enrollment.WithdrawnAt)
	require.Nil(t, v.Request)
	require.Len(t, e.runner.events, n+1, "one withdrawal, one event")
	_, err = e.svc.Withdraw(as(ann), ann, id)
	require.ErrorIs(t, err, domain.ErrEnrollmentInactive)
}

func TestRemove_StudentStatusShowsTheRemoval(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e, "Go")
	inst := c.InstructorID
	authtest.Token(t, e.RDB, inst, "instructor")
	got, err := e.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	id := got.EnrollmentID

	v, err := e.svc.StudentStatus(ctx, inst, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, v.Status)
	require.Equal(t, id, v.Enrollment.ID)
	_, err = e.svc.StudentStatus(ctx, uuid.New(), c.ID, ann)
	require.ErrorIs(t, err, domain.ErrCourseNotFound, "another instructor's course")
	_, err = e.svc.StudentStatus(ctx, inst, uuid.New(), ann)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	_, err = e.svc.StudentStatus(ctx, inst, c.ID, uuid.New())
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "a student never enrolled")

	// Refused by the deciding step (no actor): active, the refusal shown.
	r, err := e.svc.Remove(ctx, inst, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, id, r)
	v, err = e.svc.StudentStatus(ctx, inst, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, v.Status)
	requireRequest(t, v.Request, enrollmentsvc.ActionRemove, domain.RequestRejected, "not_authorized")
	// The student's own read does not show the instructor's removal.
	require.Nil(t, e.mustGet(t, ann, id).Request)

	e.runner.hold(courseflow.WithdrawWorkflowName)
	r, err = e.svc.Remove(as(inst), inst, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, id, r)
	require.True(t, e.runner.run(courseflow.RemoveWorkflowID(id)).retry)
	v, err = e.svc.StudentStatus(ctx, inst, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentWithdrawing, v.Status)
	r, err = e.svc.Remove(as(inst), inst, c.ID, ann)
	require.NoError(t, err, "a second click while it runs joins it")
	require.Equal(t, id, r)

	e.runner.release(t, courseflow.RemoveWorkflowID(id))
	v, err = e.svc.StudentStatus(ctx, inst, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentWithdrawn, v.Status)
	require.NotNil(t, v.Enrollment.WithdrawnAt)
	require.Nil(t, v.Request)
	_, err = e.svc.Remove(as(inst), inst, c.ID, ann)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "not active any more")
}

func TestCompleteLesson_RecordedCompletingCompleted(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, first := liveCourse(t, e, "Go")
	var second uuid.UUID
	require.NoError(t, e.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 1, 'Two', 'text') RETURNING lesson_key::text`, first.ModuleID, first.VersionID).Row().Scan(&second))
	got, err := e.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	id := got.EnrollmentID

	n := e.startCount()
	acc, err := e.svc.CompleteLesson(as(ann), ann, id, first.LessonKey)
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonAccepted{EnrollmentID: id, LessonKey: first.LessonKey, Status: enrollmentsvc.LessonRecorded}, acc)
	require.Equal(t, n, e.startCount(), "an ordinary lesson starts no workflow")

	p, err := e.svc.Progress(ctx, ann, id)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, p.Status, "no completion has started for the lesson left")
	require.Nil(t, p.Request)

	e.runner.hold(courseflow.CompleteCourseWorkflowName)
	acc, err = e.svc.CompleteLesson(as(ann), ann, id, second)
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonAccepted{EnrollmentID: id, LessonKey: second, Status: enrollmentsvc.LessonCompleting}, acc)
	require.True(t, e.runner.run(courseflow.CompleteWorkflowID(id, second)).retry)
	p, err = e.svc.Progress(ctx, ann, id)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentCompleting, p.Status)
	require.False(t, p.CourseCompleted)
	require.Equal(t, 50, p.Percent, "the last lesson is recorded by the completion")
	require.Nil(t, p.Request)
	acc, err = e.svc.CompleteLesson(as(ann), ann, id, second)
	require.NoError(t, err, "a double click joins the run")
	require.Equal(t, enrollmentsvc.LessonCompleting, acc.Status)

	e.runner.release(t, courseflow.CompleteWorkflowID(id, second))
	p, err = e.svc.Progress(ctx, ann, id)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentCompleted, p.Status)
	require.True(t, p.CourseCompleted)
	require.Equal(t, 100, p.Percent)
	require.Nil(t, p.Request)
	acc, err = e.svc.CompleteLesson(as(ann), ann, id, second)
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonCompleted, acc.Status, "a repeat after the completion")
	require.Equal(t, domain.EnrollmentCompleted, e.mustGet(t, ann, id).Status)

	_, err = e.svc.Progress(ctx, uuid.New(), id)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound)
}

// The last lesson's completion answered not finished (a publish added a lesson
// while it ran) and a later publish removed that lesson: the lesson is recorded,
// nothing is left, the enrollment is still active, and the lesson's own
// completion id has completed. A click on the lesson again starts the completion
// under an id named by the live version, which completes the course once.
func TestCompleteLesson_ARepeatAfterTheLessonsChangedCompletes(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, first := liveCourse(t, e, "Go")
	got, err := e.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	id := got.EnrollmentID

	e.runner.hold(courseflow.CompleteCourseWorkflowName)
	acc, err := e.svc.CompleteLesson(as(ann), ann, id, first.LessonKey)
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonCompleting, acc.Status)
	// A publish adds lesson Two while the completion is queued (simulated).
	var secondID uuid.UUID
	require.NoError(t, e.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 1, 'Two', 'text') RETURNING id::text`, first.ModuleID, first.VersionID).Row().Scan(&secondID))
	e.runner.release(t, courseflow.CompleteWorkflowID(id, first.LessonKey))
	out, _ := e.runner.answer(courseflow.CompleteWorkflowID(id, first.LessonKey))
	require.JSONEq(t, `{"completed":false}`, string(out), "the lesson is recorded, the course is not done")
	require.Equal(t, domain.EnrollmentActive, e.mustGet(t, ann, id).Status)

	// A later publish removes Two (simulated; no recheck has completed Ann).
	require.NoError(t, e.DB.Exec(`DELETE FROM lessons WHERE id = ?`, secondID).Error)

	acc, err = e.svc.CompleteLesson(as(ann), ann, id, first.LessonKey)
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonCompleting, acc.Status)
	again := courseflow.CompleteAgainWorkflowID(id, first.LessonKey, first.VersionID)
	run := e.runner.run(again)
	require.NotNil(t, run, "a new completion, not a join of the completed one")
	require.True(t, run.retry)
	require.Equal(t, eventflow.FlowCompleted, run.state)
	p, err := e.svc.Progress(ctx, ann, id)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentCompleted, p.Status)
	require.True(t, p.CourseCompleted)
	require.Equal(t, []string{enrollmentsvc.EventCourseCompleted, enrollmentsvc.EventCertificateIssued}, e.runner.types()[len(e.runner.types())-2:])

	n := len(e.runner.types())
	acc, err = e.svc.CompleteLesson(as(ann), ann, id, first.LessonKey)
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonCompleted, acc.Status, "a repeat after the completion")
	require.Len(t, e.runner.types(), n, "completed once")
}

func TestCompleteLesson_ANamePendingRefusalIsTheProgressRequest(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, l := liveCourse(t, e, "Go")
	ghost := uuid.New()
	authtest.Token(t, e.RDB, ghost, "student")
	got, err := e.enroll(ctx, ghost, c.ID, "k")
	require.NoError(t, err)

	acc, err := e.svc.CompleteLesson(as(ghost), ghost, got.EnrollmentID, l.LessonKey)
	require.NoError(t, err, "the refusal is the status read's, not the call's")
	require.Equal(t, enrollmentsvc.LessonCompleting, acc.Status)
	p, err := e.svc.Progress(ctx, ghost, got.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, p.Status)
	require.False(t, p.CourseCompleted)
	requireRequest(t, p.Request, enrollmentsvc.ActionCompleteCourse, domain.RequestRejected, courseflow.CodeNamePending)
}

// Temporal not answering does not fail a read of a row: the row alone is
// answered. With no row, there is nothing to answer from: 503.
func TestStatusReads_ALookupErrorDegradesToTheRow(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e, "Go")
	authtest.Token(t, e.RDB, c.InstructorID, "instructor")
	got, err := e.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	_, err = e.svc.Withdraw(ctx, ann, got.EnrollmentID) // refused: no actor
	require.NoError(t, err)

	e.runner.lookErr = errors.New("temporal down")
	v, err := e.svc.Get(ctx, ann, got.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, v.Status)
	require.Nil(t, v.Request, "the refusal cannot be read; the row is still true")
	p, err := e.svc.Progress(ctx, ann, got.EnrollmentID)
	require.NoError(t, err, "one lesson left: the completion is looked up")
	require.Equal(t, domain.EnrollmentActive, p.Status)
	require.Nil(t, p.Request)
	s, err := e.svc.StudentStatus(ctx, c.InstructorID, c.ID, ann)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, s.Status)

	_, err = e.svc.Get(ctx, ann, uuid.New())
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, 503, ae.HTTPStatus, "no row: the run must be read")
}

// Without flows the calls answer 503 and a read of an unknown id is a 404.
func TestPublicCalls_WithoutFlows(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e, "Go")
	bare := enrollmentsvc.NewService(e.DB)
	_, err := bare.Enroll(ctx, ann, c.ID, "k")
	require.ErrorIs(t, err, apperrors.ErrUnavailable)
	_, err = bare.Get(ctx, ann, uuid.New())
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound)
	_, err = bare.Enroll(ctx, ann, c.ID, "")
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, "validation_failed", ae.Code, "the key is required")
}
