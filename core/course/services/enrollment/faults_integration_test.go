//go:build integration

// What this file checks: every database call of the enrollment steps and of
// the public reads can fail, and a failure at any of them is returned (never
// swallowed, never turned into a business answer) and leaves nothing behind:
// no enrollment, progress, certificate, role-change record or stored flow
// result of the failed attempt, so Temporal's retry starts from a clean state.
// Each test sweeps the operation with its first, second, ... call failing
// (coursetest.Faults) and then checks the unfaulted run still does the work.
// It also checks the steps' authorization re-read when Redis is down or no
// entries are configured.
package enrollment_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// stepTables are the tables an enrollment step writes.
var stepTables = []string{"enrollments", "lesson_progress", "certificates", "flow_results", "role_change_seqs"}

type faultEnv struct {
	env
	faults *coursetest.Faults
	fsvc   *enrollmentsvc.Service // the service over the faulty pool
}

func setupFaults(t *testing.T) faultEnv {
	e := setup(t)
	fdb, f := coursetest.Faulty(t, e.DB)
	fsvc := enrollmentsvc.NewService(fdb).WithEntries(authtest.Entries(e.RDB))
	fsvc.WithFlows(newInProcess(fsvc))
	return faultEnv{env: e, faults: f, fsvc: fsvc}
}

// injected reports whether err is the fault (a failed exec, query or commit is
// ErrInjected; a failed single-row read is a cancelled context).
func injected(err error) bool {
	return errors.Is(err, coursetest.ErrInjected) || errors.Is(err, context.Canceled)
}

// sweepStep runs op with each of its database calls failing in turn and
// checks every faulted run returns the fault and changes none of the tables;
// it returns the unfaulted run's error.
func (e faultEnv) sweepStep(t *testing.T, op func() error) error {
	t.Helper()
	before := coursetest.Snapshot(t, e.DB, stepTables...)
	runs, err := e.faults.Sweep(t, op, func(n int, err error) {
		require.Truef(t, injected(err), "call %d failed but the step answered %v", n, err)
		require.Equalf(t, before, coursetest.Snapshot(t, e.DB, stepTables...), "call %d failed but something was written", n)
	})
	require.Greater(t, runs, 3, "the step makes several database calls")
	return err
}

// sweepRead is sweepStep for a public read: a failure is a 503, never a 404
// or a wrong answer.
func (e faultEnv) sweepRead(t *testing.T, op func() error) error {
	t.Helper()
	runs, err := e.faults.Sweep(t, op, func(n int, err error) {
		ae, ok := apperrors.As(err)
		require.Truef(t, ok && ae.HTTPStatus == http.StatusServiceUnavailable, "call %d failed: got %v, want a 503", n, err)
	})
	require.Positive(t, runs)
	return err
}

func TestFaults_StepEnrollWithASeatLimit(t *testing.T) {
	e := setupFaults(t)
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e.env, "Limited")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET enrollment_limit = 2 WHERE id = ?`, c.ID).Error)
	in := courseflow.EnrollInput{EnrollmentID: uuid.Must(uuid.NewV7()), StudentID: ann, CourseID: c.ID}
	f := step.Flow{Key: "enroll/1", WorkflowID: "enroll-w", Step: courseflow.ActivityEnroll}

	var got courseflow.Enrolled
	err := e.sweepStep(t, func() (err error) {
		got, _, err = e.fsvc.StepEnroll(as(ann), f, in)
		return err
	})
	require.NoError(t, err)
	require.Equal(t, in.EnrollmentID, got.EnrollmentID)
	var n int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM enrollments WHERE course_id = ?`, c.ID).Scan(&n).Error)
	require.EqualValues(t, 1, n, "the unfaulted run enrolled once")
}

func TestFaults_StepWithdrawBySelfAndByTheInstructor(t *testing.T) {
	e := setupFaults(t)
	ann := e.student(t, "Ann")
	bob := e.student(t, "Bob")
	c, _ := liveCourse(t, e.env, "Go")
	authtest.Token(t, e.RDB, c.InstructorID, "instructor")
	annE := coursetest.Enroll(t, e.DB, c.ID, ann)
	bobE := coursetest.Enroll(t, e.DB, c.ID, bob)

	self := step.Flow{Key: "w/1", WorkflowID: "withdraw-a", Step: courseflow.ActivityWithdraw}
	err := e.sweepStep(t, func() error {
		_, _, err := e.fsvc.StepWithdraw(as(ann), self, courseflow.WithdrawInput{EnrollmentID: annE, Reason: courseflow.ReasonSelf})
		return err
	})
	require.NoError(t, err)

	removed := step.Flow{Key: "w/2", WorkflowID: "withdraw-b", Step: courseflow.ActivityWithdraw}
	var ev any
	err = e.sweepStep(t, func() error {
		_, evp, err := e.fsvc.StepWithdraw(as(c.InstructorID), removed, courseflow.WithdrawInput{EnrollmentID: bobE, Reason: courseflow.ReasonRemoved})
		ev = evp
		return err
	})
	require.NoError(t, err)
	require.NotNil(t, ev)
}

func TestFaults_StepCompleteIssuesTheCertificateOrNothing(t *testing.T) {
	e := setupFaults(t)
	ann := e.student(t, "Ann")
	c, l := liveCourse(t, e.env, "Go")
	id := coursetest.Enroll(t, e.DB, c.ID, ann)
	f := step.Flow{Key: "c/1", WorkflowID: "complete-w", Step: courseflow.ActivityCompleteCourse}

	var got courseflow.Completed
	err := e.sweepStep(t, func() (err error) {
		got, _, err = e.fsvc.StepComplete(as(ann), f, courseflow.CompleteInput{EnrollmentID: id, LessonKey: l.LessonKey})
		return err
	})
	require.NoError(t, err)
	require.True(t, got.Completed)
	require.NotNil(t, got.CertificateID)
}

// CompleteLesson of a lesson that does not finish the course is its own
// transaction; the one that does runs the completion flow.
func TestFaults_CompleteLesson(t *testing.T) {
	e := setupFaults(t)
	ann := e.student(t, "Ann")
	c, l1 := coursetest.Course(t, e.DB, uuid.New(), "Two lessons")
	l2, err := coursesvc.NewService(e.DB).AddLesson(context.Background(), coursesvc.Caller{UserID: c.InstructorID}, l1.ModuleID,
		coursesvc.NewLesson{Title: "Lesson 2", ContentType: domain.ContentText, Content: []byte(`{"body":"two"}`), Position: 1})
	require.NoError(t, err)
	coursetest.GoLive(t, e.DB, c.ID)
	id := coursetest.Enroll(t, e.DB, c.ID, ann)

	// An ordinary lesson: every failure is a 503 around the fault, nothing kept.
	before := coursetest.Snapshot(t, e.DB, stepTables...)
	var got enrollmentsvc.LessonAccepted
	runs, err := e.faults.Sweep(t, func() (err error) {
		got, err = e.fsvc.CompleteLesson(as(ann), ann, id, l1.LessonKey)
		return err
	}, func(n int, err error) {
		ae, ok := apperrors.As(err)
		require.Truef(t, ok && ae.HTTPStatus == http.StatusServiceUnavailable && injected(err), "call %d: %v", n, err)
		require.Equal(t, before, coursetest.Snapshot(t, e.DB, stepTables...))
	})
	require.NoError(t, err)
	require.Greater(t, runs, 3)
	require.Equal(t, enrollmentsvc.LessonRecorded, got.Status)

	// The last lesson completes the course through the completion flow.
	err = e.sweepStep(t, func() (err error) {
		got, err = e.fsvc.CompleteLesson(as(ann), ann, id, l2.LessonKey)
		return err
	})
	require.NoError(t, err)
	require.Equal(t, enrollmentsvc.LessonCompleting, got.Status)
	var code string
	require.NoError(t, e.DB.Raw(`SELECT verification_code FROM certificates WHERE enrollment_id = ?`, id).Row().Scan(&code))
	require.NotEmpty(t, code, "the completion issued the certificate")
}

func TestFaults_StepRecheckCompletesOrWritesNothing(t *testing.T) {
	e := setupFaults(t)
	ann := e.student(t, "Ann")
	c, l := liveCourse(t, e.env, "Go")
	id := coursetest.Enroll(t, e.DB, c.ID, ann)
	require.NoError(t, e.DB.Exec(`INSERT INTO lesson_progress (enrollment_id, lesson_key) VALUES (?, ?)`, id, l.LessonKey).Error)
	other := coursetest.Enroll(t, e.DB, c.ID, e.student(t, "Bob")) // nothing done: stays active
	f := step.Flow{Key: "r/1", WorkflowID: "recheck-w", Step: courseflow.ActivityRecheck}

	var got courseflow.Rechecked
	err := e.sweepStep(t, func() (err error) {
		got, _, err = e.fsvc.StepRecheck(context.Background(), f, courseflow.RecheckInput{CourseID: c.ID})
		return err
	})
	require.NoError(t, err)
	require.Equal(t, 1, got.Completed)
	require.Nil(t, got.Next, "a short batch is the last")
	var active int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM enrollments WHERE id = ? AND completed_at IS NULL`, other).Scan(&active).Error)
	require.EqualValues(t, 1, active)
}

// lifecycleCourse is a live course with two active students, held by the
// lifecycle run workflowID.
func lifecycleCourse(t *testing.T, e faultEnv, workflowID string) domain.Course {
	c, _ := liveCourse(t, e.env, "Held")
	coursetest.Enroll(t, e.DB, c.ID, e.student(t, "Ann"))
	coursetest.Enroll(t, e.DB, c.ID, e.student(t, "Bob"))
	require.NoError(t, e.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = ?, archived_at = now() WHERE id = ?`, workflowID, c.ID).Error)
	return c
}

func TestFaults_StepWithdrawBatch(t *testing.T) {
	e := setupFaults(t)
	c := lifecycleCourse(t, e, "archive-w")
	f := step.Flow{Key: "b/1", WorkflowID: "archive-w", Step: courseflow.ActivityWithdrawBatch}
	var got courseflow.Batch
	err := e.sweepStep(t, func() (err error) {
		got, _, err = e.fsvc.StepWithdrawBatch(context.Background(), f, courseflow.BatchInput{CourseID: c.ID, Reason: courseflow.ReasonArchived})
		return err
	})
	require.NoError(t, err)
	require.Equal(t, 2, got.Done)
	require.False(t, got.More)
}

func TestFaults_StepDeleteEnrollments(t *testing.T) {
	e := setupFaults(t)
	c := lifecycleCourse(t, e, "delete-w")
	f := step.Flow{Key: "d/1", WorkflowID: "delete-w", Step: courseflow.ActivityDeleteEnrollments}
	var got courseflow.Batch
	err := e.sweepStep(t, func() (err error) {
		got, err = e.fsvc.StepDeleteEnrollments(context.Background(), f, courseflow.BatchInput{CourseID: c.ID})
		return err
	})
	require.NoError(t, err)
	require.Equal(t, 2, got.Done)

	// A run that no longer holds the course is refused and changes nothing.
	_, err = e.svc.StepDeleteEnrollments(context.Background(), step.Flow{Key: "d/2", WorkflowID: "someone-else", Step: "d"}, courseflow.BatchInput{CourseID: c.ID})
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, "lifecycle_superseded", ae.Code)
	_, err = e.svc.StepDeleteEnrollments(context.Background(), step.Flow{Key: "d/3", WorkflowID: "delete-w", Step: "d"}, courseflow.BatchInput{CourseID: uuid.New()})
	ae, ok = apperrors.As(err)
	require.True(t, ok, "a vanished course is a rejection, not a retry: %v", err)
	require.Equal(t, "lifecycle_superseded", ae.Code)
}

func TestFaults_StepWithdrawStudentBatch(t *testing.T) {
	e := setupFaults(t)
	ann := e.student(t, "Ann")
	a, _ := liveCourse(t, e.env, "A")
	b, _ := liveCourse(t, e.env, "B")
	coursetest.Enroll(t, e.DB, a.ID, ann)
	coursetest.Enroll(t, e.DB, b.ID, ann)
	authtest.TokenWithStatus(t, e.RDB, ann, "student", "suspended")
	f := step.Flow{Key: "s/1", WorkflowID: "role-change-w", Step: courseflow.ActivityWithdrawStudent}
	var got courseflow.Batch
	err := e.sweepStep(t, func() (err error) {
		got, _, err = e.fsvc.StepWithdrawStudentBatch(context.Background(), f, courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended, Seq: 3})
		return err
	})
	require.NoError(t, err)
	require.Equal(t, 2, got.Done)

	// An older role change (seq 2 < 3) stops without touching anything.
	res, evs, err := e.svc.StepWithdrawStudentBatch(context.Background(), step.Flow{Key: "s/2", WorkflowID: "w2", Step: "s"}, courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended, Seq: 2})
	require.NoError(t, err)
	require.True(t, res.Stopped)
	require.Empty(t, evs)
}

func TestFaults_PublicReadsAreA503(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e.env, "Go")
	id := coursetest.Enroll(t, e.DB, c.ID, ann)

	require.NoError(t, e.sweepRead(t, func() error { _, err := e.fsvc.Get(ctx, ann, id); return err }))
	require.NoError(t, e.sweepRead(t, func() error { _, err := e.fsvc.List(ctx, ann, nil, 10); return err }))
	var p enrollmentsvc.ProgressView
	require.NoError(t, e.sweepRead(t, func() (err error) { p, err = e.fsvc.Progress(ctx, ann, id); return err }))
	require.Equal(t, []uuid.UUID{}, p.Done, "no lesson done is an empty list, not null")
	require.Zero(t, p.Percent)
	// Remove's reads fail as 503 before the flow starts; the unfaulted run
	// withdraws the student.
	authtest.Token(t, e.RDB, c.InstructorID, "instructor")
	_, err := e.faults.Sweep(t, func() error {
		_, err := e.fsvc.Remove(as(c.InstructorID), c.InstructorID, c.ID, ann)
		return err
	}, func(n int, err error) { require.Errorf(t, err, "call %d", n) })
	require.NoError(t, err)
	_, err = e.svc.Remove(as(c.InstructorID), c.InstructorID, c.ID, ann)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "no active enrollment left")
	_, err = e.svc.Remove(ctx, uuid.New(), c.ID, ann)
	require.ErrorIs(t, err, domain.ErrCourseNotFound, "another instructor's course")
}

// The steps re-read the user's authorization entry: without entries they
// refuse to decide, and with Redis down the error is returned for a retry.
func TestSteps_WithoutEntriesOrWithRedisDown(t *testing.T) {
	e := setup(t)
	ann := e.student(t, "Ann")
	c, l := liveCourse(t, e, "Go")
	id := coursetest.Enroll(t, e.DB, c.ID, ann)

	none := enrollmentsvc.NewService(e.DB)
	_, _, err := none.StepEnroll(as(ann), step.Flow{Key: "n/1", WorkflowID: "n", Step: "s"}, courseflow.EnrollInput{EnrollmentID: uuid.New(), StudentID: ann, CourseID: c.ID})
	require.ErrorContains(t, err, "no authorization entries configured")

	down := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { _ = down.Close() })
	broken := enrollmentsvc.NewService(e.DB).WithEntries(auth.NewEntries(down, config.AuthRedisConfig{}))
	_, _, err = broken.StepComplete(as(ann), step.Flow{Key: "n/2", WorkflowID: "n2", Step: "s"}, courseflow.CompleteInput{EnrollmentID: id, LessonKey: l.LessonKey})
	require.Error(t, err)
	_, isApp := apperrors.As(err)
	require.False(t, isApp, "Redis down is retried, not a refusal: %v", err)
	authtest.TokenWithStatus(t, e.RDB, ann, "student", "suspended")
	_, _, err = broken.StepWithdrawStudentBatch(context.Background(), step.Flow{Key: "n/3", WorkflowID: "n3", Step: "s"}, courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended})
	require.Error(t, err)
	_, isApp = apperrors.As(err)
	require.False(t, isApp)

	// The enrollment was left alone by both.
	var n int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM enrollments WHERE id = ? AND completed_at IS NULL AND withdrawn_at IS NULL`, id).Scan(&n).Error)
	require.EqualValues(t, 1, n)
}

// A completion for another student's enrollment, or with no actor, is refused.
func TestStepComplete_OnlyTheStudentMayComplete(t *testing.T) {
	e := setup(t)
	ann := e.student(t, "Ann")
	c, l := liveCourse(t, e, "Go")
	id := coursetest.Enroll(t, e.DB, c.ID, ann)
	in := courseflow.CompleteInput{EnrollmentID: id, LessonKey: l.LessonKey}
	_, _, err := e.svc.StepComplete(context.Background(), step.Flow{Key: "o/1", WorkflowID: "o", Step: "s"}, in)
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, "not_authorized", ae.Code)
	_, _, err = e.svc.StepComplete(as(e.student(t, "Bob")), step.Flow{Key: "o/2", WorkflowID: "o2", Step: "s"}, in)
	ae, ok = apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, "not_authorized", ae.Code)
	_, _, err = e.svc.StepComplete(as(ann), step.Flow{Key: "o/3", WorkflowID: "o3", Step: "s"}, courseflow.CompleteInput{EnrollmentID: uuid.New(), LessonKey: l.LessonKey})
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound)
	_, _, err = e.svc.StepComplete(as(ann), step.Flow{Key: "o/4", WorkflowID: "o4", Step: "s"}, courseflow.CompleteInput{EnrollmentID: id, LessonKey: uuid.New()})
	require.ErrorIs(t, err, domain.ErrLessonNotInCourse)
}

// Certificates page newest first by (issued_at, id); a failed read is a 503,
// and a code that cannot be one (empty, too long) is a 404 without a query.
func TestCertificates_PagesAndFaults(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	ann := uuid.New()
	var want []uuid.UUID
	for i := range 5 {
		id := uuid.Must(uuid.NewV7())
		require.NoError(t, e.DB.Exec(`INSERT INTO certificates (id, verification_code, enrollment_id, student_id, course_id, student_name, course_title, issued_at)
			VALUES (?, ?, ?, ?, ?, 'Ann', 'Go', now() - make_interval(mins => ?))`, id, enrollmentsvc.NewVerificationCode(), uuid.New(), ann, uuid.New(), i).Error)
		want = append(want, id)
	}
	certs := certificatesvc.NewService(e.DB)
	var got []uuid.UUID
	var after *certificatesvc.Cursor
	for range 5 {
		page, err := certs.List(ctx, ann, after, 2)
		require.NoError(t, err)
		for _, c := range page {
			got = append(got, c.ID)
		}
		if len(page) < 2 {
			break
		}
		last := page[len(page)-1]
		after = &certificatesvc.Cursor{IssuedAt: last.IssuedAt, ID: last.ID}
	}
	require.Equal(t, want, got, "newest first, each once")

	_, err := certs.Verify(ctx, "   ")
	require.ErrorIs(t, err, domain.ErrCertificateNotFound)
	_, err = certs.Verify(ctx, string(make([]byte, 33)))
	require.ErrorIs(t, err, domain.ErrCertificateNotFound)

	fdb, faults := coursetest.Faulty(t, e.DB)
	fc := certificatesvc.NewService(fdb)
	is503 := func(n int, err error) {
		ae, ok := apperrors.As(err)
		require.Truef(t, ok && ae.HTTPStatus == http.StatusServiceUnavailable, "call %d: %v", n, err)
	}
	for _, op := range []func() error{
		func() error { _, err := fc.List(ctx, ann, nil, 10); return err },
		func() error { _, err := fc.Get(ctx, ann, want[0]); return err },
		func() error { _, err := fc.Verify(ctx, "ABCDEFGHJKLM"); return err },
	} {
		runs, err := faults.Sweep(t, op, is503)
		require.Positive(t, runs)
		if err != nil {
			require.ErrorIs(t, err, domain.ErrCertificateNotFound, "only Verify of an unknown code fails unfaulted")
		}
	}
}

// A course with more active students than a batch: the recheck hands back a
// cursor and the next batch starts after it; the lifecycle batch says More.
func TestBatches_MoreThanOneBatch(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, _ := liveCourse(t, e, "Big")
	require.NoError(t, e.DB.Exec(`INSERT INTO enrollments (id, student_id, course_id)
		SELECT gen_random_uuid(), gen_random_uuid(), ? FROM generate_series(1, ?)`, c.ID, courseflow.RecheckBatch+1).Error)

	first, evs, err := e.svc.StepRecheck(ctx, step.Flow{Key: "r/1", WorkflowID: "r", Step: "s"}, courseflow.RecheckInput{CourseID: c.ID})
	require.NoError(t, err)
	require.NotNil(t, first.Next, "a full batch has a next one")
	require.Zero(t, first.Completed, "nobody has done the lesson")
	require.Empty(t, evs)
	second, _, err := e.svc.StepRecheck(ctx, step.Flow{Key: "r/2", WorkflowID: "r", Step: "s"}, courseflow.RecheckInput{CourseID: c.ID, After: first.Next})
	require.NoError(t, err)
	require.Nil(t, second.Next, "the one left is the last batch")

	require.NoError(t, e.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = 'archive-big', archived_at = now() WHERE id = ?`, c.ID).Error)
	b, evs, err := e.svc.StepWithdrawBatch(ctx, step.Flow{Key: "b/1", WorkflowID: "archive-big", Step: "s"}, courseflow.BatchInput{CourseID: c.ID, Reason: courseflow.ReasonArchived})
	require.NoError(t, err)
	require.Equal(t, courseflow.LifecycleBatch, b.Done)
	require.True(t, b.More)
	require.Len(t, evs, courseflow.LifecycleBatch)
	b, _, err = e.svc.StepWithdrawBatch(ctx, step.Flow{Key: "b/2", WorkflowID: "archive-big", Step: "s"}, courseflow.BatchInput{CourseID: c.ID, Reason: courseflow.ReasonArchived, Batch: 1})
	require.NoError(t, err)
	require.Equal(t, 1, b.Done)
	require.False(t, b.More)
}

// A student's enrollments page newest first with a cursor.
func TestList_PagesNewestFirst(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	var want []uuid.UUID
	for i := range 3 {
		c, _ := liveCourse(t, e, fmt.Sprintf("C%d", i))
		id := coursetest.Enroll(t, e.DB, c.ID, ann)
		require.NoError(t, e.DB.Exec(`UPDATE enrollments SET enrolled_at = now() - make_interval(mins => ?) WHERE id = ?`, 10-i, id).Error)
		want = append([]uuid.UUID{id}, want...)
	}
	var got []uuid.UUID
	var after *enrollmentsvc.Cursor
	for range 4 {
		rows, err := e.svc.List(ctx, ann, after, 2)
		require.NoError(t, err)
		for _, r := range rows {
			got = append(got, r.ID)
			require.EqualValues(t, 1, r.Total)
		}
		if len(rows) < 2 {
			break
		}
		last := rows[len(rows)-1]
		after = &enrollmentsvc.Cursor{EnrolledAt: last.EnrolledAt, ID: last.ID}
	}
	require.Equal(t, want, got)
}
