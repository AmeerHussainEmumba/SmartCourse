//go:build integration

package enrollment_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	certificatesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/certificate"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	enrollmentsvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/enrollment"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
)

// inProcess runs each flow's step in process, as the orchestrator would, and
// keeps the events. A workflow id that has finished replays its answer, as
// eventflow.TemporalRunner does (REJECT_DUPLICATE, then the latest run's
// result): a success and a rejection (a 4xx, which closes the run) alike. Any
// other error leaves the run open and retrying in Temporal, so it is not kept.
type inProcess struct {
	svc    *enrollmentsvc.Service
	mu     sync.Mutex
	events []eventflow.EventInput
	runs   map[string]runAnswer
}

type runAnswer struct {
	out json.RawMessage
	err error
}

func (p *inProcess) Run(ctx context.Context, name, id string, in any) (json.RawMessage, error) {
	p.mu.Lock()
	if a, ok := p.runs[id]; ok {
		p.mu.Unlock()
		return a.out, a.err
	}
	p.mu.Unlock()
	f := step.Flow{Key: id + "/1", WorkflowID: id, Step: name}
	var res any
	var evs []eventflow.EventInput
	var err error
	switch v := in.(type) {
	case courseflow.EnrollInput:
		ctx = eventflow.WithActor(ctx, v.StudentID)
		var ev *eventflow.EventInput
		res, ev, err = p.svc.StepEnroll(ctx, f, v)
		if ev != nil {
			evs = append(evs, *ev)
		}
	case courseflow.WithdrawInput:
		var ev *eventflow.EventInput
		res, ev, err = p.svc.StepWithdraw(ctx, f, v)
		if ev != nil {
			evs = append(evs, *ev)
		}
	case courseflow.CompleteInput:
		res, evs, err = p.svc.StepComplete(ctx, f, v)
	default:
		return nil, fmt.Errorf("unexpected input %T", in)
	}
	if err != nil {
		if eventflow.IsRejection(eventflow.Fail(err)) {
			p.mu.Lock()
			p.runs[id] = runAnswer{err: err}
			p.mu.Unlock()
		}
		return nil, err
	}
	out, _ := json.Marshal(res)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runs[id] = runAnswer{out: out}
	p.events = append(p.events, evs...)
	return out, nil
}

func (p *inProcess) types() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, e := range p.events {
		out = append(out, e.EventType)
	}
	return out
}

type env struct {
	coursetest.Env
	svc    *enrollmentsvc.Service
	runner *inProcess
}

func setup(t *testing.T) env {
	e := coursetest.Setup(t)
	svc := enrollmentsvc.NewService(e.DB).WithEntries(authtest.Entries(e.RDB))
	r := &inProcess{svc: svc, runs: map[string]runAnswer{}}
	svc.WithRunner(r)
	return env{Env: e, svc: svc, runner: r}
}

// student makes an active student with a name and an authorization entry.
func (e env) student(t *testing.T, name string) uuid.UUID {
	id := uuid.New()
	authtest.Token(t, e.RDB, id, "student")
	coursetest.Name(t, e.DB, id, name)
	return id
}

func liveCourse(t *testing.T, e env, title string) (domain.Course, domain.Lesson) {
	c, l := coursetest.Course(t, e.DB, uuid.New(), title)
	coursetest.GoLive(t, e.DB, c.ID)
	return c, l
}

func TestEnroll_RefusalsAndTheEvent(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e, "Go")

	got, err := e.svc.Enroll(ctx, ann, c.ID, "key-1")
	require.NoError(t, err)
	require.Equal(t, c.ID, got.CourseID)
	again, err := e.svc.Enroll(ctx, ann, c.ID, "key-1")
	require.NoError(t, err)
	require.Equal(t, got.EnrollmentID, again.EnrollmentID, "the same key joins the first run")
	_, err = e.svc.Enroll(ctx, ann, c.ID, "key-2")
	require.ErrorIs(t, err, domain.ErrAlreadyEnrolled)
	_, err = e.svc.Enroll(ctx, ann, c.ID, "")
	require.Error(t, err)
	require.Equal(t, []string{enrollmentsvc.EventStudentEnrolled}, e.runner.types())
	require.NoError(t, eventstest.Check(enrollmentsvc.EventStudentEnrolled, e.runner.events[0].Payload))

	draftOnly, _ := coursetest.Course(t, e.DB, uuid.New(), "Draft")
	_, err = e.svc.Enroll(ctx, ann, draftOnly.ID, "k")
	require.ErrorIs(t, err, domain.ErrCourseUnavailable)
	_, err = e.svc.Enroll(ctx, ann, uuid.New(), "k")
	require.ErrorIs(t, err, domain.ErrCourseUnavailable)

	closed, _ := liveCourse(t, e, "Closed")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET enrollment_open = false WHERE id = ?`, closed.ID).Error)
	_, err = e.svc.Enroll(ctx, ann, closed.ID, "k")
	require.ErrorIs(t, err, domain.ErrEnrollmentClosed)

	archived, _ := liveCourse(t, e, "Archived")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, archived.ID).Error)
	_, err = e.svc.Enroll(ctx, ann, archived.ID, "k")
	require.ErrorIs(t, err, domain.ErrCourseUnavailable)

	// Prerequisites: a certificate of the prerequisite course is needed.
	adv, _ := liveCourse(t, e, "Advanced")
	require.NoError(t, e.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, adv.ID, c.ID).Error)
	_, err = e.svc.Enroll(ctx, ann, adv.ID, "k")
	require.ErrorIs(t, err, domain.ErrPrerequisiteNotMet)

	// A suspended student is refused by the deciding step.
	sus := uuid.New()
	authtest.TokenWithStatus(t, e.RDB, sus, "student", "suspended")
	_, err = e.svc.Enroll(ctx, sus, c.ID, "k")
	requireNotAuthorized(t, err)
	var n int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM enrollments WHERE student_id = ?`, sus).Scan(&n).Error)
	require.Zero(t, n, "nothing is written for a refused student")
}

// requireNotAuthorized checks err is the deciding step's not_authorized refusal.
func requireNotAuthorized(t *testing.T, err error) {
	t.Helper()
	var ae *apperrors.AppError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, "not_authorized", ae.Code)
}

// The seat limit holds under concurrent enrollments.
func TestEnroll_SeatLimitUnderConcurrency(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, _ := liveCourse(t, e, "Small")
	require.NoError(t, e.DB.Exec(`UPDATE courses SET enrollment_limit = 3 WHERE id = ?`, c.ID).Error)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, full := 0, 0
	for i := 0; i < 10; i++ {
		s := e.student(t, fmt.Sprintf("S%d", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.svc.Enroll(ctx, s, c.ID, "k")
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				ok++
			} else if err == domain.ErrCourseFull {
				full++
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 3, ok)
	require.Equal(t, 7, full)
}

func TestWithdrawRemoveAndReEnroll(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, _ := liveCourse(t, e, "Go")
	var instructor uuid.UUID
	require.NoError(t, e.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&instructor))

	got, err := e.svc.Enroll(ctx, ann, c.ID, "k1")
	require.NoError(t, err)
	_, err = e.svc.Withdraw(ctx, uuid.New(), got.EnrollmentID)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "someone else's enrollment")
	w, err := e.svc.Withdraw(as(ann), ann, got.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, got.EnrollmentID, w.EnrollmentID)
	_, err = e.svc.Withdraw(as(ann), ann, got.EnrollmentID)
	require.ErrorIs(t, err, domain.ErrEnrollmentInactive)

	// Enroll again, then the instructor removes the student.
	got2, err := e.svc.Enroll(ctx, ann, c.ID, "k2")
	require.NoError(t, err)
	require.NotEqual(t, got.EnrollmentID, got2.EnrollmentID)
	authtest.Token(t, e.RDB, instructor, "instructor")
	_, err = e.svc.Remove(ctx, uuid.New(), c.ID, ann)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	_, err = e.svc.Remove(as(instructor), instructor, c.ID, ann)
	require.NoError(t, err)
	_, err = e.svc.Remove(as(instructor), instructor, c.ID, ann)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound)
	types := e.runner.types()
	require.Equal(t, enrollmentsvc.EventStudentWithdrawn, types[len(types)-1])
	last := e.runner.events[len(e.runner.events)-1]
	require.NoError(t, eventstest.Check(enrollmentsvc.EventStudentWithdrawn, last.Payload))
	require.Contains(t, string(last.Payload), `"reason":"removed"`)
}

// Lessons complete one by one; the last one completes the course and issues
// the certificate, with both events; progress shows it; the certificate can
// be read by its owner and verified by anyone.
func TestCompleteLessonsAndCertificate(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann Lee")
	c, first := liveCourse(t, e, "Go")
	var second uuid.UUID
	require.NoError(t, e.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 1, 'Two', 'text') RETURNING lesson_key::text`, first.ModuleID, first.VersionID).Row().Scan(&second))
	got, err := e.svc.Enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)

	_, err = e.svc.CompleteLesson(as(ann), ann, got.EnrollmentID, uuid.New())
	require.ErrorIs(t, err, domain.ErrLessonNotInCourse)
	_, err = e.svc.CompleteLesson(ctx, uuid.New(), got.EnrollmentID, first.LessonKey)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound)
	res, err := e.svc.CompleteLesson(as(ann), ann, got.EnrollmentID, first.LessonKey)
	require.NoError(t, err)
	require.False(t, res.Completed)
	p, err := e.svc.Progress(ctx, ann, got.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, 50, p.Percent)

	res, err = e.svc.CompleteLesson(as(ann), ann, got.EnrollmentID, second)
	require.NoError(t, err)
	require.True(t, res.Completed)
	require.NotNil(t, res.CertificateID)
	types := e.runner.types()
	require.Equal(t, []string{enrollmentsvc.EventCourseCompleted, enrollmentsvc.EventCertificateIssued}, types[len(types)-2:])
	for _, ev := range e.runner.events[len(e.runner.events)-2:] {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload))
	}
	p, err = e.svc.Progress(ctx, ann, got.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, 100, p.Percent)
	n := len(e.runner.events)
	// A repeat after the completion committed (a client retrying a 503)
	// answers like the completion, with the same certificate and no event.
	for _, key := range []uuid.UUID{second, first.LessonKey} {
		again, err := e.svc.CompleteLesson(as(ann), ann, got.EnrollmentID, key)
		require.NoError(t, err)
		require.Equal(t, res, again)
	}
	require.Len(t, e.runner.events, n, "a repeat publishes nothing")
	_, err = e.svc.CompleteLesson(as(e.student(t, "Bob")), uuid.New(), got.EnrollmentID, second)
	require.ErrorIs(t, err, domain.ErrEnrollmentNotFound, "the ownership check stands for a repeat")
	// A lesson the completed enrollment never recorded (added by a later
	// publish) is still refused.
	var third uuid.UUID
	require.NoError(t, e.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 2, 'Three', 'text') RETURNING lesson_key::text`, first.ModuleID, first.VersionID).Row().Scan(&third))
	_, err = e.svc.CompleteLesson(as(ann), ann, got.EnrollmentID, third)
	require.ErrorIs(t, err, domain.ErrEnrollmentInactive)
	_, err = e.svc.Enroll(ctx, ann, c.ID, "again")
	require.ErrorIs(t, err, domain.ErrAlreadyEnrolled, "a completed course cannot be taken again")

	certs := certificatesvc.NewService(e.DB)
	cert, err := certs.Get(ctx, ann, *res.CertificateID)
	require.NoError(t, err)
	require.Equal(t, "Ann Lee", cert.StudentName)
	require.Equal(t, "Go", cert.CourseTitle)
	_, err = certs.Get(ctx, uuid.New(), *res.CertificateID)
	require.ErrorIs(t, err, domain.ErrCertificateNotFound)
	v, err := certs.Verify(ctx, " "+res.VerificationCode+" ")
	require.NoError(t, err)
	require.Equal(t, cert.ID, v.ID)
	_, err = certs.Verify(ctx, "NOPE")
	require.ErrorIs(t, err, domain.ErrCertificateNotFound)
	list, err := certs.List(ctx, ann, nil, 10)
	require.NoError(t, err)
	require.Len(t, list, 1)

	rows, err := e.svc.List(ctx, ann, nil, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "Go", rows[0].CourseTitle)

	// The prerequisite is now met for a course that requires Go.
	adv, _ := liveCourse(t, e, "Advanced")
	require.NoError(t, e.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, adv.ID, c.ID).Error)
	_, err = e.svc.Enroll(ctx, ann, adv.ID, "k")
	require.NoError(t, err)
}

// After a publish removes the lesson a student had not done, the recheck
// completes them; students with other lessons left stay active.
func TestRecheckCompletesStudentsWhoseLastMissingLessonWasRemoved(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, first := liveCourse(t, e, "Go")
	var secondID uuid.UUID
	var secondKey uuid.UUID
	require.NoError(t, e.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 1, 'Two', 'text') RETURNING lesson_key::text`, first.ModuleID, first.VersionID).Row().Scan(&secondKey))
	require.NoError(t, e.DB.Raw(`SELECT id::text FROM lessons WHERE lesson_key = ?`, secondKey).Row().Scan(&secondID))
	done, behind := e.student(t, "Done"), e.student(t, "Behind")
	d, err := e.svc.Enroll(ctx, done, c.ID, "k")
	require.NoError(t, err)
	_, err = e.svc.Enroll(ctx, behind, c.ID, "k")
	require.NoError(t, err)
	_, err = e.svc.CompleteLesson(as(done), done, d.EnrollmentID, first.LessonKey)
	require.NoError(t, err)

	// The republish removes lesson Two (simulated: the live lesson goes).
	require.NoError(t, e.DB.Exec(`DELETE FROM lessons WHERE id = ?`, secondID).Error)
	f := step.Flow{Key: "recheck-x/1", WorkflowID: "recheck-x", Step: courseflow.ActivityRecheck}
	res, evs, err := e.svc.StepRecheck(ctx, f, courseflow.RecheckInput{CourseID: c.ID})
	require.NoError(t, err)
	require.Equal(t, 1, res.Completed)
	require.Nil(t, res.Next)
	require.Len(t, evs, 2)
	got, err := e.svc.Get(ctx, done, d.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentCompleted, got.Status())

	// The stored result answers a retried batch.
	res2, evs2, err := e.svc.StepRecheck(ctx, f, courseflow.RecheckInput{CourseID: c.ID})
	require.NoError(t, err)
	require.Equal(t, res, res2)
	require.Equal(t, evs[0].EventID, evs2[0].EventID)
}

// A recheck that finds a finished student missing from the directory leaves
// them active, writing nothing (no completion without a certificate), and
// reports them as waiting; once the name has arrived, the workflow's next pass
// (a new run, so a new step key) completes and certifies them.
func TestRecheckLeavesANamelessStudentActive(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, first := liveCourse(t, e, "Go")
	var secondID uuid.UUID
	require.NoError(t, e.DB.Raw(`INSERT INTO lessons (id, module_id, version_id, lesson_key, position, title, content_type)
		VALUES (gen_random_uuid(), ?, ?, gen_random_uuid(), 1, 'Two', 'text') RETURNING id::text`, first.ModuleID, first.VersionID).Row().Scan(&secondID))
	ghost := uuid.New()
	authtest.Token(t, e.RDB, ghost, "student")
	g, err := e.svc.Enroll(ctx, ghost, c.ID, "k")
	require.NoError(t, err)
	_, err = e.svc.CompleteLesson(as(ghost), ghost, g.EnrollmentID, first.LessonKey)
	require.NoError(t, err)
	require.NoError(t, e.DB.Exec(`DELETE FROM lessons WHERE id = ?`, secondID).Error)

	f := step.Flow{Key: "recheck-n/run-1/1", WorkflowID: "recheck-n", Step: courseflow.ActivityRecheck}
	res, evs, err := e.svc.StepRecheck(ctx, f, courseflow.RecheckInput{CourseID: c.ID})
	require.NoError(t, err)
	require.Zero(t, res.Completed)
	require.Equal(t, 1, res.Waiting, "the skipped student is reported so the workflow runs another pass")
	require.Nil(t, res.Next)
	require.Empty(t, evs)
	got, err := e.svc.Get(ctx, ghost, g.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, got.Status(), "not completed without a certificate")

	coursetest.Name(t, e.DB, ghost, "Ghost")
	// A retry of the first pass's step replays its stored answer.
	res, _, err = e.svc.StepRecheck(ctx, f, courseflow.RecheckInput{CourseID: c.ID})
	require.NoError(t, err)
	require.Equal(t, 1, res.Waiting)

	// The second pass is a new run: a new key, a fresh look.
	f2 := step.Flow{Key: "recheck-n/run-2/1", WorkflowID: "recheck-n", Step: courseflow.ActivityRecheck}
	res, evs, err = e.svc.StepRecheck(ctx, f2, courseflow.RecheckInput{CourseID: c.ID})
	require.NoError(t, err)
	require.Equal(t, 1, res.Completed)
	require.Zero(t, res.Waiting)
	require.Len(t, evs, 2)
	require.Equal(t, enrollmentsvc.EventCourseCompleted, evs[0].EventType)
	require.Equal(t, enrollmentsvc.EventCertificateIssued, evs[1].EventType)
	got, err = e.svc.Get(ctx, ghost, g.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentCompleted, got.Status())
	var certs int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM certificates WHERE enrollment_id = ? AND student_name = 'Ghost'`, g.EnrollmentID).Scan(&certs).Error)
	require.EqualValues(t, 1, certs)
}

// Closing enrollment is the owner's direct change.
func TestSetEnrollmentOpen(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	owner := uuid.New()
	c, _ := coursetest.Course(t, e.DB, owner, "Switch")
	cs := coursesvc.NewService(e.DB)
	got, err := cs.SetEnrollmentOpen(ctx, coursesvc.Caller{UserID: owner}, c.ID, false)
	require.NoError(t, err)
	require.False(t, got.EnrollmentOpen)
	_, err = cs.SetEnrollmentOpen(ctx, coursesvc.Caller{UserID: uuid.New()}, c.ID, true)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
}

// as is a request context of user, as course-api's runner builds it (the flow's
// actor is the caller).
func as(user uuid.UUID) context.Context { return eventflow.WithActor(context.Background(), user) }

// Review fixes (PR 5): the withdraw step checks who acts (no actor, another
// student, an instructor who does not own the course are refused), and a
// completion waits for the student's name instead of issuing a nameless
// certificate.
func TestStepChecksActorAndName(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, l := liveCourse(t, e, "Go")
	got, err := e.svc.Enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	f := func(n string) step.Flow { return step.Flow{Key: n, WorkflowID: n, Step: "Withdraw"} }
	in := courseflow.WithdrawInput{EnrollmentID: got.EnrollmentID, Reason: courseflow.ReasonSelf}
	_, _, err = e.svc.StepWithdraw(ctx, f("a"), in)
	requireNotAuthorized(t, err) // no actor
	_, _, err = e.svc.StepWithdraw(as(e.student(t, "Bob")), f("b"), in)
	requireNotAuthorized(t, err) // another student
	other := uuid.New()
	authtest.Token(t, e.RDB, other, "instructor")
	_, _, err = e.svc.StepWithdraw(as(other), f("c"), courseflow.WithdrawInput{EnrollmentID: got.EnrollmentID, Reason: courseflow.ReasonRemoved})
	requireNotAuthorized(t, err) // an instructor who does not own the course
	still, err := e.svc.Get(ctx, ann, got.EnrollmentID)
	require.NoError(t, err)
	require.Equal(t, domain.EnrollmentActive, still.Status(), "no refused withdrawal changed the enrollment")

	// Nobody in the directory: the completion is refused (the workflow retries
	// it a few times), not issued nameless, and nothing is written.
	ghost := uuid.New()
	authtest.Token(t, e.RDB, ghost, "student")
	g, err := e.svc.Enroll(ctx, ghost, c.ID, "k")
	require.NoError(t, err)
	_, _, err = e.svc.StepComplete(as(ghost), step.Flow{Key: "d", WorkflowID: "d", Step: "Complete"}, courseflow.CompleteInput{EnrollmentID: g.EnrollmentID, LessonKey: l.LessonKey})
	require.ErrorIs(t, err, enrollmentsvc.ErrNamePending)
	var ae *apperrors.AppError
	require.True(t, eventflow.IsRejection(eventflow.Fail(err)), "a rejection, so the run closes")
	require.ErrorAs(t, err, &ae)
	require.Equal(t, courseflow.CodeNamePending, ae.Code)
	var progress int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM lesson_progress WHERE enrollment_id = ?`, g.EnrollmentID).Scan(&progress).Error)
	require.Zero(t, progress, "the refusal wrote nothing")
	var certs int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM certificates WHERE enrollment_id = ?`, g.EnrollmentID).Scan(&certs).Error)
	require.Zero(t, certs)
}

// Review fix (PR 5): a completion that was refused (the student suspended, the
// name not known yet) is not replayed for a later click; once the cause is
// gone, the next click completes the course.
func TestCompletion_ARefusalIsNotReplayedForTheNextClick(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	c, l := liveCourse(t, e, "Go")

	// Suspended at the click: the deciding step refuses; reinstated, the next
	// click completes.
	ann := e.student(t, "Ann")
	a, err := e.svc.Enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	authtest.TokenWithStatus(t, e.RDB, ann, "student", "suspended")
	_, err = e.svc.CompleteLesson(as(ann), ann, a.EnrollmentID, l.LessonKey)
	requireNotAuthorized(t, err)
	authtest.Token(t, e.RDB, ann, "student")
	res, err := e.svc.CompleteLesson(as(ann), ann, a.EnrollmentID, l.LessonKey)
	require.NoError(t, err)
	require.True(t, res.Completed, "the earlier refusal must not answer this click")

	// No name yet: refused; once the name has arrived, the next click completes.
	ghost := uuid.New()
	authtest.Token(t, e.RDB, ghost, "student")
	g, err := e.svc.Enroll(ctx, ghost, c.ID, "k")
	require.NoError(t, err)
	_, err = e.svc.CompleteLesson(as(ghost), ghost, g.EnrollmentID, l.LessonKey)
	require.ErrorIs(t, err, enrollmentsvc.ErrNamePending)
	coursetest.Name(t, e.DB, ghost, "Ghost")
	res, err = e.svc.CompleteLesson(as(ghost), ghost, g.EnrollmentID, l.LessonKey)
	require.NoError(t, err)
	require.True(t, res.Completed)
	require.NotNil(t, res.CertificateID)
}

// Review fix (PR 5): a double click starts two completion runs; the second
// finds the enrollment completed and answers the same certificate, with no
// event and no second certificate.
func TestCompletion_DoubleClickIsHarmless(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ann := e.student(t, "Ann")
	c, l := liveCourse(t, e, "Go")
	a, err := e.svc.Enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	in := courseflow.CompleteInput{EnrollmentID: a.EnrollmentID, LessonKey: l.LessonKey}
	first, evs, err := e.svc.StepComplete(as(ann), step.Flow{Key: "complete-1/1", WorkflowID: "complete-1", Step: "Complete"}, in)
	require.NoError(t, err)
	require.True(t, first.Completed)
	require.Len(t, evs, 2)
	second, evs, err := e.svc.StepComplete(as(ann), step.Flow{Key: "complete-2/1", WorkflowID: "complete-2", Step: "Complete"}, in)
	require.NoError(t, err)
	require.Equal(t, first, second, "the second click answers the first one's certificate")
	require.Empty(t, evs, "nothing happened twice")
	var certs int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM certificates WHERE enrollment_id = ?`, a.EnrollmentID).Scan(&certs).Error)
	require.EqualValues(t, 1, certs)

	// Through the public call, concurrently: every click answers the same
	// certificate (a click after the commit is answered as a repeat).
	bob := e.student(t, "Bob")
	b, err := e.svc.Enroll(ctx, bob, c.ID, "k")
	require.NoError(t, err)
	var wg sync.WaitGroup
	results := make([]courseflow.Completed, 4)
	errs := make([]error, 4)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = e.svc.CompleteLesson(as(bob), bob, b.EnrollmentID, l.LessonKey)
		}()
	}
	wg.Wait()
	var certID *uuid.UUID
	for i, err := range errs {
		require.NoError(t, err)
		require.True(t, results[i].Completed)
		if certID == nil {
			certID = results[i].CertificateID
		}
		require.Equal(t, *certID, *results[i].CertificateID)
	}
	require.NotNil(t, certID)
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM certificates WHERE enrollment_id = ?`, b.EnrollmentID).Scan(&certs).Error)
	require.EqualValues(t, 1, certs)
}
