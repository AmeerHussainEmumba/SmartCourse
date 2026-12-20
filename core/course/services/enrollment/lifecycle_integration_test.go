//go:build integration

package enrollment_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
)

// lifecycleRunner records what course-api starts, and runs unarchive in process.
type lifecycleRunner struct {
	svc     *coursesvc.Service
	started []startCall
	events  []eventflow.EventInput
}

type startCall struct {
	name, id string
	in       any
	retry    bool
}

func (r *lifecycleRunner) Start(_ context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	r.started = append(r.started, startCall{name, id, in, eventflow.ResolveStartOptions(opts...).RetryFailed})
	return nil
}

func (r *lifecycleRunner) Run(ctx context.Context, name, id string, in any) (json.RawMessage, error) {
	ev, err := r.svc.StepUnarchive(ctx, step.Flow{Key: id + "/1", WorkflowID: id, Step: name}, in.(courseflow.CourseInput))
	if ev != nil {
		r.events = append(r.events, *ev)
	}
	return nil, err
}

// files is an object store of keys.
type files map[string]time.Time

func (f files) PresignUpload(context.Context, string, string, int64, time.Duration) (objectstore.PresignedUpload, error) {
	return objectstore.PresignedUpload{}, nil
}
func (f files) Stat(context.Context, string) (objectstore.AssetInfo, error) {
	return objectstore.AssetInfo{}, nil
}
func (f files) List(_ context.Context, prefix string, fn func([]objectstore.Object) (bool, error)) error {
	var objs []objectstore.Object
	for k, at := range f {
		if strings.HasPrefix(k, prefix) {
			objs = append(objs, objectstore.Object{Key: k, LastModified: at})
		}
	}
	_, err := fn(objs)
	return err
}
func (f files) Delete(_ context.Context, keys []string) error {
	for _, k := range keys {
		delete(f, k)
	}
	return nil
}

type lifeEnv struct {
	env
	course *coursesvc.Service
	runner *lifecycleRunner
	files  files
}

func setupLifecycle(t *testing.T) lifeEnv {
	e := setup(t)
	fs := files{}
	r := &lifecycleRunner{}
	cs := coursesvc.NewService(e.DB).WithPublishing(coursesvc.Publishing{Entries: authtest.Entries(e.RDB), Store: fs, Lifecycle: r})
	r.svc = cs
	return lifeEnv{env: e, course: cs, runner: r, files: fs}
}

// drive runs a started archive or delete the way the workflow does and returns
// every event.
func (l lifeEnv) drive(t *testing.T, call startCall) []eventflow.EventInput {
	t.Helper()
	ctx := context.Background()
	in := call.in.(courseflow.LifecycleInput)
	n := 0
	f := func(name string) step.Flow {
		n++
		return step.Flow{Key: call.id + "/" + name + "/" + string(rune('a'+n)), WorkflowID: call.id, Step: name}
	}
	var evs []eventflow.EventInput
	res, ev, err := l.course.StepArchive(ctx, f(courseflow.ActivityArchiveCourse), in)
	require.NoError(t, err)
	if res.Refused {
		return nil
	}
	if ev != nil {
		evs = append(evs, *ev)
	}
	reason := courseflow.ReasonArchived
	if in.Delete {
		reason = courseflow.ReasonDeleted
	}
	batch := courseflow.BatchInput{CourseID: in.CourseID, Reason: reason}
	for batch.Batch = 0; ; batch.Batch++ {
		b, bevs, err := l.svc.StepWithdrawBatch(ctx, f(courseflow.ActivityWithdrawBatch), batch)
		require.NoError(t, err)
		evs = append(evs, bevs...)
		if !b.More {
			break
		}
	}
	if !in.Delete {
		require.NoError(t, l.course.StepEndLifecycle(ctx, f(courseflow.ActivityEndLifecycle), courseflow.CourseInput{CourseID: in.CourseID}))
		return evs
	}
	for batch.Batch = 0; ; batch.Batch++ {
		b, err := l.svc.StepDeleteEnrollments(ctx, f(courseflow.ActivityDeleteEnrollments), batch)
		require.NoError(t, err)
		if !b.More {
			break
		}
	}
	ev, err = l.course.StepDeleteCourse(ctx, f(courseflow.ActivityDeleteCourse), courseflow.CourseInput{CourseID: in.CourseID})
	require.NoError(t, err)
	evs = append(evs, *ev)
	require.NoError(t, l.course.StepDeleteFiles(ctx, courseflow.CourseInput{CourseID: in.CourseID}))
	return evs
}

func (l lifeEnv) last() startCall { return l.runner.started[len(l.runner.started)-1] }

func TestArchiveUnarchive(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, _ := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	caller := coursesvc.Caller{UserID: owner}
	ann, bob := l.student(t, "Ann"), l.student(t, "Bob")
	_, err := l.svc.Enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	_, err = l.svc.Enroll(ctx, bob, c.ID, "k")
	require.NoError(t, err)

	_, err = l.course.Archive(ctx, coursesvc.Caller{UserID: uuid.New()}, c.ID)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	started, err := l.course.Archive(ctx, caller, c.ID)
	require.NoError(t, err)
	again, err := l.course.Archive(ctx, caller, c.ID)
	require.NoError(t, err)
	require.True(t, again.AlreadyRunning)
	require.Equal(t, started.WorkflowID, again.WorkflowID)
	require.Len(t, l.runner.started, 2)
	for _, call := range l.runner.started {
		require.Equal(t, started.WorkflowID, call.id)
		require.True(t, call.retry, "a second click starts a failed run anew (RetryFailedRuns)")
	}
	_, err = l.course.Delete(ctx, caller, c.ID)
	requireCode(t, err, "lifecycle_running", "a delete waits for the archive")
	requireCode(t, l.course.Unarchive(ctx, caller, c.ID), "lifecycle_running", "unarchive waits too")

	evs := l.drive(t, l.last())
	require.Equal(t, coursesvc.EventCourseArchived, evs[0].EventType)
	require.Len(t, evs, 3)
	for _, ev := range evs {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload))
	}
	require.Contains(t, string(evs[1].Payload), `"reason":"archived"`)
	_, err = l.svc.Enroll(ctx, l.student(t, "Cy"), c.ID, "k")
	require.ErrorIs(t, err, domain.ErrCourseUnavailable)
	_, err = l.course.Archive(ctx, caller, c.ID)
	require.ErrorIs(t, err, domain.ErrCourseArchived)

	require.NoError(t, l.course.Unarchive(ctx, caller, c.ID))
	require.Len(t, l.runner.events, 1)
	require.Equal(t, coursesvc.EventCourseUnarchived, l.runner.events[0].EventType)
	got, err := l.svc.Enroll(ctx, ann, c.ID, "again")
	require.NoError(t, err, "a withdrawn student may enroll again")
	require.NotEmpty(t, got.EnrollmentID)

	// Archive, unarchive, archive: three runs, three distinct event ids.
	_, err = l.course.Archive(ctx, caller, c.ID)
	require.NoError(t, err)
	evs2 := l.drive(t, l.last())
	require.NotEqual(t, evs[0].EventID, evs2[0].EventID)
}

// An instructor suspended since the click: the archive step refuses and clears
// the claim; a run started by a role change skips the check.
func TestArchiveRefusedForASuspendedInstructor(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, _ := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	_, err := l.course.Archive(ctx, coursesvc.Caller{UserID: owner}, c.ID)
	require.NoError(t, err)
	authtest.TokenWithStatus(t, l.RDB, owner, "instructor", "suspended")
	call := l.last()
	res, ev, err := l.course.StepArchive(ctx, step.Flow{Key: "x", WorkflowID: call.id, Step: "a"}, call.in.(courseflow.LifecycleInput))
	require.NoError(t, err)
	require.True(t, res.Refused)
	require.Nil(t, ev)
	var claim *string
	require.NoError(t, l.DB.Raw(`SELECT lifecycle_workflow_id FROM courses WHERE id = ?`, c.ID).Row().Scan(&claim))
	require.Nil(t, claim)

	// A role change's archive (BySystem) goes through.
	id := courseflow.SystemArchiveWorkflowID(c.ID, uuid.New())
	require.NoError(t, l.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = ? WHERE id = ?`, id, c.ID).Error)
	res, ev, err = l.course.StepArchive(ctx, step.Flow{Key: "y", WorkflowID: id, Step: "a"}, courseflow.LifecycleInput{CourseID: c.ID, BySystem: true})
	require.NoError(t, err)
	require.False(t, res.Refused)
	require.NotNil(t, ev)
}

func TestDeleteCourse(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, l1 := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	caller := coursesvc.Caller{UserID: owner}

	// A completed student keeps the certificate; an active one is withdrawn.
	done, active := l.student(t, "Done"), l.student(t, "Active")
	d, err := l.svc.Enroll(ctx, done, c.ID, "k")
	require.NoError(t, err)
	_, err = l.svc.CompleteLesson(as(done), done, d.EnrollmentID, l1.LessonKey)
	require.NoError(t, err)
	_, err = l.svc.Enroll(ctx, active, c.ID, "k")
	require.NoError(t, err)

	// Refused while another course requires it.
	adv, _ := liveCourse(t, l.env, "Advanced")
	require.NoError(t, l.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, adv.ID, c.ID).Error)
	_, err = l.course.Delete(ctx, caller, c.ID)
	requireCode(t, err, "is_prerequisite")
	require.NoError(t, l.DB.Exec(`DELETE FROM course_prerequisites WHERE course_id = ?`, adv.ID).Error)

	l.files["courses/"+c.ID.String()+"/assets/a.mp4"] = time.Now()
	l.files["courses/"+adv.ID.String()+"/assets/b.mp4"] = time.Now()
	_, err = l.course.Delete(ctx, caller, c.ID)
	require.NoError(t, err)
	evs := l.drive(t, l.last())
	types := []string{}
	for _, ev := range evs {
		types = append(types, ev.EventType)
	}
	require.Equal(t, []string{coursesvc.EventCourseArchived, "enrollment.student_withdrawn", coursesvc.EventCourseDeleted}, types)
	var n int64
	require.NoError(t, l.DB.Raw(`SELECT count(*) FROM courses WHERE id = ?`, c.ID).Scan(&n).Error)
	require.Zero(t, n)
	require.NoError(t, l.DB.Raw(`SELECT count(*) FROM enrollments WHERE course_id = ?`, c.ID).Scan(&n).Error)
	require.Zero(t, n)
	require.NoError(t, l.DB.Raw(`SELECT count(*) FROM certificates WHERE course_id = ?`, c.ID).Scan(&n).Error)
	require.EqualValues(t, 1, n, "the certificate survives")
	require.Len(t, l.files, 1, "only the other course's file is left")

	// A late step of the run after the delete is a refusal, not a retry loop.
	_, _, err = l.svc.StepWithdrawBatch(ctx, step.Flow{Key: "late", WorkflowID: l.last().id, Step: "w"}, courseflow.BatchInput{CourseID: c.ID, Batch: 9})
	requireCode(t, err, "lifecycle_superseded")
}

// The restart job finds stale claims; the cleanup removes old unreferenced
// files only.
func TestStaleLifecyclesAndUnusedFiles(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, lesson := liveCourse(t, l.env, "Go")
	id := courseflow.ArchiveWorkflowID(c.ID, uuid.New())
	require.NoError(t, l.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = ?, updated_at = now() - interval '1 hour' WHERE id = ?`, id, c.ID).Error)
	stale, err := l.course.StaleLifecycles(ctx, 10*time.Minute, 10)
	require.NoError(t, err)
	require.Len(t, stale, 1)
	require.Equal(t, id, stale[0].WorkflowID)

	used := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".mp4"
	require.NoError(t, l.DB.Exec(`UPDATE lessons SET asset_key = ? WHERE id = ?`, used, lesson.ID).Error)
	old := time.Now().Add(-48 * time.Hour)
	l.files[used] = old
	l.files["courses/"+c.ID.String()+"/assets/orphan.mp4"] = old
	l.files["courses/"+c.ID.String()+"/assets/fresh.mp4"] = time.Now()
	n, err := l.course.CleanUnusedFiles(ctx, 24*time.Hour)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Contains(t, l.files, used)
	require.Contains(t, l.files, "courses/"+c.ID.String()+"/assets/fresh.mp4")
}

// Review fixes (PR 6): a restarted run of an archive that already committed
// does not re-decide (the instructor was suspended since) and describes the
// same course_archived event; a failed start keeps the claim.
func TestArchiveRestartAndStartFailure(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, _ := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	_, err := l.course.Archive(ctx, coursesvc.Caller{UserID: owner}, c.ID)
	require.NoError(t, err)
	call := l.last()
	in := call.in.(courseflow.LifecycleInput)
	_, ev1, err := l.course.StepArchive(ctx, step.Flow{Key: call.id + "/run1", WorkflowID: call.id, Step: courseflow.ActivityArchiveCourse}, in)
	require.NoError(t, err)
	authtest.TokenWithStatus(t, l.RDB, owner, "instructor", "suspended")
	res, ev2, err := l.course.StepArchive(ctx, step.Flow{Key: call.id + "/run2", WorkflowID: call.id, Step: courseflow.ActivityArchiveCourse}, in)
	require.NoError(t, err)
	require.False(t, res.Refused, "a restarted run does not decide again")
	require.Equal(t, ev1.EventID, ev2.EventID)

	// A start that fails keeps the claim.
	other, _ := liveCourse(t, l.env, "Other")
	var o2 uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, other.ID).Row().Scan(&o2))
	failing := coursesvc.NewService(l.DB).WithPublishing(coursesvc.Publishing{Lifecycle: failingRunner{}})
	_, err = failing.Archive(ctx, coursesvc.Caller{UserID: o2}, other.ID)
	require.Error(t, err)
	var claim *string
	require.NoError(t, l.DB.Raw(`SELECT lifecycle_workflow_id FROM courses WHERE id = ?`, other.ID).Row().Scan(&claim))
	require.NotNil(t, claim, "the claim stays for the restart job")
}

type failingRunner struct{}

func (failingRunner) Start(context.Context, string, string, any, ...eventflow.StartOption) error {
	return fmt.Errorf("temporal down")
}
func (failingRunner) Run(context.Context, string, string, any) (json.RawMessage, error) {
	return nil, fmt.Errorf("temporal down")
}

// requireCode asserts err is the app error with code.
func requireCode(t *testing.T, err error, code string, msg ...any) {
	t.Helper()
	require.Error(t, err, msg...)
	ae, ok := apperrors.As(err)
	require.True(t, ok, "not an app error: %v", err)
	require.Equal(t, code, ae.Code, msg...)
}

// Review fix (PR 6, A1): a delete of a course archived earlier is decided
// afresh. The claim is written before the run starts and the course is
// already archived, which once read as "this run archived it, it has
// decided" and skipped both checks.
func TestDeleteOfAnArchivedCourseIsDecidedAfresh(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, _ := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	caller := coursesvc.Caller{UserID: owner}
	_, err := l.course.Archive(ctx, caller, c.ID)
	require.NoError(t, err)
	l.drive(t, l.last())
	claim := func() *string {
		var id *string
		require.NoError(t, l.DB.Raw(`SELECT lifecycle_workflow_id FROM courses WHERE id = ?`, c.ID).Row().Scan(&id))
		return id
	}

	// The instructor is suspended after the click: refused, the claim is
	// cleared, the course stays.
	_, err = l.course.Delete(ctx, caller, c.ID)
	require.NoError(t, err)
	authtest.TokenWithStatus(t, l.RDB, owner, "instructor", "suspended")
	require.Nil(t, l.drive(t, l.last()), "a suspended instructor's delete of an archived course is refused")
	require.Nil(t, claim())
	var n int64
	require.NoError(t, l.DB.Raw(`SELECT count(*) FROM courses WHERE id = ?`, c.ID).Scan(&n).Error)
	require.EqualValues(t, 1, n)

	// Another course lists it as a prerequisite after the click: refused too.
	authtest.Token(t, l.RDB, owner, "instructor")
	_, err = l.course.Delete(ctx, caller, c.ID)
	require.NoError(t, err)
	adv, _ := liveCourse(t, l.env, "Advanced")
	require.NoError(t, l.DB.Exec(`INSERT INTO course_prerequisites (course_id, prerequisite_id) VALUES (?, ?)`, adv.ID, c.ID).Error)
	call := l.last()
	res, _, err := l.course.StepArchive(ctx, step.Flow{Key: "k", WorkflowID: call.id, Step: courseflow.ActivityArchiveCourse}, call.in.(courseflow.LifecycleInput))
	require.NoError(t, err)
	require.True(t, res.Refused)
	require.Contains(t, res.Reason, "prerequisite")
	require.Nil(t, claim())
}

// Review fix (PR 6, A2): a run restarted from the start (new run id, so new
// activity keys) gets what the stopped run committed, events included, and
// hands those events off again: the archive's course_archived, every withdraw
// batch's student_withdrawn and course_deleted keep their ids.
func TestRestartedRunReplaysCommittedSteps(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, _ := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	for _, name := range []string{"Ann", "Bob"} {
		_, err := l.svc.Enroll(ctx, l.student(t, name), c.ID, "k")
		require.NoError(t, err)
	}
	_, err := l.course.Delete(ctx, coursesvc.Caller{UserID: owner}, c.ID)
	require.NoError(t, err)
	call := l.last()
	in := call.in.(courseflow.LifecycleInput)
	flow := func(run, activity string) step.Flow {
		return step.Flow{Key: call.id + "/" + run + "/" + activity, WorkflowID: call.id, Step: activity}
	}
	batch := courseflow.BatchInput{CourseID: c.ID, Reason: courseflow.ReasonDeleted}

	// Run 1 archives and withdraws, then stops before publishing the batch.
	_, arch1, err := l.course.StepArchive(ctx, flow("run1", courseflow.ActivityArchiveCourse), in)
	require.NoError(t, err)
	b1, w1, err := l.svc.StepWithdrawBatch(ctx, flow("run1", courseflow.ActivityWithdrawBatch), batch)
	require.NoError(t, err)
	require.Equal(t, 2, b1.Done)
	require.Len(t, w1, 2)

	// Run 2 (the restart) replays both steps and gets the same events.
	_, arch2, err := l.course.StepArchive(ctx, flow("run2", courseflow.ActivityArchiveCourse), in)
	require.NoError(t, err)
	require.Equal(t, arch1.EventID, arch2.EventID)
	b2, w2, err := l.svc.StepWithdrawBatch(ctx, flow("run2", courseflow.ActivityWithdrawBatch), batch)
	require.NoError(t, err)
	require.Equal(t, b1, b2)
	require.Len(t, w2, 2, "the stopped run's withdrawals are handed off again")
	for i := range w1 {
		require.Equal(t, w1[i].EventID, w2[i].EventID)
	}
	b, err := l.svc.StepDeleteEnrollments(ctx, flow("run2", courseflow.ActivityDeleteEnrollments), batch)
	require.NoError(t, err)
	require.False(t, b.More)
	del2, err := l.course.StepDeleteCourse(ctx, flow("run2", courseflow.ActivityDeleteCourse), courseflow.CourseInput{CourseID: c.ID})
	require.NoError(t, err)

	// Run 3, after the row is gone, still gets course_deleted, not a refusal.
	del3, err := l.course.StepDeleteCourse(ctx, flow("run3", courseflow.ActivityDeleteCourse), courseflow.CourseInput{CourseID: c.ID})
	require.NoError(t, err)
	require.Equal(t, del2.EventID, del3.EventID)
}

// Review fix (PR 6, B4): more enrollments than one batch take a second
// batch in each phase, numbered from 0 per phase.
func TestLifecycleBatchesPastOneBatch(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, _ := liveCourse(t, l.env, "Go")
	var owner uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT instructor_id::text FROM courses WHERE id = ?`, c.ID).Row().Scan(&owner))
	authtest.Token(t, l.RDB, owner, "instructor")
	total := courseflow.LifecycleBatch + 1
	require.NoError(t, l.DB.Exec(`INSERT INTO enrollments (id, student_id, course_id) SELECT gen_random_uuid(), gen_random_uuid(), ? FROM generate_series(1, ?)`, c.ID, total).Error)
	_, err := l.course.Delete(ctx, coursesvc.Caller{UserID: owner}, c.ID)
	require.NoError(t, err)
	call := l.last()
	f := func(activity string) step.Flow {
		return step.Flow{Key: uuid.NewString(), WorkflowID: call.id, Step: activity}
	}
	_, _, err = l.course.StepArchive(ctx, f(courseflow.ActivityArchiveCourse), call.in.(courseflow.LifecycleInput))
	require.NoError(t, err)
	batch := courseflow.BatchInput{CourseID: c.ID, Reason: courseflow.ReasonDeleted}
	b, evs, err := l.svc.StepWithdrawBatch(ctx, f(courseflow.ActivityWithdrawBatch), batch)
	require.NoError(t, err)
	require.True(t, b.More)
	require.Equal(t, courseflow.LifecycleBatch, b.Done)
	require.Len(t, evs, courseflow.LifecycleBatch)
	batch.Batch = 1
	b, evs, err = l.svc.StepWithdrawBatch(ctx, f(courseflow.ActivityWithdrawBatch), batch)
	require.NoError(t, err)
	require.False(t, b.More)
	require.Equal(t, 1, b.Done)
	require.Len(t, evs, 1)

	batch.Batch = 0
	d, err := l.svc.StepDeleteEnrollments(ctx, f(courseflow.ActivityDeleteEnrollments), batch)
	require.NoError(t, err)
	require.Equal(t, courseflow.Batch{Done: courseflow.LifecycleBatch, More: true}, d)
	batch.Batch = 1
	d, err = l.svc.StepDeleteEnrollments(ctx, f(courseflow.ActivityDeleteEnrollments), batch)
	require.NoError(t, err)
	require.Equal(t, courseflow.Batch{Done: 1, More: false}, d)
	var n int64
	require.NoError(t, l.DB.Raw(`SELECT count(*) FROM enrollments WHERE course_id = ?`, c.ID).Scan(&n).Error)
	require.Zero(t, n)
}

// Review fix (PR 6, B3): the cleanup checks a course's files under the
// course's locks, so a lesson edit naming an old unreferenced file that
// commits while the cleanup waits keeps it.
func TestCleanUnusedFilesWaitsForALessonEdit(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	c, lesson := liveCourse(t, l.env, "Go")
	var draft uuid.UUID
	require.NoError(t, l.DB.Raw(`SELECT version_id::text FROM lessons WHERE id = ?`, lesson.ID).Row().Scan(&draft))
	require.NoError(t, l.DB.Exec(`UPDATE course_versions SET slot = 'draft' WHERE id = ?`, draft).Error)
	key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".mp4"
	l.files[key] = time.Now().Add(-48 * time.Hour)

	// A lesson edit holds the draft row and names the file.
	tx := l.DB.Begin()
	require.NoError(t, tx.Exec(`SELECT 1 FROM course_versions WHERE id = ? FOR UPDATE`, draft).Error)
	require.NoError(t, tx.Exec(`UPDATE lessons SET asset_key = ? WHERE id = ?`, key, lesson.ID).Error)
	done := make(chan int, 1)
	go func() {
		n, err := l.course.CleanUnusedFiles(ctx, 24*time.Hour)
		if err != nil {
			n = -1
		}
		done <- n
	}()
	time.Sleep(500 * time.Millisecond)
	require.NoError(t, tx.Commit().Error)
	require.Equal(t, 0, <-done)
	require.Contains(t, l.files, key, "the file a lesson now names stays")
}
