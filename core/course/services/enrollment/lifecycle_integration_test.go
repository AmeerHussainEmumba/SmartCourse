//go:build integration

package enrollment_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/events/eventstest"
)

// lifecycleRunner records what course-api starts; the tests run the started
// flows' steps themselves (drive, unarchive). Nothing is ever found by Lookup.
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

func (r *lifecycleRunner) Lookup(context.Context, string) (eventflow.FlowStatus, error) {
	return eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil
}

// unarchive runs the started unarchive call the way its workflow does.
func (r *lifecycleRunner) unarchive(ctx context.Context, call startCall) error {
	ev, err := r.svc.StepUnarchive(ctx, step.Flow{Key: call.id + "/1", WorkflowID: call.id, Step: call.name}, call.in.(courseflow.CourseInput))
	if ev != nil {
		r.events = append(r.events, *ev)
	}
	return err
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
	_, err := l.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	_, err = l.enroll(ctx, bob, c.ID, "k")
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
	_, err = l.course.Unarchive(ctx, caller, c.ID)
	requireCode(t, err, "lifecycle_running", "unarchive waits too")

	evs := l.drive(t, l.last())
	require.Equal(t, coursesvc.EventCourseArchived, evs[0].EventType)
	require.Len(t, evs, 3)
	for _, ev := range evs {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload))
	}
	require.Contains(t, string(evs[1].Payload), `"reason":"archived"`)
	_, err = l.enroll(ctx, l.student(t, "Cy"), c.ID, "k")
	require.ErrorIs(t, err, domain.ErrCourseUnavailable)
	_, err = l.course.Archive(ctx, caller, c.ID)
	require.ErrorIs(t, err, domain.ErrCourseArchived)

	var archivedAt time.Time
	require.NoError(t, l.DB.Raw(`SELECT archived_at FROM courses WHERE id = ?`, c.ID).Row().Scan(&archivedAt))
	un, err := l.course.Unarchive(ctx, caller, c.ID)
	require.NoError(t, err)
	require.Equal(t, courseflow.UnarchiveWorkflowID(c.ID, archivedAt), un.WorkflowID)
	require.Equal(t, startCall{name: courseflow.UnarchiveWorkflowName, id: un.WorkflowID, in: courseflow.CourseInput{CourseID: c.ID}, retry: true}, l.last())
	require.Empty(t, l.runner.events, "nothing changes before the workflow runs")
	require.NoError(t, l.runner.unarchive(ctx, l.last()))
	require.Len(t, l.runner.events, 1)
	require.Equal(t, coursesvc.EventCourseUnarchived, l.runner.events[0].EventType)
	got, err := l.enroll(ctx, ann, c.ID, "again")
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
	d, err := l.enroll(ctx, done, c.ID, "k")
	require.NoError(t, err)
	_, _, err = l.complete(as(done), done, d.EnrollmentID, l1.LessonKey)
	require.NoError(t, err)
	_, err = l.enroll(ctx, active, c.ID, "k")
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
func (failingRunner) Lookup(context.Context, string) (eventflow.FlowStatus, error) {
	return eventflow.FlowStatus{}, fmt.Errorf("temporal down")
}

// The role change's course steps (PR 7): a suspended student's enrollments are
// withdrawn (seats freed, reason suspended); a suspended instructor's live
// courses are claimed for system archives, a course held by another run is
// counted as waiting, and a second attempt skips what it claimed.
func TestRoleChangeCourseSteps(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	ann := l.student(t, "Ann")
	a, _ := liveCourse(t, l.env, "A")
	b, _ := liveCourse(t, l.env, "B")
	require.NoError(t, l.DB.Exec(`UPDATE courses SET enrollment_limit = 1 WHERE id = ?`, a.ID).Error)
	_, err := l.enroll(ctx, ann, a.ID, "k")
	require.NoError(t, err)
	_, err = l.enroll(ctx, ann, b.ID, "k")
	require.NoError(t, err)

	authtest.TokenWithStatus(t, l.RDB, ann, "student", "suspended") // the role change
	f := step.Flow{Key: "rc/1", WorkflowID: "role-change-x", Step: courseflow.ActivityWithdrawStudent}
	res, evs, err := l.svc.StepWithdrawStudentBatch(ctx, f, courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended})
	require.NoError(t, err)
	require.Equal(t, 2, res.Done)
	require.False(t, res.More)
	require.Len(t, evs, 2)
	for _, ev := range evs {
		require.NoError(t, eventstest.Check(ev.EventType, ev.Payload))
		require.Contains(t, string(ev.Payload), `"reason":"suspended"`)
	}
	_, err = l.enroll(ctx, l.student(t, "Bob"), a.ID, "k")
	require.NoError(t, err, "the seat was freed")

	inst := uuid.New()
	mine1, _ := coursetest.Course(t, l.DB, inst, "Mine 1")
	mine2, _ := coursetest.Course(t, l.DB, inst, "Mine 2")
	held, _ := coursetest.Course(t, l.DB, inst, "Held")
	coursetest.Course(t, l.DB, inst, "Draft only")
	for _, id := range []uuid.UUID{mine1.ID, mine2.ID, held.ID} {
		coursetest.GoLive(t, l.DB, id)
	}
	require.NoError(t, l.DB.Exec(`UPDATE courses SET lifecycle_workflow_id = ? WHERE id = ?`, courseflow.ArchiveWorkflowID(held.ID, uuid.New()), held.ID).Error)
	in := courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "role-change-y"}
	claimed, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "c/1", WorkflowID: "role-change-courses-y", Step: "claim"}, in)
	require.NoError(t, err)
	require.Len(t, claimed.Courses, 2)
	require.Equal(t, 1, claimed.Waiting)
	for _, c := range claimed.Courses {
		name, li, ok := courseflow.InputFromWorkflowID(c.CourseID, c.WorkflowID)
		require.True(t, ok)
		require.Equal(t, courseflow.ArchiveWorkflowName, name)
		require.True(t, li.BySystem)
	}
	again, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "c/2", WorkflowID: "role-change-courses-y", Step: "claim"}, in)
	require.NoError(t, err)
	require.Empty(t, again.Courses, "already claimed by this role change")
	require.Equal(t, 1, again.Waiting)
}

// Review fixes (PR 7): a user active again stops both steps; a course that
// was archived or handed on since the list is not claimed.
func TestRoleChangeStepsStopForAnActiveUser(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	ann := l.student(t, "Ann") // l.student writes an active entry
	a, _ := liveCourse(t, l.env, "A")
	_, err := l.enroll(ctx, ann, a.ID, "k")
	require.NoError(t, err)
	res, evs, err := l.svc.StepWithdrawStudentBatch(ctx, step.Flow{Key: "s/1", WorkflowID: "w", Step: "s"}, courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended})
	require.NoError(t, err)
	require.True(t, res.Stopped)
	require.Empty(t, evs)

	inst := uuid.New()
	authtest.Token(t, l.RDB, inst, "instructor")
	c, _ := coursetest.Course(t, l.DB, inst, "Mine")
	coursetest.GoLive(t, l.DB, c.ID)
	claimed, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "c/1", WorkflowID: "w2", Step: "c"}, courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "rc"})
	require.NoError(t, err)
	require.True(t, claimed.Stopped)
	require.Empty(t, claimed.Courses)
}

// DR-036: an active instructor demoted to another role has their live courses
// claimed for archives marked by the demotion (archive_cause demoted); the
// normal archive withdraws their students (reason archived). Promoted back,
// exactly those courses are unarchived (the students stay withdrawn): not a
// course the owner archived, not one a suspension archived, not a draft, not
// one deleted since. A course the demotion's archive has archived and still
// holds waits; one it has claimed but not yet archived is let go (the claim is
// cleared, its archive finds the course lost and changes nothing, the students
// stay enrolled).
func TestDemotionArchivesAndPromotionUnarchives(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	inst := uuid.New()
	mine1, _ := coursetest.Course(t, l.DB, inst, "Mine 1")
	mine2, _ := coursetest.Course(t, l.DB, inst, "Mine 2")
	mine3, _ := coursetest.Course(t, l.DB, inst, "Claimed only")
	gone, _ := coursetest.Course(t, l.DB, inst, "Gone")
	own, _ := coursetest.Course(t, l.DB, inst, "Owner archived")
	susp, _ := coursetest.Course(t, l.DB, inst, "Suspension archived")
	draft, _ := coursetest.Course(t, l.DB, inst, "Draft only")
	for _, id := range []uuid.UUID{mine1.ID, mine2.ID, mine3.ID, gone.ID, own.ID, susp.ID} {
		coursetest.GoLive(t, l.DB, id)
	}
	ann := l.student(t, "Ann")
	_, err := l.enroll(ctx, ann, mine1.ID, "k")
	require.NoError(t, err)
	_, err = l.enroll(ctx, ann, mine3.ID, "k")
	require.NoError(t, err)

	// The owner archived one course before; a suspension archived another.
	authtest.Token(t, l.RDB, inst, "instructor")
	_, err = l.course.Archive(ctx, coursesvc.Caller{UserID: inst}, own.ID)
	require.NoError(t, err)
	l.drive(t, l.last())
	authtest.TokenWithStatus(t, l.RDB, inst, "instructor", "suspended")
	sys, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "s/1", WorkflowID: "role-change-courses-x", Step: "claim"},
		courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "role-change-s"})
	require.NoError(t, err)
	for _, c := range sys.Courses {
		name, in, _ := courseflow.InputFromWorkflowID(c.CourseID, c.WorkflowID)
		require.False(t, in.Demoted)
		if c.CourseID == susp.ID {
			l.drive(t, startCall{name: name, id: c.WorkflowID, in: in})
		} else {
			require.NoError(t, l.course.StepEndLifecycle(ctx, step.Flow{Key: c.WorkflowID + "/end", WorkflowID: c.WorkflowID, Step: "end"}, courseflow.CourseInput{CourseID: c.CourseID}))
		}
	}

	// Reactivated, then demoted to a student (active).
	authtest.Token(t, l.RDB, inst, "student")
	in := courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "role-change-d", Demoted: true}
	claimed, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "d/1", WorkflowID: "role-change-courses-x", Step: "claim"}, in)
	require.NoError(t, err)
	require.False(t, claimed.Stopped)
	require.Len(t, claimed.Courses, 4, "the live courses; not the archived ones or the draft")
	runs := map[uuid.UUID]startCall{}
	for _, c := range claimed.Courses {
		require.Contains(t, c.WorkflowID, "-demoted-")
		name, li, ok := courseflow.InputFromWorkflowID(c.CourseID, c.WorkflowID)
		require.True(t, ok)
		require.True(t, li.BySystem && li.Demoted)
		runs[c.CourseID] = startCall{name: name, id: c.WorkflowID, in: li}
	}
	evs := l.drive(t, runs[mine1.ID])
	require.Equal(t, coursesvc.EventCourseArchived, evs[0].EventType)
	require.Len(t, evs, 2)
	require.Contains(t, string(evs[1].Payload), `"reason":"archived"`)
	l.drive(t, runs[gone.ID])
	cause := func(id uuid.UUID) *string {
		var c *string
		require.NoError(t, l.DB.Raw(`SELECT archive_cause FROM courses WHERE id = ?`, id).Row().Scan(&c))
		return c
	}
	require.Equal(t, courseflow.ArchiveCauseDemoted, *cause(mine1.ID))
	require.Nil(t, cause(own.ID))
	require.Nil(t, cause(susp.ID))
	// A demotion-archived course deleted before the promotion.
	require.NoError(t, l.DB.Exec(`DELETE FROM courses WHERE id = ?`, gone.ID).Error)

	// A demotion's claim stops once the user is an active instructor again;
	// the unarchive stops while they are not one.
	authtest.Token(t, l.RDB, inst, "instructor")
	stopped, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "d/2", WorkflowID: "role-change-courses-x", Step: "claim"}, in)
	require.NoError(t, err)
	require.True(t, stopped.Stopped)
	for _, entry := range []func(){
		func() { authtest.Token(t, l.RDB, inst, "student") },
		func() { authtest.TokenWithStatus(t, l.RDB, inst, "instructor", "suspended") },
	} {
		entry()
		res, uevs, err := l.course.StepUnarchiveDemoted(ctx, step.NewFlow(), courseflow.UnarchiveDemotedInput{InstructorID: inst, RoleChangeWorkflow: "role-change-p"})
		require.NoError(t, err)
		require.True(t, res.Stopped)
		require.Empty(t, uevs)
	}

	// mine2's archive has archived it and is still withdrawing (its first
	// step only); mine3's has claimed it and not started.
	_, _, err = l.course.StepArchive(ctx, step.Flow{Key: runs[mine2.ID].id + "/first", WorkflowID: runs[mine2.ID].id, Step: courseflow.ActivityArchiveCourse}, runs[mine2.ID].in.(courseflow.LifecycleInput))
	require.NoError(t, err)

	// Promoted back (no entry yet: the role change deleted it). mine2 waits;
	// mine3 is let go.
	require.NoError(t, l.RDB.Del(ctx, auth.UserKey(inst)).Err())
	unarchive := courseflow.UnarchiveDemotedInput{InstructorID: inst, RoleChangeWorkflow: "role-change-p"}
	f := step.Flow{Key: "p/1", WorkflowID: "role-change-courses-x", Step: courseflow.ActivityUnarchiveDemoted}
	res, uevs, err := l.course.StepUnarchiveDemoted(ctx, f, unarchive)
	require.NoError(t, err)
	require.Equal(t, courseflow.UnarchivedDemoted{Done: 1, Waiting: 1, Released: 1}, res)
	require.Len(t, uevs, 1)
	require.Equal(t, coursesvc.EventCourseUnarchived, uevs[0].EventType)
	require.Equal(t, mine1.ID, uevs[0].AggregateID)
	require.NoError(t, eventstest.Check(uevs[0].EventType, uevs[0].Payload))
	again, againEvs, err := l.course.StepUnarchiveDemoted(ctx, f, unarchive)
	require.NoError(t, err)
	require.Equal(t, res, again, "a retried step returns its first answer")
	require.Equal(t, uevs[0].EventID, againEvs[0].EventID)
	firstCycle := uevs[0].EventID

	// mine3's archive, started late, finds the course lost and changes
	// nothing: live, unclaimed, Ann still enrolled.
	_, _, err = l.course.StepArchive(ctx, step.Flow{Key: runs[mine3.ID].id + "/first", WorkflowID: runs[mine3.ID].id, Step: courseflow.ActivityArchiveCourse}, runs[mine3.ID].in.(courseflow.LifecycleInput))
	require.Error(t, err)
	require.Contains(t, err.Error(), "lifecycle_superseded")
	var holder *string
	require.NoError(t, l.DB.Raw(`SELECT lifecycle_workflow_id FROM courses WHERE id = ?`, mine3.ID).Row().Scan(&holder))
	require.Nil(t, holder)
	var annLeft *time.Time
	require.NoError(t, l.DB.Raw(`SELECT withdrawn_at FROM enrollments WHERE student_id = ? AND course_id = ?`, ann, mine3.ID).Row().Scan(&annLeft))
	require.Nil(t, annLeft, "the released course's students stay enrolled")

	l.drive(t, runs[mine2.ID])
	res, uevs, err = l.course.StepUnarchiveDemoted(ctx, step.Flow{Key: "p/2", WorkflowID: "role-change-courses-x", Step: courseflow.ActivityUnarchiveDemoted}, unarchive)
	require.NoError(t, err)
	require.Equal(t, courseflow.UnarchivedDemoted{Done: 1}, res)
	require.Equal(t, mine2.ID, uevs[0].AggregateID)

	archived := func(id uuid.UUID) bool {
		var at *time.Time
		require.NoError(t, l.DB.Raw(`SELECT archived_at FROM courses WHERE id = ?`, id).Row().Scan(&at))
		return at != nil
	}
	require.False(t, archived(mine1.ID))
	require.False(t, archived(mine2.ID))
	require.Nil(t, cause(mine1.ID), "unarchiving clears the cause")
	require.False(t, archived(mine3.ID), "the released course was never archived")
	require.True(t, archived(own.ID), "the owner's archive stays")
	require.True(t, archived(susp.ID), "a suspension's archive stays")
	require.False(t, archived(draft.ID))
	var draftLive *time.Time
	require.NoError(t, l.DB.Raw(`SELECT first_published_at FROM courses WHERE id = ?`, draft.ID).Row().Scan(&draftLive))
	require.Nil(t, draftLive, "the draft is untouched")
	var withdrawn *time.Time
	require.NoError(t, l.DB.Raw(`SELECT withdrawn_at FROM enrollments WHERE student_id = ? AND course_id = ?`, ann, mine1.ID).Row().Scan(&withdrawn))
	require.NotNil(t, withdrawn, "the withdrawn student stays withdrawn")

	// Nothing left: a second promotion unarchives nothing.
	res, _, err = l.course.StepUnarchiveDemoted(ctx, step.NewFlow(), courseflow.UnarchiveDemotedInput{InstructorID: inst, RoleChangeWorkflow: "role-change-p"})
	require.NoError(t, err)
	require.Equal(t, courseflow.UnarchivedDemoted{}, res)

	// A second demote and promote cycle: the course side's workflow id and
	// step are the same as the first cycle's (one per user), yet
	// course_unarchived has a new event id (named by the promotion), so
	// consumers keyed by event id record it.
	authtest.Token(t, l.RDB, inst, "student")
	second, err := l.course.StepClaimInstructorArchives(ctx, step.Flow{Key: "d2/1", WorkflowID: "role-change-courses-x", Step: "claim"},
		courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "role-change-d2", Demoted: true})
	require.NoError(t, err)
	for _, c := range second.Courses {
		if c.CourseID == mine1.ID {
			name, li, _ := courseflow.InputFromWorkflowID(c.CourseID, c.WorkflowID)
			l.drive(t, startCall{name: name, id: c.WorkflowID, in: li})
		} else {
			require.NoError(t, l.course.StepEndLifecycle(ctx, step.Flow{Key: c.WorkflowID + "/end", WorkflowID: c.WorkflowID, Step: "end"}, courseflow.CourseInput{CourseID: c.CourseID}))
		}
	}
	require.NoError(t, l.RDB.Del(ctx, auth.UserKey(inst)).Err())
	res, uevs, err = l.course.StepUnarchiveDemoted(ctx, step.Flow{Key: "p2/1", WorkflowID: "role-change-courses-x", Step: courseflow.ActivityUnarchiveDemoted},
		courseflow.UnarchiveDemotedInput{InstructorID: inst, RoleChangeWorkflow: "role-change-p2"})
	require.NoError(t, err)
	require.Equal(t, 1, res.Done)
	require.Equal(t, mine1.ID, uevs[0].AggregateID)
	require.NotEqual(t, firstCycle, uevs[0].EventID, "each cycle's course_unarchived has its own id")
}

// A role change whose course side starts late (its workflow stalled before
// starting it) must not undo a newer change: every role-change step records
// its seq as the user's newest and stops when a newer one is recorded, even
// with no authorization entry (which otherwise means "proceed").
func TestRoleChangeStepsStopForAnOlderChange(t *testing.T) {
	l := setupLifecycle(t)
	ctx := context.Background()
	inst := uuid.New()
	c, _ := coursetest.Course(t, l.DB, inst, "Mine")
	coursetest.GoLive(t, l.DB, c.ID)
	ann := l.student(t, "Ann")
	_, err := l.enroll(ctx, ann, c.ID, "k")
	require.NoError(t, err)
	require.NoError(t, l.RDB.Del(ctx, auth.UserKey(ann)).Err())

	// The newer change (seq 5) ran its course step: a promotion for inst, a
	// reactivation for Ann.
	_, _, err = l.course.StepUnarchiveDemoted(ctx, step.NewFlow(), courseflow.UnarchiveDemotedInput{InstructorID: inst, RoleChangeWorkflow: "rc-5", Seq: 5})
	require.NoError(t, err)
	rec, err := l.course.StepRecordRoleChange(ctx, step.NewFlow(), courseflow.RoleChangeSeqInput{UserID: ann, Seq: 5})
	require.NoError(t, err)
	require.False(t, rec.Stopped)

	// The older demotion (seq 4) starts its course side late: nothing claimed.
	claimed, err := l.course.StepClaimInstructorArchives(ctx, step.NewFlow(), courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "rc-4", Demoted: true, Seq: 4})
	require.NoError(t, err)
	require.True(t, claimed.Stopped)
	require.Empty(t, claimed.Courses)
	var holder *string
	require.NoError(t, l.DB.Raw(`SELECT lifecycle_workflow_id FROM courses WHERE id = ?`, c.ID).Row().Scan(&holder))
	require.Nil(t, holder)
	// The mirror: an older promotion's unarchive stops too.
	un, evs, err := l.course.StepUnarchiveDemoted(ctx, step.NewFlow(), courseflow.UnarchiveDemotedInput{InstructorID: inst, RoleChangeWorkflow: "rc-3", Seq: 3})
	require.NoError(t, err)
	require.True(t, un.Stopped)
	require.Empty(t, evs)
	// An older suspension of Ann (seq 4) withdraws nothing.
	b, bevs, err := l.svc.StepWithdrawStudentBatch(ctx, step.NewFlow(), courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended, Seq: 4})
	require.NoError(t, err)
	require.True(t, b.Stopped)
	require.Empty(t, bevs)
	var withdrawn *time.Time
	require.NoError(t, l.DB.Raw(`SELECT withdrawn_at FROM enrollments WHERE student_id = ? AND course_id = ?`, ann, c.ID).Row().Scan(&withdrawn))
	require.Nil(t, withdrawn)
	rec, err = l.course.StepRecordRoleChange(ctx, step.NewFlow(), courseflow.RoleChangeSeqInput{UserID: ann, Seq: 3})
	require.NoError(t, err)
	require.True(t, rec.Stopped)

	// The same change again (a retry, a second pass) and a newer one proceed.
	claimed, err = l.course.StepClaimInstructorArchives(ctx, step.NewFlow(), courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: "rc-6", Demoted: true, Seq: 6})
	require.NoError(t, err)
	require.False(t, claimed.Stopped)
	require.Len(t, claimed.Courses, 1)
	b, _, err = l.svc.StepWithdrawStudentBatch(ctx, step.NewFlow(), courseflow.StudentBatchInput{StudentID: ann, Reason: courseflow.ReasonSuspended, Seq: 5})
	require.NoError(t, err)
	require.False(t, b.Stopped)
	require.Equal(t, 1, b.Done)
	var last int64
	require.NoError(t, l.DB.Raw(`SELECT last_seq FROM role_change_seqs WHERE user_id = ?`, inst).Row().Scan(&last))
	require.Equal(t, int64(6), last)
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
		_, err := l.enroll(ctx, l.student(t, name), c.ID, "k")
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
