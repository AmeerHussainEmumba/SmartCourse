//go:build integration

// What this file checks: every authoring flow, publish step and lifecycle step
// survives a database error at each of its database calls. The service runs on
// a pool (coursetest.Faulty) that fails one chosen call, and Sweep fails call
// 1, then call 2, and so on until the flow gets through. Each faulted run must
// return an error (a 503 for the request paths, or the error itself for a
// workflow step to retry) and, for a flow that is one transaction, leave the
// course schema exactly as it was: no half-applied change survives an error.
package course_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// lcRunner records the lifecycle runs the service starts (nothing runs);
// Lookup answers what a test put in looks (not found otherwise), or lookErr.
type lcRunner struct {
	started []startCall
	err     error
	looks   map[string]eventflow.FlowStatus
	lookErr error
}

func (r *lcRunner) Start(_ context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	if r.err != nil {
		return r.err
	}
	r.started = append(r.started, startCall{Name: name, ID: id, In: in, Settings: eventflow.ResolveStartOptions(opts...)})
	return nil
}

func (r *lcRunner) Lookup(_ context.Context, id string) (eventflow.FlowStatus, error) {
	if r.lookErr != nil {
		return eventflow.FlowStatus{}, r.lookErr
	}
	if st, ok := r.looks[id]; ok {
		return st, nil
	}
	return eventflow.FlowStatus{State: eventflow.FlowNotFound}, nil
}

// errOf drops a call's first result.
func errOf[T any](_ T, err error) error { return err }

func (r *lcRunner) last() startCall { return r.started[len(r.started)-1] }

type faultEnv struct {
	coursetest.Env
	healthy *coursesvc.Service // on a plain pool: fixtures
	faulty  *coursesvc.Service // on the faulting pool: the flow under test
	faults  *coursetest.Faults
	starter *starter
	objects store
	runner  *lcRunner
}

func setupFaults(t *testing.T) faultEnv {
	env := coursetest.Setup(t)
	fdb, f := coursetest.Faulty(t, env.DB)
	st, objects, r := &starter{}, store{}, &lcRunner{}
	pub := coursesvc.Publishing{Starter: st, Entries: authtest.Entries(env.RDB), Cache: env.RDB, Store: objects, Lifecycle: r}
	return faultEnv{
		Env: env, healthy: coursesvc.NewService(env.DB).WithPublishing(pub), faulty: coursesvc.NewService(fdb).WithPublishing(pub),
		faults: f, starter: st, objects: objects, runner: r,
	}
}

func requireUnavailable(t *testing.T, err error) {
	t.Helper()
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, 503, ae.HTTPStatus, "%v", err)
}

func (e faultEnv) snapshot(t *testing.T) string {
	return coursetest.Snapshot(t, e.DB, "courses", "course_versions", "modules", "lessons", "course_prerequisites", "enrollments", "flow_results", "role_change_seqs")
}

// sweep fails each database call of op in turn. Every faulted run must fail
// (an AppError must be a 503 unless its code is allowed) and, when atomic,
// leave the schema unchanged. The last run must succeed. It returns how many
// calls were faulted.
func (e faultEnv) sweep(t *testing.T, atomic bool, op func() error, allowed ...string) int {
	t.Helper()
	before := e.snapshot(t)
	n, err := e.faults.Sweep(t, op, func(n int, err error) {
		require.Error(t, err, "call %d failed but the flow reported success", n)
		if ae, ok := apperrors.As(err); ok && ae.HTTPStatus != 503 {
			require.Contains(t, allowed, ae.Code, "call %d: %v", n, err)
		}
		if atomic {
			require.Equal(t, before, e.snapshot(t), "call %d: the failed transaction left changes behind", n)
		}
	})
	require.NoError(t, err, "the unfaulted run")
	require.Positive(t, n)
	return n
}

// owner signs up an active instructor and returns their caller.
func (e faultEnv) owner(t *testing.T) coursesvc.Caller {
	id := uuid.New()
	authtest.Token(t, e.RDB, id, "instructor")
	return coursesvc.Caller{UserID: id}
}

// published makes a live course (with a second module) that has a new draft.
func (e faultEnv) published(t *testing.T, owner coursesvc.Caller, title string) (domain.Course, coursesvc.OwnerView) {
	ctx := context.Background()
	c, _ := coursetest.Course(t, e.DB, owner.UserID, title)
	_, err := e.healthy.AddModule(ctx, owner, c.ID, "Module 2", 1)
	require.NoError(t, err)
	coursetest.GoLive(t, e.DB, c.ID)
	_, err = e.healthy.CreateDraft(ctx, owner, c.ID)
	require.NoError(t, err)
	v, err := e.healthy.View(ctx, owner, c.ID)
	require.NoError(t, err)
	return c, v
}

func TestDatabaseFaults_Authoring(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	owner := e.owner(t)

	t.Run("create", func(t *testing.T) {
		// The post-commit reads can fail after the course is saved: not atomic.
		e.sweep(t, false, func() error {
			_, _, err := e.faulty.Create(ctx, owner.UserID, coursesvc.NewCourse{Title: "Faults", Level: domain.LevelBeginner, CategoryID: coursetest.Engineering})
			return err
		})
	})

	c, view := e.published(t, owner, "Faulted Course")
	draft := view.Draft
	m1, m2 := draft.Modules[0], draft.Modules[1]
	lesson := m1.Lessons[0]
	prereq, _ := coursetest.Course(t, e.DB, uuid.New(), "Prerequisite")
	coursetest.GoLive(t, e.DB, prereq.ID)
	student := uuid.New()
	coursetest.Name(t, e.DB, student, "Student")
	coursetest.Enroll(t, e.DB, c.ID, student)

	limit := 10
	steps := []struct {
		name   string
		atomic bool
		op     func() error
		allow  []string
	}{
		{"update settings", false, func() error {
			_, err := e.faulty.UpdateSettings(ctx, owner, c.ID, coursesvc.Settings{CategoryID: coursetest.Medical, EnrollmentLimit: &limit})
			return err
		}, []string{"not_found"}},
		{"view", true, func() error { _, err := e.faulty.View(ctx, owner, c.ID); return err }, nil},
		{"update draft", false, func() error {
			_, err := e.faulty.UpdateDraft(ctx, owner, c.ID, coursesvc.DraftMeta{Title: "Renamed", Level: domain.LevelAdvanced})
			return err
		}, nil},
		{"add module first", true, func() error {
			m, err := e.faulty.AddModule(ctx, owner, c.ID, "Intro", -5)
			if err == nil && m.Position != 0 {
				t.Errorf("a negative position puts the module first, got %d", m.Position)
			}
			return err
		}, nil},
		{"move module up", true, func() error {
			_, err := e.faulty.UpdateModule(ctx, owner, m2.ID, coursesvc.ModuleChange{Title: strp("Module 2b"), Position: intp(0)})
			return err
		}, nil},
		{"move module down", true, func() error {
			_, err := e.faulty.UpdateModule(ctx, owner, m2.ID, coursesvc.ModuleChange{Position: intp(99)})
			return err
		}, nil},
		{"add lesson with asset", true, func() error {
			key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".pdf"
			_, err := e.faulty.AddLesson(ctx, owner, m2.ID, coursesvc.NewLesson{Title: "Slides", ContentType: domain.ContentPDF, AssetKey: &key, Position: 0})
			return err
		}, nil},
		{"update lesson and move it to another module", true, func() error {
			ct := domain.ContentLink
			_, err := e.faulty.UpdateLesson(ctx, owner, lesson.ID, coursesvc.LessonChange{
				Title: strp("Moved"), ContentType: &ct, Content: rawp(`{"url":"https://example.com"}`), ModuleID: &m2.ID, Position: intp(0),
			})
			return err
		}, nil},
		{"move lesson within its module", true, func() error {
			_, err := e.faulty.UpdateLesson(ctx, owner, lesson.ID, coursesvc.LessonChange{Position: intp(5), ClearAsset: true})
			return err
		}, nil},
		{"add prerequisite", true, func() error { return e.faulty.AddPrerequisite(ctx, owner, c.ID, prereq.ID) }, nil},
		{"remove prerequisite", true, func() error { return e.faulty.RemovePrerequisite(ctx, owner, c.ID, prereq.ID) }, nil},
		{"students", true, func() error {
			_, err := e.faulty.Students(ctx, owner, c.ID, &coursesvc.StudentCursor{EnrolledAt: time.Now().Add(time.Hour), ID: uuid.Max}, 10)
			return err
		}, nil},
		{"upload url", true, func() error {
			_, err := e.faulty.CreateUploadURL(ctx, e.objects, owner, coursesvc.UploadRequest{CourseID: c.ID, FileName: "a.pdf", ContentType: "application/pdf", SizeBytes: 10})
			return err
		}, []string{"no_draft"}},
		{"set enrollment closed", false, func() error {
			_, err := e.faulty.SetEnrollmentOpen(ctx, owner, c.ID, false)
			return err
		}, nil},
		{"delete lesson", true, func() error { return e.faulty.DeleteLesson(ctx, owner, lesson.ID) }, nil},
		{"changes with a removed lesson", true, func() error {
			ch, err := e.faulty.Changes(ctx, owner, c.ID)
			if err == nil && (len(ch.Removed) != 1 || ch.ActiveStudents != 1) {
				t.Errorf("changes = %+v, want one removed lesson and one student", ch)
			}
			return err
		}, nil},
		{"delete module", true, func() error { return e.faulty.DeleteModule(ctx, owner, m1.ID) }, nil},
		{"publish status", true, func() error { _, err := e.faulty.Status(ctx, owner, c.ID); return err }, nil},
	}
	for _, s := range steps {
		t.Run(s.name, func(t *testing.T) { e.sweep(t, s.atomic, s.op, s.allow...) })
	}

	t.Run("create draft", func(t *testing.T) {
		other := e.owner(t)
		live, _ := coursetest.Course(t, e.DB, other.UserID, "Live Only")
		coursetest.GoLive(t, e.DB, live.ID)
		// A run that failed after its commit (the outline read) left a draft:
		// each run starts without one.
		e.sweep(t, false, func() error {
			require.NoError(t, e.DB.Exec(`DELETE FROM course_versions WHERE course_id = ? AND slot = 'draft'`, live.ID).Error)
			_, err := e.faulty.CreateDraft(ctx, other, live.ID)
			return err
		})
	})
}

func TestDatabaseFaults_PublishSteps(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	owner := e.owner(t)
	c, view := e.published(t, owner, "Republished")
	key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".png"
	_, err := e.healthy.UpdateLesson(ctx, owner, view.Draft.Modules[0].Lessons[0].ID, coursesvc.LessonChange{AssetKey: &key})
	require.NoError(t, err)
	e.objects[key] = true
	coursetest.Enroll(t, e.DB, c.ID, uuid.New())

	t.Run("publish", func(t *testing.T) {
		e.sweep(t, true, func() error {
			// The last, unfaulted run's claim is kept for the steps below.
			_, err := e.faulty.Publish(ctx, owner, c.ID, true)
			return err
		})
	})
	call := e.starter.started[len(e.starter.started)-1]
	in := call.In.(publishflow.Input)

	for _, s := range []struct {
		name string
		fn   func(context.Context, step.Flow, publishflow.Input) error
	}{
		{publishflow.ActivityStart, e.faulty.StepStart},
		{publishflow.ActivityValidate, e.faulty.StepValidate},
		{publishflow.ActivityVerifyAssets, e.faulty.StepVerifyAssets},
		{publishflow.ActivityBuildOutline, e.faulty.StepBuildOutline},
	} {
		t.Run(s.name, func(t *testing.T) {
			e.sweep(t, true, func() error { return s.fn(ctx, flowOf(call.ID, s.name), in) })
		})
	}
	t.Run("promote over a live version", func(t *testing.T) {
		// Every fault fails the step and changes nothing. Promote makes no
		// call after its commit (the cache is RefreshCache's step), so no
		// faulted run may succeed.
		before := e.snapshot(t)
		committed := false
		n, err := e.faults.Sweep(t, func() error {
			res, ev, err := e.faulty.StepPromote(ctx, flowOf(call.ID, publishflow.ActivityPromote), in)
			if err == nil {
				require.False(t, res.RemovedLessons, "the draft kept every live lesson")
				require.Equal(t, coursesvc.EventCoursePublished, ev.EventType)
			}
			return err
		}, func(n int, err error) {
			if err == nil {
				committed = true
				return
			}
			require.False(t, committed, "call %d failed the step after it had committed", n)
			requireUnavailable(t, err)
			require.Equal(t, before, e.snapshot(t), "call %d left changes behind", n)
		})
		require.NoError(t, err)
		require.Positive(t, n)
		require.False(t, committed, "a faulted Promote reported success")
		st, err := e.healthy.Status(ctx, owner, c.ID)
		require.NoError(t, err)
		require.Equal(t, coursesvc.StatusLive, st.Status)
	})
	t.Run("refresh cache", func(t *testing.T) {
		// A fault fails the step (retried) and changes nothing in Postgres.
		e.sweep(t, true, func() error {
			return e.faulty.StepRefreshCache(ctx, flowOf(call.ID, publishflow.ActivityRefreshCache), publishflow.CacheInput{CourseID: c.ID, VersionID: in.VersionID})
		})
	})

	t.Run("release", func(t *testing.T) {
		_, err := e.healthy.CreateDraft(ctx, owner, c.ID)
		require.NoError(t, err)
		_, err = e.healthy.Publish(ctx, owner, c.ID, false)
		require.NoError(t, err)
		rc := e.starter.started[len(e.starter.started)-1]
		rin := rc.In.(publishflow.Input)
		e.sweep(t, true, func() error {
			_, _, err := e.faulty.StepRelease(ctx, flowOf(rc.ID, publishflow.ActivityRelease), publishflow.ReleaseInput{
				CourseID: c.ID, VersionID: rin.VersionID, WorkflowID: rc.ID, Step: publishflow.ActivityValidate, Reason: "no lessons",
			})
			return err
		})
		st, err := e.healthy.Status(ctx, owner, c.ID)
		require.NoError(t, err)
		require.Equal(t, coursesvc.StatusFailed, st.Status)
	})

	t.Run("stale publishes", func(t *testing.T) {
		e.sweep(t, true, func() error { _, err := e.faulty.StalePublishes(ctx, 10); return err })
	})
}

func TestDatabaseFaults_Lifecycle(t *testing.T) {
	e := setupFaults(t)
	ctx := context.Background()
	owner := e.owner(t)
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Archived Later")
	coursetest.GoLive(t, e.DB, c.ID)

	t.Run("archive request", func(t *testing.T) {
		e.sweep(t, true, func() error { _, err := e.faulty.Archive(ctx, owner, c.ID); return err })
	})
	wf := e.runner.last().ID
	flow := func(name string) step.Flow { return step.Flow{Key: wf + "/" + name, WorkflowID: wf, Step: name} }
	t.Run("archive step", func(t *testing.T) {
		e.sweep(t, true, func() error {
			_, _, err := e.faulty.StepArchive(ctx, flow(courseflow.ActivityArchiveCourse), courseflow.LifecycleInput{CourseID: c.ID})
			return err
		})
	})
	t.Run("end lifecycle", func(t *testing.T) {
		e.sweep(t, true, func() error {
			return e.faulty.StepEndLifecycle(ctx, flow(courseflow.ActivityEndLifecycle), courseflow.CourseInput{CourseID: c.ID})
		})
	})
	t.Run("unarchive request", func(t *testing.T) {
		e.sweep(t, true, func() error { _, err := e.faulty.Unarchive(ctx, owner, c.ID); return err })
	})
	t.Run("unarchive step", func(t *testing.T) {
		id := courseflow.UnarchiveWorkflowID(c.ID, time.Now())
		e.sweep(t, true, func() error {
			_, err := e.faulty.StepUnarchive(ctx, step.Flow{Key: id + "/u", WorkflowID: id, Step: courseflow.ActivityUnarchiveCourse}, courseflow.CourseInput{CourseID: c.ID})
			return err
		})
	})

	t.Run("delete request", func(t *testing.T) {
		e.sweep(t, true, func() error { _, err := e.faulty.Delete(ctx, owner, c.ID); return err })
	})
	dwf := e.runner.last().ID
	dflow := func(name string) step.Flow { return step.Flow{Key: dwf + "/" + name, WorkflowID: dwf, Step: name} }
	t.Run("delete's archive step", func(t *testing.T) {
		e.sweep(t, true, func() error {
			_, _, err := e.faulty.StepArchive(ctx, dflow(courseflow.ActivityArchiveCourse), courseflow.LifecycleInput{CourseID: c.ID, Delete: true})
			return err
		})
	})
	t.Run("delete course step", func(t *testing.T) {
		e.sweep(t, true, func() error {
			_, err := e.faulty.StepDeleteCourse(ctx, dflow(courseflow.ActivityDeleteCourse), courseflow.CourseInput{CourseID: c.ID})
			return err
		})
	})

	t.Run("stale lifecycles", func(t *testing.T) {
		e.sweep(t, true, func() error { _, err := e.faulty.StaleLifecycles(ctx, time.Hour, 10); return err })
	})
	t.Run("clean unused files", func(t *testing.T) {
		key := "courses/" + uuid.NewString() + "/assets/" + uuid.NewString() + ".png"
		e.objects[key] = true
		// The files are deleted inside each course's transaction (under its
		// locks), so a faulted run whose commit fails may already have deleted
		// the unused file; what matters is that it is gone at the end.
		e.sweep(t, true, func() error {
			_, err := e.faulty.CleanUnusedFiles(ctx, time.Hour)
			return err
		})
		require.False(t, e.objects[key], "the unused file is deleted")
	})

	// The role change's course steps (flow 3, DR-036).
	inst := uuid.New()
	authtest.TokenWithStatus(t, e.RDB, inst, "instructor", "suspended")
	live, _ := coursetest.Course(t, e.DB, inst, "Suspended Instructor")
	coursetest.GoLive(t, e.DB, live.ID)
	rc := "role-change-" + uuid.NewString()
	t.Run("claim instructor archives", func(t *testing.T) {
		e.sweep(t, true, func() error {
			out, err := e.faulty.StepClaimInstructorArchives(ctx, step.Flow{Key: rc + "/claim", WorkflowID: rc, Step: courseflow.ActivityClaimInstructorArchives},
				courseflow.ClaimArchivesInput{InstructorID: inst, RoleChangeWorkflow: rc, Seq: 1})
			if err == nil && len(out.Courses) != 1 {
				t.Errorf("claimed %+v, want the live course", out)
			}
			return err
		})
	})

	promoted := uuid.New()
	authtest.Token(t, e.RDB, promoted, "instructor")
	demoted, _ := coursetest.Course(t, e.DB, promoted, "Demoted Course")
	coursetest.GoLive(t, e.DB, demoted.ID)
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now(), archive_cause = 'demoted' WHERE id = ?`, demoted.ID).Error)
	t.Run("unarchive demoted", func(t *testing.T) {
		e.sweep(t, true, func() error {
			out, evs, err := e.faulty.StepUnarchiveDemoted(ctx, step.Flow{Key: rc + "/unarchive", WorkflowID: rc, Step: courseflow.ActivityUnarchiveDemoted},
				courseflow.UnarchiveDemotedInput{InstructorID: promoted, RoleChangeWorkflow: rc, Seq: 2})
			if err == nil && (out.Done != 1 || len(evs) != 1) {
				t.Errorf("unarchived %+v (%d events), want one", out, len(evs))
			}
			return err
		})
	})
	t.Run("record role change", func(t *testing.T) {
		e.sweep(t, true, func() error {
			_, err := e.faulty.StepRecordRoleChange(ctx, step.Flow{Key: rc + "/record", WorkflowID: rc, Step: courseflow.ActivityRecordRoleChange},
				courseflow.RoleChangeSeqInput{UserID: uuid.New(), Seq: 3})
			return err
		})
	})
}
