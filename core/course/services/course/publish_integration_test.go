//go:build integration

package course_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/outlinecache"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	coursejobs "github.com/AmeerHussainEmumba/SmartCourse/core/course/jobs"
	cataloguesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/catalogue"
	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/coursetest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/auth/authtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
)

// starter records the workflows the service starts; err fails the start.
type starter struct {
	mu      sync.Mutex
	started []startCall
	err     error
}

type startCall struct {
	Name, ID string
	In       any
	Settings eventflow.StartSettings
}

func (s *starter) Start(_ context.Context, name, id string, in any, opts ...eventflow.StartOption) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.started = append(s.started, startCall{name, id, in, eventflow.ResolveStartOptions(opts...)})
	return nil
}

// store is an object store holding keys.
type store map[string]bool

func (s store) PresignUpload(context.Context, string, string, int64, time.Duration) (objectstore.PresignedUpload, error) {
	return objectstore.PresignedUpload{}, nil
}

func (s store) List(_ context.Context, prefix string, fn func([]objectstore.Object) (bool, error)) error {
	var objs []objectstore.Object
	for k := range s {
		if strings.HasPrefix(k, prefix) {
			objs = append(objs, objectstore.Object{Key: k, LastModified: time.Now().Add(-48 * time.Hour)})
		}
	}
	_, err := fn(objs)
	return err
}

func (s store) Delete(_ context.Context, keys []string) error {
	for _, k := range keys {
		delete(s, k)
	}
	return nil
}

func (s store) Stat(_ context.Context, key string) (objectstore.AssetInfo, error) {
	if !s[key] {
		return objectstore.AssetInfo{}, fmt.Errorf("stat %s: %w", key, objectstore.ErrNotFound)
	}
	return objectstore.AssetInfo{Size: 1}, nil
}

type pubEnv struct {
	coursetest.Env
	svc     *coursesvc.Service
	starter *starter
	store   store
}

func setupPublish(t *testing.T) pubEnv {
	env := coursetest.Setup(t)
	st := &starter{}
	objects := store{}
	svc := coursesvc.NewService(env.DB).WithPublishing(coursesvc.Publishing{
		Starter: st, Entries: authtest.Entries(env.RDB), Cache: env.RDB, Store: objects,
	})
	return pubEnv{Env: env, svc: svc, starter: st, store: objects}
}

func flowOf(wf, name string) step.Flow {
	return step.Flow{Key: wf + "/" + name + "/1", WorkflowID: wf, Step: name}
}

// run drives every step of the started run, as the orchestrator would.
func (e pubEnv) run(t *testing.T, call startCall) (publishflow.Promoted, *eventflow.EventInput, error) {
	t.Helper()
	ctx := context.Background()
	in := call.In.(publishflow.Input)
	for _, s := range []struct {
		name string
		fn   func(context.Context, step.Flow, publishflow.Input) error
	}{
		{publishflow.ActivityStart, e.svc.StepStart},
		{publishflow.ActivityValidate, e.svc.StepValidate},
		{publishflow.ActivityVerifyAssets, e.svc.StepVerifyAssets},
		{publishflow.ActivityBuildOutline, e.svc.StepBuildOutline},
	} {
		if err := s.fn(ctx, flowOf(call.ID, s.name), in); err != nil {
			return publishflow.Promoted{}, nil, fmt.Errorf("%s: %w", s.name, err)
		}
	}
	res, ev, err := e.svc.StepPromote(ctx, flowOf(call.ID, publishflow.ActivityPromote), in)
	if err != nil {
		return res, ev, err
	}
	if err := e.svc.StepRefreshCache(ctx, flowOf(call.ID, publishflow.ActivityRefreshCache), cacheInput(in, res)); err != nil {
		return res, ev, fmt.Errorf("%s: %w", publishflow.ActivityRefreshCache, err)
	}
	return res, ev, nil
}

// cacheInput is RefreshCache's input after Promote answered res, as the
// workflow builds it.
func cacheInput(in publishflow.Input, res publishflow.Promoted) publishflow.CacheInput {
	return publishflow.CacheInput{CourseID: in.CourseID, VersionID: in.VersionID, PreviousVersionID: res.PreviousVersionID}
}

func (e pubEnv) last() startCall {
	e.starter.mu.Lock()
	defer e.starter.mu.Unlock()
	return e.starter.started[len(e.starter.started)-1]
}

func TestPublish_FirstPublishGoesLiveAndIsCached(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "First")

	st, err := e.svc.Status(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.StatusNeverPublished, st.Status)

	started, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	call := e.last()
	require.Equal(t, publishflow.WorkflowName, call.Name)
	require.Equal(t, started.WorkflowID, call.ID)
	// No execution timeout (it could close the run between a committed
	// Promote and its hand-off); the deadline to begin Promote is the claim
	// plus publishflow.Timeout.
	require.Zero(t, call.Settings.ExecutionTimeout)
	var claimed time.Time
	require.NoError(t, e.DB.Raw(`SELECT publish_started_at FROM course_versions WHERE workflow_id = ?`, call.ID).Scan(&claimed).Error)
	require.WithinDuration(t, claimed.Add(publishflow.Timeout), call.In.(publishflow.Input).PromoteBy, time.Millisecond)

	// A second click joins the run; edits answer 409 meanwhile.
	again, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	require.True(t, again.AlreadyRunning)
	require.Equal(t, started.WorkflowID, again.WorkflowID)
	_, err = e.svc.AddModule(ctx, owner, c.ID, "x", 0)
	require.ErrorIs(t, err, domain.ErrPublishRunning)
	st, err = e.svc.Status(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.StatusPublishing, st.Status)

	res, ev, err := e.run(t, call)
	require.NoError(t, err)
	require.False(t, res.RemovedLessons)
	require.Equal(t, coursesvc.EventCoursePublished, ev.EventType)

	// Promote again (a retried activity) returns the stored answer.
	_, ev2, err := e.svc.StepPromote(ctx, flowOf(call.ID, publishflow.ActivityPromote), call.In.(publishflow.Input))
	require.NoError(t, err)
	require.Equal(t, ev.EventID, ev2.EventID)

	st, err = e.svc.Status(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.StatusLive, st.Status)
	live, err := e.svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.NotNil(t, live.Live)
	require.Nil(t, live.Draft)
	_, ok, err := outlinecache.Get(ctx, e.RDB, live.Live.Version.ID)
	require.NoError(t, err)
	require.True(t, ok, "RefreshCache wrote the outline under the version's key")

	d, err := cataloguesvc.NewService(e.DB).WithCache(e.RDB).Outline(ctx, c.Slug, cataloguesvc.Viewer{})
	require.NoError(t, err)
	require.Len(t, d.Outline.Modules, 1)
}

// A republish that removes lessons needs confirmation; the counts are given;
// lesson keys carry over; the old live outline key is dropped.
func TestPublish_RepublishRemovingLessonsNeedsConfirmation(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, l := coursetest.Course(t, e.DB, owner.UserID, "Republish")
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	_, _, err = e.run(t, e.last())
	require.NoError(t, err)
	oldLive, err := e.svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	coursetest.Enroll(t, e.DB, c.ID, uuid.New())

	_, err = e.svc.CreateDraft(ctx, owner, c.ID)
	require.NoError(t, err)
	view, err := e.svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	draftLesson := view.Draft.Modules[0].Lessons[0]
	added, err := e.svc.AddLesson(ctx, owner, draftLesson.ModuleID, coursesvc.NewLesson{Title: "New", ContentType: domain.ContentText})
	require.NoError(t, err)
	require.NoError(t, e.svc.DeleteLesson(ctx, owner, draftLesson.ID))

	ch, err := e.svc.Changes(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Len(t, ch.Added, 1)
	require.Equal(t, added.LessonKey, ch.Added[0].LessonKey)
	require.Len(t, ch.Removed, 1)
	require.Equal(t, l.LessonKey, ch.Removed[0].LessonKey)
	require.EqualValues(t, 1, ch.ActiveStudents)

	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, "removals_not_confirmed", ae.Code)
	require.Equal(t, map[string]any{"lessons_removed": 1, "active_students_affected": int64(1)}, ae.Details)

	_, err = e.svc.Publish(ctx, owner, c.ID, true)
	require.NoError(t, err)
	res, _, err := e.run(t, e.last())
	require.NoError(t, err)
	require.True(t, res.RemovedLessons)
	_, ok, err = outlinecache.Get(ctx, e.RDB, oldLive.Live.Version.ID)
	require.NoError(t, err)
	require.False(t, ok, "the old live outline was dropped")
	var versions int64
	require.NoError(t, e.DB.Raw(`SELECT count(*) FROM course_versions WHERE course_id = ?`, c.ID).Scan(&versions).Error)
	require.EqualValues(t, 1, versions, "the old live version is gone")
}

// Validation and asset failures; a failure is released with its step and
// reason and the draft unlocked (the live version is covered by
// TestPublish_ReleaseLeavesTheLiveVersion).
func TestPublish_FailuresAreReleased(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, l := coursetest.Course(t, e.DB, owner.UserID, "Assets")
	key := "courses/" + c.ID.String() + "/assets/" + uuid.NewString() + ".mp4"
	_, err := e.svc.UpdateLesson(ctx, owner, l.ID, coursesvc.LessonChange{AssetKey: &key})
	require.NoError(t, err)

	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	call := e.last()
	in := call.In.(publishflow.Input)
	err = e.svc.StepVerifyAssets(ctx, flowOf(call.ID, publishflow.ActivityVerifyAssets), in)
	var sf *coursesvc.StepFailure
	require.ErrorAs(t, err, &sf)
	require.Contains(t, sf.Reason, "an asset is missing")

	rel := publishflow.ReleaseInput{CourseID: c.ID, VersionID: in.VersionID, WorkflowID: call.ID, Step: publishflow.ActivityVerifyAssets, Reason: sf.Reason}
	res, ev, err := e.svc.StepRelease(ctx, flowOf(call.ID, publishflow.ActivityRelease), rel)
	require.NoError(t, err)
	require.True(t, res.Released)
	require.Equal(t, coursesvc.EventPublishFailed, ev.EventType)
	st, err := e.svc.Status(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.StatusFailed, st.Status)
	require.Equal(t, publishflow.ActivityVerifyAssets, st.Step)
	require.Contains(t, st.Reason, "an asset is missing")

	// A late step of the released run is refused; a second release changes nothing.
	require.Error(t, e.svc.StepStart(ctx, flowOf(call.ID, "late"), in))
	res, ev, err = e.svc.StepRelease(ctx, flowOf("release-"+call.ID, publishflow.ActivityRelease), rel)
	require.NoError(t, err)
	require.False(t, res.Released)
	require.Nil(t, ev)

	// Upload the asset, publish again: it goes live.
	e.store[key] = true
	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	_, _, err = e.run(t, e.last())
	require.NoError(t, err)

	// Validation: a draft without lessons is refused for good.
	empty, _, err := e.svc.Create(ctx, owner.UserID, coursesvc.NewCourse{Title: "Empty", Level: domain.LevelBeginner, CategoryID: coursetest.Engineering})
	require.NoError(t, err)
	_, err = e.svc.Publish(ctx, owner, empty.ID, false)
	require.NoError(t, err)
	_, _, err = e.run(t, e.last())
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "publish_invalid", ae.Code)
	require.Equal(t, 422, ae.HTTPStatus)
}

// Promote re-checks the instructor: a suspended instructor's course does not
// go live, nor does one whose instructor has no authorization entry (signed
// out everywhere).
func TestPublish_PromoteRefusesAnInstructorNoLongerAuthorized(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.TokenWithStatus(t, e.RDB, owner.UserID, "instructor", "suspended")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Suspended")
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	_, _, err = e.run(t, e.last())
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "instructor_not_authorized", ae.Code)
	view, err := e.svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Nil(t, view.Live)

	gone := coursesvc.Caller{UserID: uuid.New()} // no entry at all
	c2, _ := coursetest.Course(t, e.DB, gone.UserID, "No entry")
	_, err = e.svc.Publish(ctx, gone, c2.ID, false)
	require.NoError(t, err)
	_, _, err = e.run(t, e.last())
	ae, ok = apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "instructor_not_authorized", ae.Code)
	view, err = e.svc.View(ctx, gone, c2.ID)
	require.NoError(t, err)
	require.Nil(t, view.Live)
}

// A failed republish is released with its reason and leaves the live version
// as it was.
func TestPublish_ReleaseLeavesTheLiveVersion(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Live stays")
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	_, _, err = e.run(t, e.last())
	require.NoError(t, err)
	before, err := e.svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.NotNil(t, before.Live)

	_, err = e.svc.CreateDraft(ctx, owner, c.ID)
	require.NoError(t, err)
	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	call := e.last()
	in := call.In.(publishflow.Input)
	res, ev, err := e.svc.StepRelease(ctx, flowOf(call.ID, publishflow.ActivityRelease), publishflow.ReleaseInput{
		CourseID: c.ID, VersionID: in.VersionID, WorkflowID: call.ID, Step: publishflow.ActivityValidate, Reason: "the course has no lessons",
	})
	require.NoError(t, err)
	require.True(t, res.Released)
	require.Equal(t, coursesvc.EventPublishFailed, ev.EventType)
	after, err := e.svc.View(ctx, owner, c.ID)
	require.NoError(t, err)
	require.NotNil(t, after.Live)
	require.Equal(t, before.Live.Version.ID, after.Live.Version.ID, "the live version is untouched")
	require.NotNil(t, after.Draft, "the draft stays, unlocked")
	st, err := e.svc.Status(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.StatusFailed, st.Status)
}

// Promote of a course deleted meanwhile is refused as superseded (a 409 the
// workflow does not retry), not answered 503 and retried for ever.
func TestPublish_PromoteOfADeletedCourseIsSuperseded(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Deleted")
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	call := e.last()
	require.NoError(t, e.DB.Exec(`DELETE FROM courses WHERE id = ?`, c.ID).Error)
	_, _, err = e.svc.StepPromote(ctx, flowOf(call.ID, publishflow.ActivityPromote), call.In.(publishflow.Input))
	ae, ok := apperrors.As(err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "publish_superseded", ae.Code)
	require.Equal(t, 409, ae.HTTPStatus)
}

// A second click on a run whose claim is older than publishflow.Timeout (the
// first start never reached Temporal) starts it with the claim's deadline, so
// the run is released at once instead of outliving the release job's cutoff.
// The release job starts the release with RetryFailedRuns, so a release run
// that closed without completing is started again.
func TestPublish_LateRestartKeepsTheClaimDeadlineAndReleaseRetries(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Late")
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	call := e.last()
	old := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
	require.NoError(t, e.DB.Exec(`UPDATE course_versions SET publish_started_at = ? WHERE workflow_id = ?`, old, call.ID).Error)
	again, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	require.True(t, again.AlreadyRunning)
	restart := e.last()
	require.Equal(t, call.ID, restart.ID)
	require.WithinDuration(t, old.Add(publishflow.Timeout), restart.In.(publishflow.Input).PromoteBy, time.Millisecond)
	require.True(t, restart.In.(publishflow.Input).PromoteBy.Before(time.Now()), "the restarted run is past its deadline")

	n := len(e.starter.started)
	require.NoError(t, coursejobs.ReleaseStalePublishes(e.svc, e.starter, "@every 1m").Run(ctx))
	require.Len(t, e.starter.started, n+1)
	rel := e.last()
	require.Equal(t, publishflow.ReleaseWorkflowName, rel.Name)
	require.Equal(t, publishflow.ReleaseWorkflowID(call.ID), rel.ID)
	require.True(t, rel.Settings.RetryFailed, "a release run that closed without completing is started again")
}

// A failed start drops the claim and answers 503; a stale lock is listed for
// the release job.
func TestPublish_StartFailureAndStaleLocks(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Start")
	e.starter.err = errors.New("temporal down")
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	ae, ok := apperrors.As(err)
	require.True(t, ok)
	require.Equal(t, 503, ae.HTTPStatus)
	st, err := e.svc.Status(ctx, owner, c.ID)
	require.NoError(t, err)
	require.Equal(t, coursesvc.StatusNeverPublished, st.Status, "the claim was dropped")

	e.starter.err = nil
	started, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	stale, err := e.svc.StalePublishes(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, stale)
	require.NoError(t, e.DB.Exec(`UPDATE course_versions SET publish_started_at = now() - interval '1 hour' WHERE course_id = ?`, c.ID).Error)
	stale, err = e.svc.StalePublishes(ctx, 10)
	require.NoError(t, err)
	require.Len(t, stale, 1)
	require.Equal(t, started.WorkflowID, stale[0].WorkflowID)

	_, err = e.svc.Publish(ctx, coursesvc.Caller{UserID: uuid.New()}, c.ID, false)
	require.ErrorIs(t, err, domain.ErrCourseNotFound)
	require.NoError(t, e.DB.Exec(`UPDATE courses SET archived_at = now() WHERE id = ?`, c.ID).Error)
	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.ErrorIs(t, err, domain.ErrCourseArchived)
}

// The cache is written only after Promote: BuildOutline and Release write
// nothing, Promote does not touch the cache Redis, and RefreshCache writes the live
// version's key from Postgres (over any value already there) and drops the
// replaced version's key. A retried RefreshCache writes the same value. A
// second click starts the stored run again (it may never have started).
func TestPublish_CacheIsWrittenOnlyByRefreshCache(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Cache")
	cached := func(id uuid.UUID) bool {
		_, ok, err := outlinecache.Get(ctx, e.RDB, id)
		require.NoError(t, err)
		return ok
	}

	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	first := e.last()
	in := first.In.(publishflow.Input)
	require.NoError(t, e.svc.StepBuildOutline(ctx, flowOf(first.ID, publishflow.ActivityBuildOutline), in))
	require.False(t, cached(in.VersionID), "BuildOutline writes no draft key")
	_, _, err = e.svc.StepRelease(ctx, flowOf(first.ID, publishflow.ActivityRelease),
		publishflow.ReleaseInput{CourseID: c.ID, VersionID: in.VersionID, WorkflowID: first.ID, Step: "x", Reason: "y"})
	require.NoError(t, err)

	// A value already under the key (left by older code) is overwritten.
	require.NoError(t, outlinecache.Put(ctx, e.RDB, in.VersionID, []domain.OutlineModule{{Module: domain.Module{Title: "STALE"}}}))
	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	call := e.last()
	before := len(e.starter.started)
	again, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	require.True(t, again.AlreadyRunning)
	require.Len(t, e.starter.started, before+1, "the second click started the stored run again")
	require.Equal(t, call, e.last(), "same run, same input (deadline from the claim), same options")
	for _, name := range []string{publishflow.ActivityStart, publishflow.ActivityValidate} {
		fn := map[string]func(context.Context, step.Flow, publishflow.Input) error{publishflow.ActivityStart: e.svc.StepStart, publishflow.ActivityValidate: e.svc.StepValidate}[name]
		require.NoError(t, fn(ctx, flowOf(call.ID, name), in))
	}
	res, _, err := e.svc.StepPromote(ctx, flowOf(call.ID, publishflow.ActivityPromote), in)
	require.NoError(t, err)
	require.Nil(t, res.PreviousVersionID, "a first publish replaced no version")
	mods, ok, err := outlinecache.Get(ctx, e.RDB, in.VersionID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "STALE", mods[0].Title, "Promote does not touch the cache Redis")
	for range 2 { // the second call is a retry
		require.NoError(t, e.svc.StepRefreshCache(ctx, flowOf(call.ID, publishflow.ActivityRefreshCache), cacheInput(in, res)))
		mods, ok, err = outlinecache.Get(ctx, e.RDB, in.VersionID)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "Module 1", mods[0].Title, "RefreshCache wrote the live outline from Postgres")
	}

	// A republish: Promote names the version it replaced, RefreshCache drops
	// that version's key and writes the new one.
	_, err = e.svc.CreateDraft(ctx, owner, c.ID)
	require.NoError(t, err)
	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	second := e.last()
	res2, _, err := e.run(t, second)
	require.NoError(t, err)
	require.NotNil(t, res2.PreviousVersionID)
	require.Equal(t, in.VersionID, *res2.PreviousVersionID)
	require.False(t, cached(in.VersionID), "the replaced version's key was dropped")
	require.True(t, cached(second.In.(publishflow.Input).VersionID))
}

// A late RefreshCache of a superseded run changes nothing: run 1 promoted
// version 1 and its RefreshCache was delayed; run 2 then promoted version 2
// and refreshed the cache. Run 1's RefreshCache arrives and neither writes
// version 1's key nor drops anything. The same holds once the course has no
// live version (deleted).
func TestPublish_LateRefreshCacheOfASupersededRunChangesNothing(t *testing.T) {
	e := setupPublish(t)
	ctx := context.Background()
	owner := coursesvc.Caller{UserID: uuid.New()}
	authtest.Token(t, e.RDB, owner.UserID, "instructor")
	c, _ := coursetest.Course(t, e.DB, owner.UserID, "Late Cache")
	cached := func(id uuid.UUID) bool {
		_, ok, err := outlinecache.Get(ctx, e.RDB, id)
		require.NoError(t, err)
		return ok
	}

	// Run 1: every step up to Promote; its RefreshCache is held back.
	_, err := e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	run1 := e.last()
	in1 := run1.In.(publishflow.Input)
	for _, s := range []struct {
		name string
		fn   func(context.Context, step.Flow, publishflow.Input) error
	}{
		{publishflow.ActivityStart, e.svc.StepStart},
		{publishflow.ActivityValidate, e.svc.StepValidate},
		{publishflow.ActivityVerifyAssets, e.svc.StepVerifyAssets},
		{publishflow.ActivityBuildOutline, e.svc.StepBuildOutline},
	} {
		require.NoError(t, s.fn(ctx, flowOf(run1.ID, s.name), in1))
	}
	res1, _, err := e.svc.StepPromote(ctx, flowOf(run1.ID, publishflow.ActivityPromote), in1)
	require.NoError(t, err)

	// Run 2 publishes version 2 completely.
	_, err = e.svc.CreateDraft(ctx, owner, c.ID)
	require.NoError(t, err)
	_, err = e.svc.Publish(ctx, owner, c.ID, false)
	require.NoError(t, err)
	run2 := e.last()
	v2 := run2.In.(publishflow.Input).VersionID
	_, _, err = e.run(t, run2)
	require.NoError(t, err)
	want, ok, err := outlinecache.Get(ctx, e.RDB, v2)
	require.NoError(t, err)
	require.True(t, ok)

	// Run 1's late RefreshCache: version 1 is no longer live.
	require.NoError(t, e.svc.StepRefreshCache(ctx, flowOf(run1.ID, publishflow.ActivityRefreshCache), cacheInput(in1, res1)))
	require.False(t, cached(in1.VersionID), "the superseded version's key was not written")
	got, ok, err := outlinecache.Get(ctx, e.RDB, v2)
	require.NoError(t, err)
	require.True(t, ok, "the live version's key was not dropped")
	require.Equal(t, want, got)
	// Even a late step that names the live version as the one it replaced
	// drops nothing while its own version is not live.
	late := publishflow.CacheInput{CourseID: c.ID, VersionID: in1.VersionID, PreviousVersionID: &v2}
	require.NoError(t, e.svc.StepRefreshCache(ctx, flowOf(run1.ID, "late"), late))
	require.True(t, cached(v2))

	// No live version at all (the course was deleted): nothing to do.
	require.NoError(t, e.DB.Exec(`DELETE FROM courses WHERE id = ?`, c.ID).Error)
	require.NoError(t, outlinecache.Drop(ctx, e.RDB, v2))
	require.NoError(t, e.svc.StepRefreshCache(ctx, flowOf(run2.ID, publishflow.ActivityRefreshCache), publishflow.CacheInput{CourseID: c.ID, VersionID: v2}))
	require.False(t, cached(v2))
}
