package activities_test

import (
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	coursewf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/course"
	publishwf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/publish"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// runPublish runs a publish workflow in Temporal's test environment with the
// real activities, registered by the contract's names as the worker does,
// calling the fake course service over HTTP. Handed-off events are collected.
func runPublish(t *testing.T, answers map[string]answer, wf any, in any) (*fakeCourse, *testsuite.TestWorkflowEnvironment, *[]eventflow.EventInput) {
	t.Helper()
	f, c := newFakeCourseClient(t, answers)
	return runPublishWith(t, f, c, wf, in)
}

func runPublishWith(t *testing.T, f *fakeCourse, c *internalapi.Client, wf any, in any, setup ...func(*testsuite.TestWorkflowEnvironment)) (*fakeCourse, *testsuite.TestWorkflowEnvironment, *[]eventflow.EventInput) {
	t.Helper()
	a := activities.NewPublish(c)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(publishflow.ActivityStart, a.Start)
	reg(publishflow.ActivityValidate, a.Validate)
	reg(publishflow.ActivityVerifyAssets, a.VerifyAssets)
	reg(publishflow.ActivityBuildOutline, a.BuildOutline)
	reg(publishflow.ActivityPromote, a.Promote)
	reg(publishflow.ActivityRefreshCache, a.RefreshCache)
	reg(publishflow.ActivityRelease, a.Release)
	coursewf.RegisterRecheck(env)
	reg(courseflow.ActivityRecheck, activities.NewCourse(c).Recheck)
	// Publish activities of separate child workflows can run at once: the
	// slice is appended under the fake's lock (onCall reads it).
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	env.RegisterActivityWithOptions(func(e eventflow.EventInput) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.published = append(f.published, e)
		return nil
	}, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	for _, fn := range setup {
		fn(env)
	}
	env.ExecuteWorkflow(wf, in)
	return f, env, &f.published
}

func publishInput() publishflow.Input {
	return publishflow.Input{CourseID: uuid.New(), VersionID: uuid.New()}
}

func outcome(t *testing.T, result any, typ string) string {
	t.Helper()
	ev := eventflow.EventInput{EventID: uuid.New(), EventType: typ, AggregateType: "course", AggregateID: uuid.New(), SchemaVersion: 1, Payload: json.RawMessage(`{}`), Seq: 1}
	o, err := eventflow.NewOutcome(result, &ev)
	require.NoError(t, err)
	b, _ := json.Marshal(o)
	return string(b)
}

// Every step is called once, in order (VerifyAssets and BuildOutline side by
// side, then RefreshCache beside the recheck after Promote), each under its
// own activity identity; course_published is handed off. RefreshCache gets
// the promoted version and the version it replaced.
func TestPublishWorkflow_HappyPath(t *testing.T) {
	in := publishInput()
	prev := uuid.New()
	f, env, published := runPublish(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{RemovedLessons: true, PreviousVersionID: &prev}, "course.course_published")},
	}, publishwf.PublishCourseWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	var res publishflow.Promoted
	require.NoError(t, env.GetWorkflowResult(&res))
	require.True(t, res.RemovedLessons)
	got := f.paths()
	require.Equal(t, []string{publishflow.PathStart, publishflow.PathValidate}, got[:2])
	require.ElementsMatch(t, []string{publishflow.PathVerifyAssets, publishflow.PathBuildOutline}, got[2:4])
	require.Equal(t, publishflow.PathPromote, got[4])
	require.ElementsMatch(t, []string{publishflow.PathRefreshCache, courseflow.PathRecheck}, got[5:], "lessons were removed: the recheck ran")
	require.Len(t, got, 7)
	for _, c := range f.calls {
		if c.Path == publishflow.PathRefreshCache {
			var ci publishflow.CacheInput
			require.NoError(t, json.Unmarshal(c.Body, &ci))
			require.Equal(t, publishflow.CacheInput{CourseID: in.CourseID, VersionID: in.VersionID, PreviousVersionID: &prev}, ci)
		}
	}
	seen := map[string]bool{}
	for _, c := range f.calls {
		require.True(t, c.Identity.Valid(), c.Path)
		require.False(t, seen[c.Identity.Key()], "two activities shared an identity")
		seen[c.Identity.Key()] = true
	}
	require.Len(t, *published, 1)
	require.Equal(t, "course.course_published", (*published)[0].EventType)
}

// A rejected Validate is not retried; Release records the step and the
// service's reason, and publish_failed is handed off.
func TestPublishWorkflow_ValidationFailureIsReleasedWithItsReason(t *testing.T) {
	in := publishInput()
	f, env, published := runPublish(t, map[string]answer{
		publishflow.PathValidate: {422, `{"code":"publish_invalid","message":"the course has no lessons"}`},
		publishflow.PathRelease:  {200, outcome(t, publishflow.Released{Released: true}, "course.publish_failed")},
	}, publishwf.PublishCourseWorkflow, in)
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{publishflow.PathStart, publishflow.PathValidate, publishflow.PathRelease}, f.paths())
	var rel publishflow.ReleaseInput
	require.NoError(t, json.Unmarshal(f.calls[2].Body, &rel))
	require.Equal(t, publishflow.ActivityValidate, rel.Step)
	require.Equal(t, "the course has no lessons", rel.Reason)
	require.Equal(t, in.VersionID, rel.VersionID)
	require.NotEmpty(t, rel.WorkflowID)
	require.Len(t, *published, 1)
	require.Equal(t, "course.publish_failed", (*published)[0].EventType)
}

// A missing asset (422 step_failed) is retried, then released with its
// reason; BuildOutline beside it does not stop the release, and Promote never
// runs.
func TestPublishWorkflow_MissingAssetIsRetriedThenReleased(t *testing.T) {
	f, env, _ := runPublish(t, map[string]answer{
		publishflow.PathVerifyAssets: {422, `{"code":"step_failed","message":"an asset is missing: courses/x/assets/y.mp4","details":{"failure_type":"PublishFailure"}}`},
		publishflow.PathRelease:      {200, outcome(t, publishflow.Released{Released: true}, "course.publish_failed")},
	}, publishwf.PublishCourseWorkflow, publishInput())
	require.Error(t, env.GetWorkflowError())
	n := 0
	for _, p := range f.paths() {
		if p == publishflow.PathVerifyAssets {
			n++
		}
		require.NotEqual(t, publishflow.PathPromote, p)
	}
	require.Equal(t, 5, n, "VerifyAssets is tried five times")
	last := f.calls[len(f.calls)-1]
	require.Equal(t, publishflow.PathRelease, last.Path)
	var rel publishflow.ReleaseInput
	require.NoError(t, json.Unmarshal(last.Body, &rel))
	require.Equal(t, publishflow.ActivityVerifyAssets, rel.Step)
	require.Contains(t, rel.Reason, "an asset is missing")
}

// A Promote refused because the run no longer owns the draft is not retried;
// the Release that follows changes nothing (Released false, no event).
func TestPublishWorkflow_SupersededPromoteReleasesNothing(t *testing.T) {
	f, env, published := runPublish(t, map[string]answer{
		publishflow.PathPromote: {409, `{"code":"publish_superseded","message":"This publish run no longer owns the draft."}`},
		publishflow.PathRelease: {200, `{"Result":{"released":false}}`},
	}, publishwf.PublishCourseWorkflow, publishInput())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, publishflow.PathRelease, f.paths()[len(f.paths())-1])
	require.Empty(t, *published)
}

// A server error is retried until the step answers.
func TestPublishWorkflow_ServerErrorsAreRetried(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{})
	f.fail5xx = map[string]int{publishflow.PathStart: 2}
	f2, env, _ := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput())
	require.NoError(t, env.GetWorkflowError())
	n := 0
	for _, p := range f2.paths() {
		if p == publishflow.PathStart {
			n++
		}
	}
	require.Equal(t, 3, n)
}

// The release workflow of a vanished run: Release, then publish_failed.
func TestReleasePublishWorkflow(t *testing.T) {
	in := publishflow.ReleaseInput{CourseID: uuid.New(), VersionID: uuid.New(), WorkflowID: "publish-x", Step: "timeout", Reason: "the publish did not finish in time"}
	f, env, published := runPublish(t, map[string]answer{
		publishflow.PathRelease: {200, outcome(t, publishflow.Released{Released: true}, "course.publish_failed")},
	}, publishwf.ReleasePublishWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	var res publishflow.Released
	require.NoError(t, env.GetWorkflowResult(&res))
	require.True(t, res.Released)
	require.Equal(t, []string{publishflow.PathRelease}, f.paths())
	require.Len(t, *published, 1)
}

func TestReason_NeverLeaksAnInternalError(t *testing.T) {
	require.Equal(t, "an internal error", publishwf.Reason(errors.New("pq: password authentication failed")))
}

// Promote is retried without limit: two server errors, then it answers, and
// its event is handed off.
func TestPublishWorkflow_PromoteIsRetriedUntilItAnswers(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{}, "course.course_published")},
	})
	f.fail5xx = map[string]int{publishflow.PathPromote: 6}
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput())
	require.NoError(t, env.GetWorkflowError())
	require.Len(t, *published, 1)
}

// A rejection whose code is not meant for the instructor is recorded with a
// fixed text.
func TestPublishWorkflow_UnlistedRejectionTextIsNotShown(t *testing.T) {
	f, env, _ := runPublish(t, map[string]answer{
		publishflow.PathValidate: {400, `{"code":"validation_failed","message":"Key: 'Input.CourseID' Error:Field validation"}`},
		publishflow.PathRelease:  {200, outcome(t, publishflow.Released{Released: true}, "course.publish_failed")},
	}, publishwf.PublishCourseWorkflow, publishInput())
	require.Error(t, env.GetWorkflowError())
	var rel publishflow.ReleaseInput
	require.NoError(t, json.Unmarshal(f.calls[len(f.calls)-1].Body, &rel))
	require.Equal(t, "the publish was refused", rel.Reason)
}

// The recheck pages until a batch has no next cursor, handing each batch's
// events off in order.
func TestRecheckWorkflow_PagesUntilTheLastBatch(t *testing.T) {
	next := uuid.New()
	f, c := newFakeCourseClient(t, nil)
	calls := 0
	f.answers = map[string]answer{courseflow.PathRecheck: {200, outcome(t, courseflow.Rechecked{Next: &next, Completed: 1}, "progress.course_completed")}}
	f.onCall = func(path string) {
		calls++
		if calls == 2 {
			f.answers[courseflow.PathRecheck] = answer{200, outcome(t, courseflow.Rechecked{Completed: 1}, "progress.course_completed")}
		}
	}
	_, env, published := runPublishWith(t, f, c, coursewf.RecheckWorkflow, courseflow.RecheckInput{CourseID: uuid.New()})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 2, len(f.paths()))
	var second courseflow.RecheckInput
	require.NoError(t, json.Unmarshal(f.calls[1].Body, &second))
	require.Equal(t, next, *second.After)
	require.Len(t, *published, 2)
}

// start is the test runs' start time; deadlines are set from it.
var start = time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

func at(t time.Time) func(*testsuite.TestWorkflowEnvironment) {
	return func(env *testsuite.TestWorkflowEnvironment) { env.SetStartTime(t) }
}

func countPath(f *fakeCourse, path string) int {
	n := 0
	for _, p := range f.paths() {
		if p == path {
			n++
		}
	}
	return n
}

// The review finding (PR 4): a Promote that commits close to the deadline must
// still have its course_published handed off. Promote begins before the
// deadline, keeps failing (course-api down) and commits well after it: the
// deadline only gates the start of Promote, so nothing cuts the run, the event
// is handed off and nothing is released. (The test environment caps
// "unlimited" retries at 10 attempts, about 2.5 minutes of backoff, so the
// deadline is set 30 s after the start.)
func TestPublishWorkflow_PromoteCommittedPastTheDeadlineIsHandedOff(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{}, "course.course_published")},
	})
	f.fail5xx = map[string]int{publishflow.PathPromote: 9}
	in := publishInput()
	in.PromoteBy = start.Add(30 * time.Second)
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, in, at(start))
	require.NoError(t, env.GetWorkflowError())
	require.True(t, env.Now().After(in.PromoteBy.Add(time.Minute)), "Promote committed after the deadline")
	require.Equal(t, 10, countPath(f, publishflow.PathPromote))
	require.Zero(t, countPath(f, publishflow.PathRelease))
	require.Len(t, *published, 1)
	require.Equal(t, "course.course_published", (*published)[0].EventType)
}

// A run that reaches its deadline before Promote (a late start, slow steps)
// never begins Promote: it is released with a reason the instructor can read.
func TestPublishWorkflow_DeadlineBeforePromoteReleases(t *testing.T) {
	in := publishInput()
	in.PromoteBy = start.Add(-time.Minute) // the claim is older than publishflow.Timeout
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathRelease: {200, outcome(t, publishflow.Released{Released: true}, "course.publish_failed")},
	})
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, in, at(start))
	require.Error(t, env.GetWorkflowError())
	require.Zero(t, countPath(f, publishflow.PathPromote))
	last := f.calls[len(f.calls)-1]
	require.Equal(t, publishflow.PathRelease, last.Path)
	var rel publishflow.ReleaseInput
	require.NoError(t, json.Unmarshal(last.Body, &rel))
	require.Equal(t, publishflow.ActivityPromote, rel.Step)
	require.Equal(t, "the publish did not finish in time", rel.Reason)
	require.Len(t, *published, 1)
	require.Equal(t, "course.publish_failed", (*published)[0].EventType)
}

// A cancel during VerifyAssets and BuildOutline releases the draft with
// "the publish was cancelled" and Promote never runs. (On a real server an
// activity can also complete after the cancel request, so the pair returns no
// error; the ctx.Err() check before Promote covers that order, which the test
// environment, cancelling activities at once, cannot produce.)
func TestPublishWorkflow_CancelDuringThePairReleases(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathRelease: {200, outcome(t, publishflow.Released{Released: true}, "course.publish_failed")},
	})
	f.fail5xx = map[string]int{publishflow.PathBuildOutline: 3} // retries 1 s, 2 s, 4 s apart
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput(), func(env *testsuite.TestWorkflowEnvironment) {
		env.RegisterDelayedCallback(env.CancelWorkflow, 2*time.Second)
	})
	require.Error(t, env.GetWorkflowError())
	require.Zero(t, countPath(f, publishflow.PathPromote))
	last := f.calls[len(f.calls)-1]
	require.Equal(t, publishflow.PathRelease, last.Path)
	var rel publishflow.ReleaseInput
	require.NoError(t, json.Unmarshal(last.Body, &rel))
	require.Equal(t, "the publish was cancelled", rel.Reason)
	require.Len(t, *published, 1)
	require.Equal(t, "course.publish_failed", (*published)[0].EventType)
}

// A cancel while Promote retries does not cut it off (disconnected context):
// Promote commits, course_published is handed off, nothing is released.
func TestPublishWorkflow_CancelDuringPromoteStillHandsOff(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{}, "course.course_published")},
	})
	f.fail5xx = map[string]int{publishflow.PathPromote: 3} // retries at 1 s, 3 s, 7 s
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput(), func(env *testsuite.TestWorkflowEnvironment) {
		env.RegisterDelayedCallback(env.CancelWorkflow, 2*time.Second)
	})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 4, countPath(f, publishflow.PathPromote))
	require.Zero(t, countPath(f, publishflow.PathRelease))
	require.Len(t, *published, 1)
	require.Equal(t, "course.course_published", (*published)[0].EventType)
}

// RefreshCache runs beside the hand-off of course_published, neither before
// nor after it. The hand-off completes when Temporal has started the detached
// publish child, so the child's start is held until RefreshCache has been
// called: a workflow that scheduled RefreshCache only after the hand-off
// completed would never get there (the hold times out and the test fails).
// RefreshCache then fails three times (retried 1, 2 and 4 s apart), and by
// its second call the event has been handed off, so a workflow that ran it
// before the hand-off (cache first) fails too.
func TestPublishWorkflow_RefreshCacheRunsBesideTheHandOff(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{}, "course.course_published")},
	})
	f.fail5xx = map[string]int{publishflow.PathRefreshCache: 3}
	refreshCalled := make(chan struct{})
	var once sync.Once
	var seen []int // events handed off at each RefreshCache call
	f.onCall = func(path string) {
		if path == publishflow.PathRefreshCache {
			seen = append(seen, len(f.published))
			once.Do(func() { close(refreshCalled) })
		}
	}
	var handOffWaitedOut atomic.Bool
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput(), func(env *testsuite.TestWorkflowEnvironment) {
		// A slow CI runner can take seconds to reach RefreshCache while the
		// listener holds the hand-off, so the env gets more than its default 3 s.
		env.SetTestTimeout(30 * time.Second)
		env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
			if info.WorkflowType.Name != eventflow.PublishEventWorkflowName {
				return
			}
			select {
			case <-refreshCalled:
			case <-time.After(15 * time.Second): // under the 30 s test timeout above
				handOffWaitedOut.Store(true)
			}
		})
	})
	require.False(t, handOffWaitedOut.Load(), "RefreshCache was not called while the hand-off was still open")
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 4, countPath(f, publishflow.PathRefreshCache), "three failures, then the answer")
	require.Len(t, seen, 4)
	require.Zero(t, seen[0], "RefreshCache was first called before the event was handed off")
	require.Equal(t, 1, seen[1], "the event was handed off while RefreshCache was still retrying")
	require.Zero(t, countPath(f, publishflow.PathRelease))
	require.Len(t, *published, 1)
}

// A RefreshCache that never succeeds is tried 10 times, then logged: the
// publish still succeeds (the course is live, course_published handed off)
// and nothing is released.
func TestPublishWorkflow_RefreshCacheFailureNeverReleasesThePublish(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{}, "course.course_published")},
	})
	f.fail5xx = map[string]int{publishflow.PathRefreshCache: 1000}
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 10, countPath(f, publishflow.PathRefreshCache))
	require.Zero(t, countPath(f, publishflow.PathRelease))
	require.Len(t, *published, 1)
	require.Equal(t, "course.course_published", (*published)[0].EventType)
}

// A cancel while RefreshCache retries does not cut it off (it runs on the
// disconnected context after Promote): it is retried until it answers and
// nothing is released.
func TestPublishWorkflow_CancelDuringRefreshCacheDoesNotStopIt(t *testing.T) {
	f, c := newFakeCourseClient(t, map[string]answer{
		publishflow.PathPromote: {200, outcome(t, publishflow.Promoted{}, "course.course_published")},
	})
	f.fail5xx = map[string]int{publishflow.PathRefreshCache: 3} // retries at 1 s, 3 s, 7 s
	_, env, published := runPublishWith(t, f, c, publishwf.PublishCourseWorkflow, publishInput(), func(env *testsuite.TestWorkflowEnvironment) {
		env.RegisterDelayedCallback(env.CancelWorkflow, 2*time.Second)
	})
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 4, countPath(f, publishflow.PathRefreshCache))
	require.Zero(t, countPath(f, publishflow.PathRelease))
	require.Len(t, *published, 1)
}
