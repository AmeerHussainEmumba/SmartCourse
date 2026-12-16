package publish

import (
	"context"
	"sync"
	"testing"
	"time"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

// What this file checks, in Temporal's test environment: when one activity of a
// parallel pair (VerifyAssets and ComputeMetadata, IndexSearch and WarmCache)
// fails, the other is cancelled, and the failure the workflow records and returns
// is the FIRST one, never the sibling's cancellation. A sibling that already
// finished is not cancelled, and two successes cancel nothing.
//
// What it cannot check: that the failure path WAITS for the cancelled sibling to
// end. The test environment resolves a cancelled activity at once and ignores
// ActivityOptions.WaitForCancellation, so that property is proved by the replay
// tests (replay_cancel_test.go): a history that schedules MarkPublishFailed while
// the sibling is still running is refused as nondeterminism.

// permanent is the failure the real activities return for a step that cannot
// succeed: a PublishFailure that is not retried.
func permanent(msg string) error {
	return temporal.NewNonRetryableApplicationError(msg, publishflow.FailureType, nil)
}

// trace records, across the stubs of one test, the order in which things happened.
type trace struct {
	mu  sync.Mutex
	log []string
}

func (l *trace) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.log = append(l.log, s)
}

func (l *trace) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.log...)
}

func (l *trace) index(t *testing.T, want string) int {
	t.Helper()
	for i, s := range l.all() {
		if s == want {
			return i
		}
	}
	t.Fatalf("%q is not in %v", want, l.all())
	return -1
}

func (l *trace) has(want string) bool {
	for _, s := range l.all() {
		if s == want {
			return true
		}
	}
	return false
}

// pairEnv is a test environment with the activities of the graph stubbed, a
// listener that records every cancel request, and a way to hold an activity until
// the test ends. fail names the activity of the pair that fails, with msg; the
// sibling blocks (never answers) unless siblingDone is set.
type pairEnv struct {
	env  *testsuite.TestWorkflowEnvironment
	in   publishflow.PublishWorkflowInput
	tr   *trace
	hold chan struct{}
}

func newPairEnv(t *testing.T) *pairEnv {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	p := &pairEnv{env: suite.NewTestWorkflowEnvironment(), in: newInput(), tr: &trace{}, hold: make(chan struct{})}
	t.Cleanup(func() { close(p.hold) })
	outline := publishflow.PublishOutline{CourseID: p.in.CourseID, VersionID: p.in.VersionID, VersionNumber: 1}
	registerStubs(p.env, outline)
	p.env.SetOnActivityCanceledListener(func(info *activity.Info) { p.tr.add("cancel:" + info.ActivityType.Name) })
	p.env.OnActivity(publishflow.ActivityValidateMetadata, mock.Anything, p.in.VersionID).Return(nil).Maybe()
	p.env.OnActivity(publishflow.ActivityBuildOutline, mock.Anything, p.in.CourseID, p.in.VersionID).Return(&outline, nil).Maybe()
	return p
}

// stubVersionPair stubs VerifyAssets and ComputeMetadata. Each is a func that runs
// when the activity runs.
func (p *pairEnv) stubVerifyCompute(verify, compute func() error) {
	p.env.OnActivity(publishflow.ActivityVerifyAssets, mock.Anything, p.in.VersionID).Return(func(context.Context, uuid.UUID) error { return verify() }).Maybe()
	p.env.OnActivity(publishflow.ActivityComputeMetadata, mock.Anything, p.in.VersionID).Return(func(context.Context, uuid.UUID) error { return compute() }).Maybe()
}

func (p *pairEnv) stubIndexWarm(index, warm func() error) {
	for _, name := range []string{publishflow.ActivityVerifyAssets, publishflow.ActivityComputeMetadata} {
		p.env.OnActivity(name, mock.Anything, p.in.VersionID).Return(nil).Maybe()
	}
	p.env.OnActivity(publishflow.ActivityIndexSearch, mock.Anything, mock.Anything).Return(func(context.Context, publishflow.PublishOutline) error { return index() }).Maybe()
	p.env.OnActivity(publishflow.ActivityWarmCache, mock.Anything, mock.Anything).Return(func(context.Context, publishflow.PublishOutline) error { return warm() }).Maybe()
}

// failure path stubs: they record themselves, and Mark checks which activity and
// which reason were recorded.
func (p *pairEnv) stubFailurePath(reason, failedActivity string) {
	p.env.OnActivity(publishflow.ActivityMarkPublishFailed, mock.Anything, p.in.VersionID, reason, failedActivity).Return(func(context.Context, uuid.UUID, string, string) error {
		p.tr.add("MarkPublishFailed")
		return nil
	}).Once()
	p.env.OnActivity(publishflow.ActivityCleanupFailedPublish, mock.Anything, p.in.VersionID).Return(func(context.Context, uuid.UUID) error {
		p.tr.add("CleanupFailedPublish")
		return nil
	}).Once()
}

func (p *pairEnv) block() error { <-p.hold; return nil }

func (p *pairEnv) run(t *testing.T) error {
	t.Helper()
	p.env.ExecuteWorkflow(PublishCourseWorkflow, p.in)
	require.True(t, p.env.IsWorkflowCompleted())
	return p.env.GetWorkflowError()
}

// VerifyAssets fails while ComputeMetadata is running: the sibling is cancelled,
// the recorded cause is VerifyAssets, and the failure path follows.
func TestPublishCourseWorkflow_VerifyFails_CancelsCompute(t *testing.T) {
	p := newPairEnv(t)
	msg := "asset_missing: a lesson asset was not found"
	p.stubVerifyCompute(func() error { return permanent(msg) }, p.block)
	p.stubFailurePath(msg, publishflow.ActivityVerifyAssets)

	err := p.run(t)

	require.Error(t, err)
	require.Contains(t, err.Error(), msg, "the workflow returns the first failure")
	require.True(t, p.tr.has("cancel:"+publishflow.ActivityComputeMetadata), "ComputeMetadata was not cancelled: %v", p.tr.all())
	require.False(t, p.tr.has("cancel:"+publishflow.ActivityVerifyAssets), "the failed activity must not be cancelled")
	require.Less(t, p.tr.index(t, "cancel:"+publishflow.ActivityComputeMetadata), p.tr.index(t, "MarkPublishFailed"), "the sibling is cancelled before the failure is recorded")
	require.Less(t, p.tr.index(t, "MarkPublishFailed"), p.tr.index(t, "CleanupFailedPublish"))
	p.env.AssertExpectations(t)
}

// ComputeMetadata fails while VerifyAssets is running. Before, the workflow waited
// for VerifyAssets and only then looked at ComputeMetadata; now the first failure
// ends the pair, whichever activity it is.
func TestPublishCourseWorkflow_ComputeFails_CancelsVerify_AndRecordsComputeAsTheCause(t *testing.T) {
	p := newPairEnv(t)
	msg := "content_too_large: lesson content too large"
	p.stubVerifyCompute(p.block, func() error { return permanent(msg) })
	p.stubFailurePath(msg, publishflow.ActivityComputeMetadata)

	err := p.run(t)

	require.Error(t, err)
	require.Contains(t, err.Error(), msg)
	require.True(t, p.tr.has("cancel:"+publishflow.ActivityVerifyAssets), "VerifyAssets was not cancelled: %v", p.tr.all())
	p.env.AssertExpectations(t)
}

// IndexSearch fails while WarmCache is running: WarmCache is cancelled before the
// failure path (and its cleanup) runs, so it cannot write the cache key after the
// cleanup removed it.
func TestPublishCourseWorkflow_IndexFails_CancelsWarmCache(t *testing.T) {
	p := newPairEnv(t)
	msg := "internal_error"
	p.stubIndexWarm(func() error { return permanent(msg) }, p.block)
	p.stubFailurePath(msg, publishflow.ActivityIndexSearch)

	err := p.run(t)

	require.Error(t, err)
	require.Contains(t, err.Error(), msg)
	require.True(t, p.tr.has("cancel:"+publishflow.ActivityWarmCache), "WarmCache was not cancelled: %v", p.tr.all())
	require.Less(t, p.tr.index(t, "cancel:"+publishflow.ActivityWarmCache), p.tr.index(t, "MarkPublishFailed"))
	require.Less(t, p.tr.index(t, "MarkPublishFailed"), p.tr.index(t, "CleanupFailedPublish"))
	p.env.AssertExpectations(t)
}

// WarmCache fails while IndexSearch is running (it used to be left running too).
func TestPublishCourseWorkflow_WarmFails_CancelsIndexSearch(t *testing.T) {
	p := newPairEnv(t)
	msg := "internal_error"
	p.stubIndexWarm(p.block, func() error { return permanent(msg) })
	p.stubFailurePath(msg, publishflow.ActivityWarmCache)

	err := p.run(t)

	require.Error(t, err)
	require.True(t, p.tr.has("cancel:"+publishflow.ActivityIndexSearch), "IndexSearch was not cancelled: %v", p.tr.all())
	p.env.AssertExpectations(t)
}

// A sibling that already succeeded is not cancelled and does not change the
// outcome: the failure of the other one is what is recorded.
func TestPublishCourseWorkflow_SiblingAlreadyDone_IsNotCancelled(t *testing.T) {
	p := newPairEnv(t)
	msg := "asset_missing: a lesson asset was not found"
	p.stubVerifyCompute(func() error {
		time.Sleep(50 * time.Millisecond) // ComputeMetadata answers first
		return permanent(msg)
	}, func() error { p.tr.add("ComputeMetadata:done"); return nil })
	p.stubFailurePath(msg, publishflow.ActivityVerifyAssets)

	err := p.run(t)

	require.Error(t, err)
	require.Contains(t, err.Error(), msg)
	require.False(t, p.tr.has("cancel:"+publishflow.ActivityComputeMetadata), "a finished activity must not be cancelled: %v", p.tr.all())
	p.env.AssertExpectations(t)
}

// When both fail, the one that failed first is recorded and returned. The other
// is cancelled, so its own failure never reaches the failure path.
func TestPublishCourseWorkflow_BothFail_RecordsTheFirst(t *testing.T) {
	p := newPairEnv(t)
	first, second := "asset_missing: a lesson asset was not found", "content_too_large: lesson content too large"
	p.stubVerifyCompute(func() error { return permanent(first) }, func() error {
		time.Sleep(200 * time.Millisecond)
		return permanent(second)
	})
	p.stubFailurePath(first, publishflow.ActivityVerifyAssets)

	err := p.run(t)

	require.Error(t, err)
	require.Contains(t, err.Error(), first)
	require.NotContains(t, err.Error(), second)
	p.env.AssertExpectations(t)
}

// Two successes cancel nothing, and the graph runs on to the promote as before.
func TestPublishCourseWorkflow_PairsSucceed_NothingIsCancelled(t *testing.T) {
	p := newPairEnv(t)
	p.stubVerifyCompute(func() error { return nil }, func() error { return nil })
	p.env.OnActivity(publishflow.ActivityIndexSearch, mock.Anything, mock.Anything).Return(nil).Once()
	p.env.OnActivity(publishflow.ActivityWarmCache, mock.Anything, mock.Anything).Return(nil).Once()
	p.env.OnActivity(publishflow.ActivityPromoteAndPublish, mock.Anything, p.in.CourseID, p.in.VersionID, p.in.OldVersionID, p.in.Title).Return(nil).Once()

	require.NoError(t, p.run(t))

	for _, s := range p.tr.all() {
		require.NotContains(t, s, "cancel:", "something was cancelled on the happy path: %v", p.tr.all())
	}
	p.env.AssertExpectations(t)
}
