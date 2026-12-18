package publish

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	publishflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// What this file checks: a failed publish removes what it left in the derived
// stores (CleanupFailedPublish), after the failure is recorded and its event is
// out, and that cleanup is best-effort: it never changes the publish outcome.

type publisher struct {
	mu   sync.Mutex
	seen []eventing.DecodedEvent
}

func (p *publisher) Publish(_ context.Context, e eventing.DecodedEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen = append(p.seen, e)
	return nil
}

func failedEvent() eventflow.EventInput {
	id := uuid.New()
	return eventflow.EventInput{
		EventID: eventflow.EventID(id.String(), "Step", "course.publish_failed", id.String()), EventType: "course.publish_failed",
		AggregateType: "course", AggregateID: id, SchemaVersion: 1, Payload: json.RawMessage(`{}`),
		OccurredAt: time.Now().UTC(), Seq: 3,
	}
}

// The cleanup runs last on the failure path: after MarkPublishFailed, for the
// failed version, and the workflow still returns the original error.
func TestPublishCourseWorkflow_Failure_CleansUpAfterMarkingTheVersionFailed(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	in := newInput()
	rec := registerStubs(env, publishflow.PublishOutline{})
	cause := publishFailure("validation_failed: title is required")

	env.OnActivity(publishflow.ActivityValidateMetadata, mock.Anything, in.VersionID).Return(cause).Once()
	env.OnActivity(publishflow.ActivityMarkPublishFailed, mock.Anything, in.VersionID, cause.Message(), publishflow.ActivityValidateMetadata).Return(nil).Once()
	env.OnActivity(publishflow.ActivityCleanupFailedPublish, mock.Anything, in.VersionID).Return(nil).Once()

	env.ExecuteWorkflow(PublishCourseWorkflow, in)

	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	require.Contains(t, err.Error(), cause.Message(), "the workflow must still surface the original cause")
	env.AssertExpectations(t)
	_ = rec
}

// A failure late in the graph (after IndexSearch and WarmCache wrote) is the case
// the cleanup exists for: it must run for a failure of the promote too.
func TestPublishCourseWorkflow_PromoteFails_CleansUpTheIndexAndCacheLeftovers(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	in := newInput()
	outline := publishflow.PublishOutline{CourseID: in.CourseID, VersionID: in.VersionID, VersionNumber: 2}
	rec := registerStubs(env, outline)
	cause := publishFailure("internal_error")

	env.OnActivity(publishflow.ActivityPromoteAndPublish, mock.Anything, in.CourseID, in.VersionID, in.OldVersionID, in.Title).Return(cause)
	env.OnActivity(publishflow.ActivityMarkPublishFailed, mock.Anything, in.VersionID, mock.Anything, publishflow.ActivityPromoteAndPublish).Return(nil).Once()
	env.OnActivity(publishflow.ActivityCleanupFailedPublish, mock.Anything, in.VersionID).Return(nil).Once()

	env.ExecuteWorkflow(PublishCourseWorkflow, in)

	require.Error(t, env.GetWorkflowError())
	require.Contains(t, rec.names(), publishflow.ActivityIndexSearch, "the leftovers exist only if the index and cache steps ran")
	require.Contains(t, rec.names(), publishflow.ActivityWarmCache)
	env.AssertExpectations(t)
}

// The order observed from what actually ran: the failure is recorded first, the
// cleanup last.
func TestPublishCourseWorkflow_Failure_OrderIsMarkThenCleanup(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	in := newInput()
	rec := registerStubs(env, publishflow.PublishOutline{})
	cause := publishFailure("validation_failed: title is required")
	env.OnActivity(publishflow.ActivityValidateMetadata, mock.Anything, in.VersionID).Return(cause).Once()

	env.ExecuteWorkflow(PublishCourseWorkflow, in)

	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{publishflow.ActivityMarkPublishFailed, publishflow.ActivityCleanupFailedPublish}, rec.names())
}

// The cleanup is best-effort: it is retried and, when it never succeeds, the
// publish still ends with the original error, not the cleanup's.
func TestPublishCourseWorkflow_CleanupFailureNeverChangesTheOutcome(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	in := newInput()
	registerStubs(env, publishflow.PublishOutline{})
	cause := publishFailure("validation_failed: title is required")

	env.OnActivity(publishflow.ActivityValidateMetadata, mock.Anything, in.VersionID).Return(cause).Once()
	env.OnActivity(publishflow.ActivityMarkPublishFailed, mock.Anything, in.VersionID, cause.Message(), publishflow.ActivityValidateMetadata).Return(nil).Once()
	env.OnActivity(publishflow.ActivityCleanupFailedPublish, mock.Anything, in.VersionID).Return(errors.New("redis: connection refused"))

	env.ExecuteWorkflow(PublishCourseWorkflow, in)

	require.True(t, env.IsWorkflowCompleted())
	err := env.GetWorkflowError()
	require.Error(t, err)
	require.Contains(t, err.Error(), cause.Message())
	require.False(t, strings.Contains(err.Error(), "connection refused"), "the cleanup's error must not become the publish's error: %v", err)
	env.AssertNumberOfCalls(t, publishflow.ActivityCleanupFailedPublish, 5)
}

// A successful publish has nothing to clean up.
func TestPublishCourseWorkflow_Success_DoesNotCleanUp(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	in := newInput()
	outline := publishflow.PublishOutline{CourseID: in.CourseID, VersionID: in.VersionID, VersionNumber: 1}
	rec := registerStubs(env, outline)

	env.ExecuteWorkflow(PublishCourseWorkflow, in)

	require.NoError(t, env.GetWorkflowError())
	require.NotContains(t, rec.names(), publishflow.ActivityCleanupFailedPublish)
	require.NotContains(t, rec.names(), publishflow.ActivityMarkPublishFailed)
}

func releaseEnv(t *testing.T, result *eventflow.EventInput) (*testsuite.TestWorkflowEnvironment, *publisher, *recorder) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	pub := &publisher{}
	eventflow.Register(env, &eventflow.Activities{Pub: pub})
	rec := &recorder{queues: map[string]string{}}
	env.RegisterActivityWithOptions(func(ctx context.Context, _ publishflow.ReleaseStaleInput) (*eventflow.EventInput, error) {
		rec.note(ctx, publishflow.ActivityReleaseStalePublish)
		return result, nil
	}, activity.RegisterOptions{Name: publishflow.ActivityReleaseStalePublish})
	env.RegisterActivityWithOptions(func(ctx context.Context, _ uuid.UUID) error {
		rec.note(ctx, publishflow.ActivityCleanupFailedPublish)
		return nil
	}, activity.RegisterOptions{Name: publishflow.ActivityCleanupFailedPublish})
	return env, pub, rec
}

// A stale claim released to publish_failed leaves the same leftovers a failed
// publish does, so the release workflow cleans up after handing the event off.
func TestReleaseStalePublishWorkflow_Released_CleansUp(t *testing.T) {
	ev := failedEvent()
	env, pub, rec := releaseEnv(t, &ev)
	started := time.Now().Add(-time.Hour)
	in := publishflow.ReleaseStaleInput{VersionID: uuid.New(), WorkflowID: "publish-x", StartedAt: &started, Reason: "timeout: the step took too long"}

	env.ExecuteWorkflow(ReleaseStalePublishWorkflow, in)

	require.NoError(t, env.GetWorkflowError())
	var res publishflow.ReleaseStaleResult
	require.NoError(t, env.GetWorkflowResult(&res))
	require.True(t, res.Released)
	require.Equal(t, []string{publishflow.ActivityReleaseStalePublish, publishflow.ActivityCleanupFailedPublish}, rec.names())
	require.Len(t, pub.seen, 1, "the publish_failed event is still published")
}

// A release whose guard failed (the publish finished or a fresh claim exists)
// changed nothing and must not touch the derived stores either.
func TestReleaseStalePublishWorkflow_GuardFailed_DoesNotCleanUp(t *testing.T) {
	env, pub, rec := releaseEnv(t, nil)
	started := time.Now().Add(-time.Hour)
	in := publishflow.ReleaseStaleInput{VersionID: uuid.New(), WorkflowID: "publish-x", StartedAt: &started}

	env.ExecuteWorkflow(ReleaseStalePublishWorkflow, in)

	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{publishflow.ActivityReleaseStalePublish}, rec.names())
	require.Empty(t, pub.seen)
}
