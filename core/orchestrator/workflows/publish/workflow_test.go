package publish_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/publish"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
)

// What this file checks, with stub steps registered by name: a failure of
// the first step releases the draft with that step and a reason fit for the
// instructor; a Promote that answers a result it cannot read fails the run;
// the stale-publish release returns its step's refusal or unreadable result.
// The HTTP-backed happy paths are in activities/publish_test.go.

type nopPub struct{}

func (nopPub) Publish(context.Context, eventing.DecodedEvent) error { return nil }

type steps struct {
	mu       sync.Mutex
	ran      []string
	released []publishflow.ReleaseInput
	answer   map[string]func() (eventflow.Outcome, error)
}

func newEnv(t *testing.T, s *steps) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	publish.Register(env)
	eventflow.Register(env, &eventflow.Activities{Pub: nopPub{}})
	for _, name := range publishflow.ActivityNames() {
		if name == publishflow.ActivityRelease {
			continue
		}
		env.RegisterActivityWithOptions(func(context.Context, publishflow.Input) (eventflow.Outcome, error) {
			s.mu.Lock()
			s.ran = append(s.ran, name)
			f := s.answer[name]
			s.mu.Unlock()
			if f != nil {
				return f()
			}
			return eventflow.Outcome{}, nil
		}, activity.RegisterOptions{Name: name})
	}
	env.RegisterActivityWithOptions(func(_ context.Context, in publishflow.ReleaseInput) (eventflow.Outcome, error) {
		s.mu.Lock()
		s.released = append(s.released, in)
		f := s.answer[publishflow.ActivityRelease]
		s.mu.Unlock()
		if f != nil {
			return f()
		}
		return eventflow.NewOutcome(publishflow.Released{Released: true}, nil)
	}, activity.RegisterOptions{Name: publishflow.ActivityRelease})
	return env
}

func rejected(msg, code string) error {
	return temporal.NewNonRetryableApplicationError(msg, eventflow.AppErrorType, nil, 409, code)
}

func garbage() (eventflow.Outcome, error) {
	return eventflow.Outcome{Result: json.RawMessage(`"not an object"`)}, nil
}

func TestPublish_AFailedStartIsReleasedWithItsStepAndAShownReason(t *testing.T) {
	s := &steps{answer: map[string]func() (eventflow.Outcome, error){
		publishflow.ActivityStart: func() (eventflow.Outcome, error) {
			return eventflow.Outcome{}, rejected("The course is archived.", "course_archived")
		},
	}}
	env := newEnv(t, s)
	in := publishflow.Input{CourseID: uuid.New(), VersionID: uuid.New()}
	env.ExecuteWorkflow(publish.PublishCourseWorkflow, in)
	require.ErrorContains(t, env.GetWorkflowError(), "The course is archived.")
	require.Equal(t, []string{publishflow.ActivityStart}, s.ran, "nothing runs after a failed start")
	require.Len(t, s.released, 1)
	require.Equal(t, publishflow.ActivityStart, s.released[0].Step)
	require.Equal(t, "The course is archived.", s.released[0].Reason)
	require.Equal(t, in.VersionID, s.released[0].VersionID)
}

// A release that is itself refused is left to the stale-publish job: the run
// still fails with the original cause.
func TestPublish_ARefusedReleaseKeepsTheOriginalCause(t *testing.T) {
	s := &steps{answer: map[string]func() (eventflow.Outcome, error){
		publishflow.ActivityValidate: func() (eventflow.Outcome, error) {
			return eventflow.Outcome{}, temporal.NewNonRetryableApplicationError("A lesson has no content.", publishflow.FailureType, nil)
		},
		publishflow.ActivityRelease: func() (eventflow.Outcome, error) {
			return eventflow.Outcome{}, rejected("lost the lock", "publish_superseded")
		},
	}}
	env := newEnv(t, s)
	env.ExecuteWorkflow(publish.PublishCourseWorkflow, publishflow.Input{CourseID: uuid.New(), VersionID: uuid.New()})
	require.ErrorContains(t, env.GetWorkflowError(), "A lesson has no content.")
	require.Len(t, s.released, 1)
	require.Equal(t, "A lesson has no content.", s.released[0].Reason)
}

func TestPublish_AnUnreadablePromoteResultFailsTheRun(t *testing.T) {
	s := &steps{answer: map[string]func() (eventflow.Outcome, error){publishflow.ActivityPromote: garbage}}
	env := newEnv(t, s)
	env.ExecuteWorkflow(publish.PublishCourseWorkflow, publishflow.Input{CourseID: uuid.New(), VersionID: uuid.New()})
	require.Error(t, env.GetWorkflowError())
	require.Contains(t, s.ran, publishflow.ActivityPromote)
	require.Empty(t, s.released, "after Promote may have committed, nothing is released")
}

func TestReleasePublish_ReturnsTheStepsRefusalOrUnreadableResult(t *testing.T) {
	in := publishflow.ReleaseInput{CourseID: uuid.New(), VersionID: uuid.New(), WorkflowID: "publish-1", Step: "Validate", Reason: "x"}

	s := &steps{answer: map[string]func() (eventflow.Outcome, error){
		publishflow.ActivityRelease: func() (eventflow.Outcome, error) { return eventflow.Outcome{}, rejected("gone", "not_found") },
	}}
	env := newEnv(t, s)
	env.ExecuteWorkflow(publish.ReleasePublishWorkflow, in)
	require.ErrorContains(t, env.GetWorkflowError(), "gone")

	s = &steps{answer: map[string]func() (eventflow.Outcome, error){publishflow.ActivityRelease: garbage}}
	env = newEnv(t, s)
	env.ExecuteWorkflow(publish.ReleasePublishWorkflow, in)
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []publishflow.ReleaseInput{in}, s.released)
}

func TestReason_TimeoutsAndCancellationsHaveTheirOwnText(t *testing.T) {
	require.Equal(t, "the step took too long", publish.Reason(temporal.NewTimeoutError(0, nil)))
	require.Equal(t, "the publish was cancelled", publish.Reason(temporal.NewCanceledError()))
}
