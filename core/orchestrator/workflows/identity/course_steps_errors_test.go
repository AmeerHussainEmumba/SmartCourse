package identity_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// What this file checks: the course side ends with the error of a step that
// refuses for good or answers a result it cannot read (it never loops on
// one), a withdraw batch that finds the user active again stops the pass
// before any claim, and a claimed course whose run id carries no input is
// still archived, as a system archive.

func refused(step string) error {
	return temporal.NewNonRetryableApplicationError("refused by "+step, eventflow.AppErrorType, nil)
}

func garbage() eventflow.Outcome {
	return eventflow.Outcome{Result: json.RawMessage(`"not an object"`)}
}

func runStepsWith(t *testing.T, in identity.CourseStepsInput, override func(env *testsuite.TestWorkflowEnvironment)) (*stubs, error) {
	t.Helper()
	s := newStubs(t)
	(&courseCalls{}).register(s.env)
	override(s.env)
	s.env.ExecuteWorkflow(identity.CourseStepsWorkflow, in)
	require.True(t, s.env.IsWorkflowCompleted())
	return s, s.env.GetWorkflowError()
}

func TestCourseSteps_AStepThatRefusesOrAnswersGarbageEndsTheRun(t *testing.T) {
	suspended := identity.CourseStepsInput{UserID: uuid.New(), Kind: "suspended", Status: "suspended", RoleChangeWorkflow: "rc", Seq: 5}
	demoted := identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc", Seq: 5}
	promoted := identity.CourseStepsInput{UserID: uuid.New(), Kind: "promoted", Status: "active", Role: "instructor", RoleChangeWorkflow: "rc", Seq: 5}
	reactivated := identity.CourseStepsInput{UserID: uuid.New(), Kind: "reactivated", Status: "active", Role: "student", RoleChangeWorkflow: "rc", Seq: 5}
	cases := []struct {
		name    string
		in      identity.CourseStepsInput
		step    string
		garbage bool
	}{
		{"withdraw refused", suspended, courseflow.ActivityWithdrawStudent, false},
		{"withdraw garbage", suspended, courseflow.ActivityWithdrawStudent, true},
		{"claim refused", demoted, courseflow.ActivityClaimInstructorArchives, false},
		{"claim garbage", demoted, courseflow.ActivityClaimInstructorArchives, true},
		{"unarchive refused", promoted, courseflow.ActivityUnarchiveDemoted, false},
		{"unarchive garbage", promoted, courseflow.ActivityUnarchiveDemoted, true},
		{"record refused", reactivated, courseflow.ActivityRecordRoleChange, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			calls := 0
			_, err := runStepsWith(t, c.in, func(env *testsuite.TestWorkflowEnvironment) {
				m := env.OnActivity(c.step, mock.Anything, mock.Anything)
				m.Run(func(mock.Arguments) { calls++ })
				if c.garbage {
					m.Return(garbage(), nil)
				} else {
					m.Return(eventflow.Outcome{}, refused(c.step))
				}
			})
			require.Error(t, err)
			if !c.garbage {
				require.ErrorContains(t, err, "refused by "+c.step)
			}
			require.Equal(t, 1, calls, "the failed step is not retried")
		})
	}
}

// A withdraw batch that reports Stopped (the user is active again, or a newer
// change is recorded) ends the pass: no claim follows it.
func TestCourseSteps_AStoppedWithdrawClaimsNothing(t *testing.T) {
	claims := 0
	_, err := runStepsWith(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "suspended", Status: "deleted", RoleChangeWorkflow: "rc", Seq: 5},
		func(env *testsuite.TestWorkflowEnvironment) {
			o, err := eventflow.NewOutcome(courseflow.Batch{Stopped: true}, nil)
			require.NoError(t, err)
			env.OnActivity(courseflow.ActivityWithdrawStudent, mock.Anything, mock.Anything).Return(o, nil)
			env.OnActivity(courseflow.ActivityClaimInstructorArchives, mock.Anything, mock.Anything).
				Run(func(mock.Arguments) { claims++ }).Return(eventflow.Outcome{}, nil)
		})
	require.NoError(t, err)
	require.Zero(t, claims)
}

// A claimed course whose run id does not carry the lifecycle input is still
// archived, as a system archive of that course; a claim that reports Stopped
// ends the pass.
func TestCourseSteps_AClaimedCourseIsArchivedAsASystemArchive(t *testing.T) {
	courseID := uuid.New()
	var started []courseflow.LifecycleInput
	_, err := runStepsWith(t, identity.CourseStepsInput{UserID: uuid.New(), Kind: "demoted", Status: "active", Role: "student", RoleChangeWorkflow: "rc", Seq: 5},
		func(env *testsuite.TestWorkflowEnvironment) {
			first, err := eventflow.NewOutcome(courseflow.ClaimedArchives{Courses: []courseflow.ClaimedArchive{{CourseID: courseID, WorkflowID: "not-a-lifecycle-id"}}}, nil)
			require.NoError(t, err)
			stopped, err := eventflow.NewOutcome(courseflow.ClaimedArchives{Stopped: true}, nil)
			require.NoError(t, err)
			env.OnActivity(courseflow.ActivityClaimInstructorArchives, mock.Anything, mock.Anything).Return(first, nil).Once()
			env.OnActivity(courseflow.ActivityClaimInstructorArchives, mock.Anything, mock.Anything).Return(stopped, nil).Once()
			env.RegisterWorkflowWithOptions(func(_ workflow.Context, in courseflow.LifecycleInput) error {
				started = append(started, in)
				return nil
			}, workflow.RegisterOptions{Name: courseflow.ArchiveWorkflowName})
		})
	require.NoError(t, err)
	require.Equal(t, []courseflow.LifecycleInput{{CourseID: courseID, BySystem: true}}, started)
}

// The first admin's activation is refused: nothing is promoted or published.
func TestBootstrapAdmin_ARefusedActivationPromotesNothing(t *testing.T) {
	s := newStubs(t)
	promoted := 0
	s.activity(identityflow.ActivityActivateUser, func(context.Context, identityflow.ActivateInput) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, refused("activate")
	})
	s.activity(identityflow.ActivityChangeRole, func(context.Context, identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		promoted++
		return eventflow.Outcome{}, nil
	})
	s.env.ExecuteWorkflow(identity.BootstrapAdminWorkflow, identityflow.BootstrapInput{UserID: uuid.New()})
	require.ErrorContains(t, s.env.GetWorkflowError(), "refused by activate")
	require.Zero(t, promoted)
	require.Empty(t, s.pub.types())
}
