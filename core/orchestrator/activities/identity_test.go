package activities_test

import (
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/activities"
	identitywf "github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/courseflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// What this file checks: the identity flows' activities are thin HTTP clients of the
// identity internal API (ADR-0039), run inside the real workflows in Temporal's test
// environment. Each step is called with the identity of the activity that made the
// call, a refusal (4xx) is a non-retryable rejection with the original status and
// code, a 5xx is retried until the step answers, and the events the steps
// describe are handed to the publish workflow.

func runIdentity(t *testing.T, fake *fakeCourse, c identityActs, wf any, in any) (*testsuite.TestWorkflowEnvironment, *atomic.Int32) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	identitywf.Register(env)
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(identityflow.ActivityActivateUser, c.ActivateUser)
	reg(identityflow.ActivityChangeRole, c.ChangeRole)
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	published := &atomic.Int32{}
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { published.Add(1); return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	_ = fake
	env.ExecuteWorkflow(wf, in)
	return env, published
}

func roleChangedOutcome(t *testing.T, ev *eventflow.EventInput) string {
	t.Helper()
	return outcomeJSON(t, identityflow.RoleChanged{Changed: true, PreviousRole: "student", Role: "instructor", Status: "active"}, ev)
}

func TestIdentityFlows_ActivateAndChangeRoleCallTheirStepOnceAndPublishTheEvent(t *testing.T) {
	uid := uuid.New()
	for _, f := range []struct {
		name string
		wf   any
		path string
		in   any
	}{
		{"activate user", identitywf.ActivateUserWorkflow, identityflow.PathActivateUser, identityflow.ActivateInput{UserID: uid}},
		{"change role", identitywf.ChangeRoleWorkflow, identityflow.PathChangeRole, identityflow.RoleChangeInput{TargetUserID: uid, Role: "instructor", Status: "active"}},
	} {
		t.Run(f.name, func(t *testing.T) {
			fake, c := newFakeClient(t, "identity", nil)
			fake.answers = map[string]answer{f.path: {200, outcomeJSON(t, map[string]string{"user_id": uid.String()}, eventOf("identity.x"))}}
			env, published := runIdentity(t, fake, newIdentityActs(c), f.wf, f.in)

			require.True(t, env.IsWorkflowCompleted())
			require.NoError(t, env.GetWorkflowError())
			require.Equal(t, []string{f.path}, fake.paths(), "the step is called exactly once")
			require.NotEmpty(t, fake.calls[0].Identity.WorkflowID)
			require.NotEmpty(t, fake.calls[0].Identity.ActivityID)
			require.EqualValues(t, 1, published.Load())
		})
	}
}

// The first-admin bootstrap is the activation, then the promotion to admin, each
// with its own event.
func TestIdentityFlows_BootstrapRunsActivateThenChangeRole(t *testing.T) {
	uid := uuid.New()
	fake, c := newFakeClient(t, "identity", nil)
	fake.answers = map[string]answer{
		identityflow.PathActivateUser: {200, outcomeJSON(t, map[string]string{"user_id": uid.String()}, eventOf("identity.user_activated"))},
		identityflow.PathChangeRole:   {200, roleChangedOutcome(t, eventOf("identity.user_role_changed"))},
	}
	env, published := runIdentity(t, fake, newIdentityActs(c), identitywf.BootstrapAdminWorkflow, identityflow.BootstrapInput{UserID: uid})

	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{identityflow.PathActivateUser, identityflow.PathChangeRole}, fake.paths())
	var role identityflow.RoleChangeInput
	require.NoError(t, json.Unmarshal(fake.calls[1].Body, &role))
	require.Equal(t, identityflow.RoleChangeInput{TargetUserID: uid, Role: "admin", Status: "active"}, role)
	require.EqualValues(t, 2, published.Load(), "both events are published")
}

// A refusal keeps its status and code, is not retried, and nothing after it runs:
// an unknown user, and the last-admin guard that a role change must not bypass.
func TestIdentityFlows_ARefusalIsNotRetriedAndNothingFollowsIt(t *testing.T) {
	for _, f := range []struct {
		name   string
		wf     any
		in     any
		path   string
		status int
		code   string
	}{
		{"activate unknown user", identitywf.ActivateUserWorkflow, identityflow.ActivateInput{UserID: uuid.New()}, identityflow.PathActivateUser, 404, "not_found"},
		{"last admin", identitywf.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"}, identityflow.PathChangeRole, 409, "last_admin"},
	} {
		t.Run(f.name, func(t *testing.T) {
			fake, c := newFakeClient(t, "identity", map[string]answer{f.path: {f.status, `{"code":"` + f.code + `","message":"refused"}`}})
			env, published := runIdentity(t, fake, newIdentityActs(c), f.wf, f.in)

			err := env.GetWorkflowError()
			require.Error(t, err)
			ae, ok := apperrors.As(eventflow.Decode(err))
			require.True(t, ok, "%v", err)
			require.Equal(t, f.code, ae.Code)
			require.Equal(t, f.status, ae.HTTPStatus)
			require.Equal(t, []string{f.path}, fake.paths(), "a refusal is not retried and no later step runs")
			require.EqualValues(t, 0, published.Load())
		})
	}
}

func TestIdentityFlows_AServerErrorIsRetriedUntilTheStepAnswers(t *testing.T) {
	uid := uuid.New()
	fake, c := newFakeClient(t, "identity", nil)
	fake.answers = map[string]answer{identityflow.PathActivateUser: {200, outcomeJSON(t, nil, eventOf("identity.user_activated"))}}
	fake.fail5xx = map[string]int{identityflow.PathActivateUser: 2}
	env, published := runIdentity(t, fake, newIdentityActs(c), identitywf.ActivateUserWorkflow, identityflow.ActivateInput{UserID: uid})

	require.NoError(t, env.GetWorkflowError(), "two 500s then an answer ends well")
	require.Len(t, fake.paths(), 3)
	require.EqualValues(t, 1, published.Load())
}

// A role change that suspends an instructor: the role step answers, then the
// detached course steps withdraw the user's enrollments and claim their live
// courses, starting a system archive of each on the course queue.
func TestChangeRole_SuspendedInstructorRunsTheCourseSteps(t *testing.T) {
	uid, c1, c2 := uuid.New(), uuid.New(), uuid.New()
	ifake, ic := newFakeClient(t, "identity", nil)
	ifake.answers = map[string]answer{identityflow.PathChangeRole: {200, outcomeJSON(t,
		identityflow.RoleChanged{Changed: true, PreviousRole: "instructor", Role: "instructor", Status: "suspended"}, eventOf("identity.user_role_changed"))}}
	cfake, cc := newFakeCourseClient(t, nil)
	claimed := courseflow.ClaimedArchives{Courses: []courseflow.ClaimedArchive{
		{CourseID: c1, WorkflowID: courseflow.SystemArchiveWorkflowID(c1, uuid.New())},
		{CourseID: c2, WorkflowID: courseflow.SystemArchiveWorkflowID(c2, uuid.New())},
	}}
	cfake.answers = map[string]answer{
		courseflow.PathWithdrawStudent:         batchAnswer(t, false, 1),
		courseflow.PathClaimInstructorArchives: {200, outcomeJSON(t, claimed, nil)},
	}

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	identitywf.Register(env)
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	ia, ca := newIdentityActs(ic), activities.NewCourse(cc)
	reg(identityflow.ActivityChangeRole, ia.ChangeRole)
	reg(courseflow.ActivityWithdrawStudent, ca.WithdrawStudent)
	reg(courseflow.ActivityClaimInstructorArchives, ca.ClaimInstructorArchives)
	var archives atomic.Int32
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, in courseflow.LifecycleInput) error {
		if !in.BySystem {
			t.Error("a role change's archive must run as the system")
		}
		archives.Add(1)
		return nil
	}, workflowOptions(courseflow.ArchiveWorkflowName))
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	var published atomic.Int32
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { published.Add(1); return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})

	env.ExecuteWorkflow(identitywf.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uid, Role: "instructor", Status: "suspended"})
	require.NoError(t, env.GetWorkflowError())
	pass := []string{courseflow.PathWithdrawStudent, courseflow.PathClaimInstructorArchives}
	require.Equal(t, append(pass, pass...), cfake.paths(), "two passes")
	var b courseflow.StudentBatchInput
	require.NoError(t, json.Unmarshal(cfake.calls[0].Body, &b))
	require.Equal(t, courseflow.ReasonSuspended, b.Reason)
	require.GreaterOrEqual(t, archives.Load(), int32(2))
	require.EqualValues(t, 3, published.Load(), "user_role_changed and one withdrawal per pass")
}
