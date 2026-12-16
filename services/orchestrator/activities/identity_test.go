package activities_test

import (
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	identitywf "github.com/AmeerHussainEmumba/SmartCourse/services/orchestrator/workflows/identity"
)

// What this file checks: the identity flows' activities are thin HTTP clients of the
// identity internal API (ADR-0039), run inside the real workflows in Temporal's test
// environment. Each step is called with the identity of the activity that made the
// call, a refusal (4xx) is a non-retryable rejection with the original status and
// code, a 5xx is retried until the step answers, the Redis token-version write is
// its own step after the committed role change, and the events the steps describe
// are handed to the publish workflow.

func runIdentity(t *testing.T, fake *fakeCourse, c identityActs, wf any, in any) (*testsuite.TestWorkflowEnvironment, *atomic.Int32) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	identitywf.Register(env)
	reg := func(name string, fn any) { env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name}) }
	reg(identityflow.ActivityActivateUser, c.ActivateUser)
	reg(identityflow.ActivityChangeRole, c.ChangeRole)
	reg(identityflow.ActivityUpdateProfile, c.UpdateProfile)
	reg(identityflow.ActivitySetSessionVersion, c.SetTokenVersion)
	env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflowOptions(eventflow.PublishEventWorkflowName))
	published := &atomic.Int32{}
	env.RegisterActivityWithOptions(func(eventflow.EventInput) error { published.Add(1); return nil }, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	_ = fake
	env.ExecuteWorkflow(wf, in)
	return env, published
}

func roleChangedOutcome(t *testing.T, version int16, ev *eventflow.EventInput) string {
	t.Helper()
	return outcomeJSON(t, identityflow.RoleChanged{TokenVersion: version}, ev)
}

func TestIdentityFlows_ActivateAndProfileCallTheirStepOnceAndPublishTheEvent(t *testing.T) {
	uid := uuid.New()
	for _, f := range []struct {
		name string
		wf   any
		path string
		in   any
	}{
		{"activate user", identitywf.ActivateUserWorkflow, identityflow.PathActivateUser, identityflow.ActivateInput{UserID: uid}},
		{"update profile", identitywf.UpdateProfileWorkflow, identityflow.PathUpdateProfile, identityflow.ProfileInput{UserID: uid, FullName: "New Name"}},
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

// The role change waits for the Redis write: the committed token version goes to
// its own step, after the database step.
func TestIdentityFlows_ChangeRoleWritesTheCommittedTokenVersionAsItsOwnStep(t *testing.T) {
	uid := uuid.New()
	fake, c := newFakeClient(t, "identity", nil)
	fake.answers = map[string]answer{
		identityflow.PathChangeRole:        {200, roleChangedOutcome(t, 3, eventOf("identity.user_role_changed"))},
		identityflow.PathSetSessionVersion: {200, `{}`},
	}
	env, published := runIdentity(t, fake, newIdentityActs(c), identitywf.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uid, Role: "instructor", Status: "active"})

	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{identityflow.PathChangeRole, identityflow.PathSetSessionVersion}, fake.paths())
	var in identityflow.TokenVersionInput
	require.NoError(t, json.Unmarshal(fake.calls[1].Body, &in))
	require.Equal(t, identityflow.TokenVersionInput{UserID: uid, Version: 3}, in)
	require.EqualValues(t, 1, published.Load())
}

// The Redis write has its own retries: a Redis outage retries only that step, never
// the committed role change.
func TestIdentityFlows_ATokenVersionFailureRetriesOnlyThatStep(t *testing.T) {
	fake, c := newFakeClient(t, "identity", nil)
	fake.answers = map[string]answer{
		identityflow.PathChangeRole:        {200, roleChangedOutcome(t, 2, eventOf("identity.user_role_changed"))},
		identityflow.PathSetSessionVersion: {200, `{}`},
	}
	fake.fail5xx = map[string]int{identityflow.PathSetSessionVersion: 2}
	env, _ := runIdentity(t, fake, newIdentityActs(c), identitywf.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "admin", Status: "active"})

	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{identityflow.PathChangeRole, identityflow.PathSetSessionVersion, identityflow.PathSetSessionVersion, identityflow.PathSetSessionVersion}, fake.paths(),
		"the database step ran once, the token-version step was retried")
}

// The first-admin bootstrap is the registration's activation, then the promotion to
// admin, then the Redis write, each with its own event.
func TestIdentityFlows_BootstrapRunsActivateThenChangeRoleThenTheTokenVersion(t *testing.T) {
	uid := uuid.New()
	fake, c := newFakeClient(t, "identity", nil)
	fake.answers = map[string]answer{
		identityflow.PathActivateUser:      {200, outcomeJSON(t, map[string]string{"user_id": uid.String()}, eventOf("identity.user_registered"))},
		identityflow.PathChangeRole:        {200, roleChangedOutcome(t, 2, eventOf("identity.user_role_changed"))},
		identityflow.PathSetSessionVersion: {200, `{}`},
	}
	env, published := runIdentity(t, fake, newIdentityActs(c), identitywf.BootstrapAdminWorkflow, identityflow.BootstrapInput{UserID: uid})

	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{identityflow.PathActivateUser, identityflow.PathChangeRole, identityflow.PathSetSessionVersion}, fake.paths())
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
		{"profile of an unknown user", identitywf.UpdateProfileWorkflow, identityflow.ProfileInput{UserID: uuid.New(), FullName: "x"}, identityflow.PathUpdateProfile, 404, "not_found"},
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
	fake.answers = map[string]answer{identityflow.PathActivateUser: {200, outcomeJSON(t, nil, eventOf("identity.user_registered"))}}
	fake.fail5xx = map[string]int{identityflow.PathActivateUser: 2}
	env, published := runIdentity(t, fake, newIdentityActs(c), identitywf.ActivateUserWorkflow, identityflow.ActivateInput{UserID: uid})

	require.NoError(t, env.GetWorkflowError(), "two 500s then an answer ends well")
	require.Len(t, fake.paths(), 3)
	require.EqualValues(t, 1, published.Load())
}
