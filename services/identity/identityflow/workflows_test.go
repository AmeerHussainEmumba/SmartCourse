package identityflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identityflow"
)

// recPub is a eventing.Publisher that records what the publish step sends.
type recPub struct {
	mu   sync.Mutex
	evts []eventing.DecodedEvent
}

func (p *recPub) Publish(_ context.Context, e eventing.DecodedEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.evts = append(p.evts, e)
	return nil
}

func (p *recPub) types() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, e := range p.evts {
		out = append(out, e.EventType)
	}
	return out
}

// stubs is a Temporal test environment with the identity workflows, the publish
// workflow and activity, and stub identity activities registered BY NAME, as
// identity-worker registers the real ones: this package has no access to them.
type stubs struct {
	env *testsuite.TestWorkflowEnvironment
	pub *recPub
	mu  sync.Mutex
	log []string // activity names, in the order they ran
}

func (s *stubs) ran(name string) { s.mu.Lock(); s.log = append(s.log, name); s.mu.Unlock() }

func newStubs(t *testing.T) *stubs {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	s := &stubs{env: suite.NewTestWorkflowEnvironment(), pub: &recPub{}}
	identityflow.Register(s.env)
	ev := &eventflow.Activities{Pub: s.pub}
	s.env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	s.env.RegisterActivityWithOptions(ev.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	return s
}

func (s *stubs) activity(name string, fn any) {
	s.env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
}

func event(typ string, id uuid.UUID) *eventflow.EventInput {
	return &eventflow.EventInput{
		EventID: uuid.New(), EventType: typ, AggregateType: "user", AggregateID: id, SchemaVersion: 1,
		Payload: []byte(`{}`), OccurredAt: time.Now().UTC(), Seq: 1,
	}
}

func registerIn() identityflow.RegisterInput {
	id := uuid.New()
	return identityflow.RegisterInput{UserID: id, Email: "a@example.com", PasswordHash: "$argon2id$x", FullName: "A", VerifyTokenHash: []byte{1, 2}, VerifyExpiresAt: time.Now().Add(time.Hour)}
}

// Registration returns the user to the waiting request and hands the event to a
// detached publish.
func TestRegisterUser_ReturnsTheUserAndPublishesTheEvent(t *testing.T) {
	s := newStubs(t)
	in := registerIn()
	s.activity(identityflow.ActivityRegisterUser, func(_ context.Context, got identityflow.RegisterInput) (eventflow.Outcome, error) {
		require.Equal(t, in.UserID, got.UserID)
		return eventflow.NewOutcome(map[string]any{"ID": got.UserID, "Email": got.Email}, event("identity.user_registered", got.UserID))
	})
	s.env.ExecuteWorkflow(identityflow.RegisterUserWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	var out json.RawMessage
	require.NoError(t, s.env.GetWorkflowResult(&out))
	require.Contains(t, string(out), "a@example.com")
	require.Equal(t, []string{"identity.user_registered"}, s.pub.types())
}

// A taken email is a rejection: no retry, no event, and the caller decodes the same
// 409 the transaction always returned.
func TestRegisterUser_ATakenEmailIsNotRetriedAndPublishesNothing(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityRegisterUser, func(context.Context, identityflow.RegisterInput) (eventflow.Outcome, error) {
		calls++
		return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusConflict, "email_taken", "An account with this email already exists."))
	})
	s.env.ExecuteWorkflow(identityflow.RegisterUserWorkflow, registerIn())
	err := s.env.GetWorkflowError()
	require.Error(t, err)
	require.Equal(t, 1, calls)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(err), &ae)
	require.Equal(t, "email_taken", ae.Code)
	require.Equal(t, http.StatusConflict, ae.HTTPStatus)
	require.Empty(t, s.pub.types())
}

// A database error is retried until the activity succeeds; the change is safe to
// repeat because the real activity returns its committed result on a retry.
func TestRegisterUser_AnInfrastructureErrorIsRetried(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityRegisterUser, func(_ context.Context, in identityflow.RegisterInput) (eventflow.Outcome, error) {
		calls++
		if calls < 3 {
			return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrInternal.Wrap(errors.New("connection reset")))
		}
		return eventflow.NewOutcome(map[string]any{"ID": in.UserID}, event("identity.user_registered", in.UserID))
	})
	s.env.ExecuteWorkflow(identityflow.RegisterUserWorkflow, registerIn())
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, 3, calls)
	require.Len(t, s.pub.types(), 1)
}

// A role change commits, hands off its event, then writes the committed token
// version to Redis, and the request waits for all of it.
func TestChangeRole_WritesTheCommittedTokenVersionAfterTheChange(t *testing.T) {
	s := newStubs(t)
	target := uuid.New()
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityChangeRole)
		return eventflow.NewOutcome(identityflow.RoleChanged{TokenVersion: 7}, event("identity.user_role_changed", in.TargetUserID))
	})
	var gotSet identityflow.TokenVersionInput
	s.activity(identityflow.ActivitySetSessionVersion, func(_ context.Context, in identityflow.TokenVersionInput) error {
		s.ran(identityflow.ActivitySetSessionVersion)
		gotSet = in
		return nil
	})
	s.env.ExecuteWorkflow(identityflow.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: target, Role: "instructor", Status: "active"})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{identityflow.ActivityChangeRole, identityflow.ActivitySetSessionVersion}, s.log)
	require.Equal(t, identityflow.TokenVersionInput{UserID: target, Version: 7}, gotSet)
	require.Equal(t, []string{"identity.user_role_changed"}, s.pub.types())
}

// A Redis failure is retried without limit and the workflow completes when it
// recovers: a revoked token must not stay valid because Redis blinked.
func TestChangeRole_ARedisFailureIsRetriedUntilItSucceeds(t *testing.T) {
	s := newStubs(t)
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(identityflow.RoleChanged{TokenVersion: 3}, event("identity.user_role_changed", in.TargetUserID))
	})
	calls := 0
	s.activity(identityflow.ActivitySetSessionVersion, func(context.Context, identityflow.TokenVersionInput) error {
		calls++
		if calls < 5 {
			return errors.New("redis: connection refused")
		}
		return nil
	})
	s.env.ExecuteWorkflow(identityflow.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, 5, calls)
}

// The last-admin guard and an unknown user end the workflow before any Redis
// write or event.
func TestChangeRole_ARejectionWritesNoRedisKeyAndPublishesNothing(t *testing.T) {
	s := newStubs(t)
	s.activity(identityflow.ActivityChangeRole, func(context.Context, identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusConflict, "last_admin", "This change would leave the platform without an active admin."))
	})
	set := 0
	s.activity(identityflow.ActivitySetSessionVersion, func(context.Context, identityflow.TokenVersionInput) error { set++; return nil })
	s.env.ExecuteWorkflow(identityflow.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"})
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(s.env.GetWorkflowError()), &ae)
	require.Equal(t, "last_admin", ae.Code)
	require.Zero(t, set)
	require.Empty(t, s.pub.types())
}

func TestUpdateProfile_PublishesTheEvent(t *testing.T) {
	s := newStubs(t)
	uid := uuid.New()
	s.activity(identityflow.ActivityUpdateProfile, func(_ context.Context, in identityflow.ProfileInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(nil, event("identity.user_profile_updated", in.UserID))
	})
	s.env.ExecuteWorkflow(identityflow.UpdateProfileWorkflow, identityflow.ProfileInput{UserID: uid, FullName: "New"})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{"identity.user_profile_updated"}, s.pub.types())
}

// The first-admin bootstrap runs its steps in order, one event each: the account is
// registered, then promoted, then the token version is written.
func TestBootstrapAdmin_RegistersThenPromotesThenWritesTheVersion(t *testing.T) {
	s := newStubs(t)
	in := identityflow.BootstrapInput{Register: registerIn()}
	in.Register.EmailVerified = true
	s.activity(identityflow.ActivityRegisterUser, func(_ context.Context, r identityflow.RegisterInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityRegisterUser)
		require.True(t, r.EmailVerified)
		return eventflow.NewOutcome(map[string]any{"ID": r.UserID}, event("identity.user_registered", r.UserID))
	})
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, c identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityChangeRole)
		require.Equal(t, "admin", c.Role)
		require.Equal(t, in.Register.UserID, c.TargetUserID)
		return eventflow.NewOutcome(identityflow.RoleChanged{TokenVersion: 2}, event("identity.user_role_changed", c.TargetUserID))
	})
	s.activity(identityflow.ActivitySetSessionVersion, func(_ context.Context, v identityflow.TokenVersionInput) error {
		s.ran(identityflow.ActivitySetSessionVersion)
		require.Equal(t, int16(2), v.Version)
		return nil
	})
	s.env.ExecuteWorkflow(identityflow.BootstrapAdminWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{identityflow.ActivityRegisterUser, identityflow.ActivityChangeRole, identityflow.ActivitySetSessionVersion}, s.log)
	require.Equal(t, []string{"identity.user_registered", "identity.user_role_changed"}, s.pub.types())
}

func TestWorkflowIDs_NameTheRequestNotTheUser(t *testing.T) {
	u := uuid.New()
	require.Equal(t, identityflow.RoleChangeWorkflowID(u, "a"), identityflow.RoleChangeWorkflowID(u, "a"))
	require.NotEqual(t, identityflow.RoleChangeWorkflowID(u, "a"), identityflow.RoleChangeWorkflowID(u, "b"))
	require.NotEqual(t, identityflow.ProfileWorkflowID(u, "a"), identityflow.ProfileWorkflowID(u, "b"))
	require.Equal(t, "register-"+u.String(), identityflow.RegisterWorkflowID(u))
}
