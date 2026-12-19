package identity_test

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
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/core/orchestrator/workflows/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventing"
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
	// children counts the publish workflows started.
	children int
}

func (s *stubs) ran(name string) { s.mu.Lock(); s.log = append(s.log, name); s.mu.Unlock() }

func newStubs(t *testing.T) *stubs {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	s := &stubs{env: suite.NewTestWorkflowEnvironment(), pub: &recPub{}}
	identity.Register(s.env)
	ev := &eventflow.Activities{Pub: s.pub}
	s.env.RegisterWorkflowWithOptions(eventflow.PublishEventWorkflow, workflow.RegisterOptions{Name: eventflow.PublishEventWorkflowName})
	s.env.RegisterActivityWithOptions(ev.PublishEvent, activity.RegisterOptions{Name: eventflow.ActivityPublishEvent})
	s.env.SetOnChildWorkflowStartedListener(func(*workflow.Info, workflow.Context, converter.EncodedValues) { s.children++ })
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

func activateIn() identityflow.ActivateInput { return identityflow.ActivateInput{UserID: uuid.New()} }

// Activation publishes the event the step described, through a detached publish.
// The workflow input is the user id alone.
func TestActivateUser_PublishesTheEvent(t *testing.T) {
	s := newStubs(t)
	in := activateIn()
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, got identityflow.ActivateInput) (eventflow.Outcome, error) {
		require.Equal(t, in.UserID, got.UserID)
		return eventflow.NewOutcome(map[string]string{"user_id": got.UserID.String()}, event("identity.user_registered", got.UserID))
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{"identity.user_registered"}, s.pub.types())
}

// Starting the activation again for a user that is already active (the sweeper
// starting a finished flow) describes no event, so nothing is published twice.
func TestActivateUser_AnAlreadyActiveUserPublishesNothing(t *testing.T) {
	s := newStubs(t)
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, got identityflow.ActivateInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(map[string]string{"user_id": got.UserID.String()}, nil)
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, activateIn())
	require.NoError(t, s.env.GetWorkflowError())
	require.Empty(t, s.pub.types())
}

// An unknown user is a rejection: no retry, no event, the caller decodes a 404.
func TestActivateUser_AnUnknownUserIsNotRetriedAndPublishesNothing(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityActivateUser, func(context.Context, identityflow.ActivateInput) (eventflow.Outcome, error) {
		calls++
		return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrNotFound)
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, activateIn())
	err := s.env.GetWorkflowError()
	require.Error(t, err)
	require.Equal(t, 1, calls)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(err), &ae)
	require.Equal(t, http.StatusNotFound, ae.HTTPStatus)
	require.Empty(t, s.pub.types())
}

// A database error is retried until the activity succeeds; the change is safe to
// repeat because the real activity returns its committed result on a retry.
func TestActivateUser_AnInfrastructureErrorIsRetried(t *testing.T) {
	s := newStubs(t)
	calls := 0
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, in identityflow.ActivateInput) (eventflow.Outcome, error) {
		calls++
		if calls < 3 {
			return eventflow.Outcome{}, eventflow.Fail(apperrors.ErrInternal.Wrap(errors.New("connection reset")))
		}
		return eventflow.NewOutcome(map[string]string{"user_id": in.UserID.String()}, event("identity.user_registered", in.UserID))
	})
	s.env.ExecuteWorkflow(identity.ActivateUserWorkflow, activateIn())
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, 3, calls)
	require.Len(t, s.pub.types(), 1)
}

// Nothing personal travels through Temporal: the inputs of both registration
// workflows serialise to the user id and nothing else (ADR-0038).
func TestRegistrationInputs_CarryOnlyTheUserID(t *testing.T) {
	id := uuid.New()
	for name, in := range map[string]any{"activate": identityflow.ActivateInput{UserID: id}, "bootstrap": identityflow.BootstrapInput{UserID: id}} {
		raw, err := json.Marshal(in)
		require.NoError(t, err, name)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(raw, &fields))
		require.Len(t, fields, 1, "%s input has fields besides the user id: %s", name, raw)
		require.Contains(t, fields, "UserID")
	}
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
	s.env.ExecuteWorkflow(identity.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: target, Role: "instructor", Status: "active"})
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
	s.env.ExecuteWorkflow(identity.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"})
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
	s.env.ExecuteWorkflow(identity.ChangeRoleWorkflow, identityflow.RoleChangeInput{TargetUserID: uuid.New(), Role: "student", Status: "active"})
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
	s.env.ExecuteWorkflow(identity.UpdateProfileWorkflow, identityflow.ProfileInput{UserID: uid, FullName: "New"})
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{"identity.user_profile_updated"}, s.pub.types())
}

// The first-admin bootstrap runs its steps in order, one event each: the account is
// registered, then promoted, then the token version is written (the activities run
// in that order), and the two events are handed to one publish in that order.
func TestBootstrapAdmin_RegistersThenPromotesThenWritesTheVersion(t *testing.T) {
	s := newStubs(t)
	in := identityflow.BootstrapInput{UserID: uuid.New()}
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, a identityflow.ActivateInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityActivateUser)
		require.Equal(t, in.UserID, a.UserID)
		return eventflow.NewOutcome(map[string]any{"ID": a.UserID}, event("identity.user_registered", a.UserID))
	})
	s.activity(identityflow.ActivityChangeRole, func(_ context.Context, c identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		s.ran(identityflow.ActivityChangeRole)
		require.Equal(t, "admin", c.Role)
		require.Equal(t, in.UserID, c.TargetUserID)
		return eventflow.NewOutcome(identityflow.RoleChanged{TokenVersion: 2}, event("identity.user_role_changed", c.TargetUserID))
	})
	s.activity(identityflow.ActivitySetSessionVersion, func(_ context.Context, v identityflow.TokenVersionInput) error {
		s.ran(identityflow.ActivitySetSessionVersion)
		require.Equal(t, int16(2), v.Version)
		return nil
	})
	s.env.ExecuteWorkflow(identity.BootstrapAdminWorkflow, in)
	require.NoError(t, s.env.GetWorkflowError())
	require.Equal(t, []string{identityflow.ActivityActivateUser, identityflow.ActivityChangeRole, identityflow.ActivitySetSessionVersion}, s.log)
	// Both events go out through ONE detached publish, in step order.
	require.Equal(t, []string{"identity.user_registered", "identity.user_role_changed"}, s.pub.types())
	require.Equal(t, 1, s.children)
}

func TestWorkflowIDs_NameTheRequestOrTheUserToActivate(t *testing.T) {
	u := uuid.New()
	require.Equal(t, identityflow.RoleChangeWorkflowID(u, "a"), identityflow.RoleChangeWorkflowID(u, "a"))
	require.NotEqual(t, identityflow.RoleChangeWorkflowID(u, "a"), identityflow.RoleChangeWorkflowID(u, "b"))
	require.NotEqual(t, identityflow.ProfileWorkflowID(u, "a"), identityflow.ProfileWorkflowID(u, "b"))
	require.Equal(t, "activate-"+u.String(), identityflow.ActivateWorkflowID(u))
}

// The activation commits in its own step: when the promotion then fails for good,
// the activation event is still handed off, or consumers would never learn of
// the active user. The promotion's error ends the workflow.
func TestBootstrapAdmin_APromotionFailureStillPublishesTheActivation(t *testing.T) {
	s := newStubs(t)
	in := identityflow.BootstrapInput{UserID: uuid.New()}
	s.activity(identityflow.ActivityActivateUser, func(_ context.Context, a identityflow.ActivateInput) (eventflow.Outcome, error) {
		return eventflow.NewOutcome(map[string]any{"ID": a.UserID}, event("identity.user_registered", a.UserID))
	})
	s.activity(identityflow.ActivityChangeRole, func(context.Context, identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		return eventflow.Outcome{}, eventflow.Fail(apperrors.New(http.StatusNotFound, "user_not_found", "No such user."))
	})
	set := 0
	s.activity(identityflow.ActivitySetSessionVersion, func(context.Context, identityflow.TokenVersionInput) error { set++; return nil })
	s.env.ExecuteWorkflow(identity.BootstrapAdminWorkflow, in)
	var ae *apperrors.AppError
	require.ErrorAs(t, eventflow.Decode(s.env.GetWorkflowError()), &ae)
	require.Equal(t, "user_not_found", ae.Code)
	require.Equal(t, []string{"identity.user_registered"}, s.pub.types())
	require.Equal(t, 1, s.children)
	require.Zero(t, set)
}
