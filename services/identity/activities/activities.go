// Package activities holds the Temporal activities of the identity workflows
// (identityflow): thin wrappers over identity.Service that give each database step
// a result Temporal can carry and a rejection Temporal will not retry. They run in
// identity-worker.
package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identityflow"
)

// Activities wraps the identity service. Each method does nothing but forward, so
// the service stays free of a Temporal SDK import and is exercised the same way by
// its integration tests.
type Activities struct {
	svc *identity.Service
}

// New returns the activities over svc.
func New(svc *identity.Service) *Activities { return &Activities{svc: svc} }

// ActivateUser is the database step of identityflow.ActivateUserWorkflow (and the
// first step of BootstrapAdminWorkflow): it activates a pending user and returns
// the event it described. An unknown user ends the workflow without retry
// (eventflow.Fail).
func (a *Activities) ActivateUser(ctx context.Context, in identityflow.ActivateInput) (eventflow.Outcome, error) {
	ev, err := a.svc.DoActivateUser(ctx, eventflow.FlowOf(ctx), in.UserID)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	return eventflow.NewOutcome(map[string]string{"user_id": in.UserID.String()}, ev)
}

// ChangeRole is the database step of identityflow.ChangeRoleWorkflow. An unknown
// user and the last-admin guard end the workflow without retry.
func (a *Activities) ChangeRole(ctx context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
	v, ev, err := a.svc.DoChangeRole(ctx, eventflow.FlowOf(ctx), in)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	return eventflow.NewOutcome(v, ev)
}

// UpdateProfile is the database step of identityflow.UpdateProfileWorkflow.
func (a *Activities) UpdateProfile(ctx context.Context, in identityflow.ProfileInput) (eventflow.Outcome, error) {
	ev, err := a.svc.DoUpdateProfile(ctx, eventflow.FlowOf(ctx), in)
	if err != nil {
		return eventflow.Outcome{}, eventflow.Fail(err)
	}
	return eventflow.NewOutcome(nil, ev)
}

// SetTokenVersion writes a committed token version to Redis. It only raises the
// stored value, so it is safe to repeat.
func (a *Activities) SetTokenVersion(ctx context.Context, in identityflow.TokenVersionInput) error {
	return a.svc.SeedTokenVersion(ctx, in.UserID, in.Version)
}
