package activities

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi"
)

// Identity is the activities of the identity service's workflows (activate user,
// change role, update profile, bootstrap admin). Like Publish and Course, each is
// an HTTP call to a step the identity service owns (ADR-0039): none touches a
// database or Redis. The names, inputs and results are those of the activities these
// flows have always had, so the workflows are unchanged. A refusal comes back as the
// step's 4xx and is a non-retryable rejection with the original status and code
// (libs/internalapi maps it); a 5xx or a network error is retried by the workflow's
// retry policy.
type Identity struct {
	identity *internalapi.Client
}

// NewIdentity returns the identity flow activities calling the identity service
// through c.
func NewIdentity(c *internalapi.Client) *Identity { return &Identity{identity: c} }

func (a *Identity) call(ctx context.Context, path string, in any) (eventflow.Outcome, error) {
	var out eventflow.Outcome
	if err := a.identity.Call(ctx, path, in, &out); err != nil {
		return eventflow.Outcome{}, err
	}
	return out, nil
}

// ActivateUser is the database step of ActivateUserWorkflow and the first step of
// BootstrapAdminWorkflow.
func (a *Identity) ActivateUser(ctx context.Context, in identityflow.ActivateInput) (eventflow.Outcome, error) {
	return a.call(ctx, identityflow.PathActivateUser, in)
}

// ChangeRole is the database step of ChangeRoleWorkflow (and the second step of the
// bootstrap).
func (a *Identity) ChangeRole(ctx context.Context, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
	return a.call(ctx, identityflow.PathChangeRole, in)
}

// UpdateProfile is the database step of UpdateProfileWorkflow.
func (a *Identity) UpdateProfile(ctx context.Context, in identityflow.ProfileInput) (eventflow.Outcome, error) {
	return a.call(ctx, identityflow.PathUpdateProfile, in)
}

// SetTokenVersion writes a committed token version to Redis through the identity
// service, which owns that cache. It only raises the stored value, so it is safe to
// repeat.
func (a *Identity) SetTokenVersion(ctx context.Context, in identityflow.TokenVersionInput) error {
	var out identityflow.Empty
	return a.identity.Call(ctx, identityflow.PathSetSessionVersion, in, &out)
}
