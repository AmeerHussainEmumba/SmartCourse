package identity

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	identityflow "github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers every workflow of this package under its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(ActivateUserWorkflow, workflow.RegisterOptions{Name: identityflow.ActivateWorkflowName})
	r.RegisterWorkflowWithOptions(ChangeRoleWorkflow, workflow.RegisterOptions{Name: identityflow.RoleChangeWorkflowName})
	r.RegisterWorkflowWithOptions(UpdateProfileWorkflow, workflow.RegisterOptions{Name: identityflow.ProfileWorkflowName})
	r.RegisterWorkflowWithOptions(BootstrapAdminWorkflow, workflow.RegisterOptions{Name: identityflow.BootstrapAdminWorkflowName})
}

// ActivateUserWorkflow completes a registration: the API has saved the user as
// pending (with its email-verification token) and started this workflow with the
// user id alone. ActivateUser moves the user to active and returns
// identity.user_registered, which is handed to a detached publish. Nobody waits on
// it: the sweeper starts it again for a user that stays pending.
func ActivateUserWorkflow(ctx workflow.Context, in identityflow.ActivateInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, identityflow.ActivityActivateUser, in)
}

// ChangeRoleWorkflow changes a user's role and status, then writes the new token
// version to Redis. ChangeRole commits the change, bumps token_version and returns
// identity.user_role_changed (handed off to a detached publish); SetTokenVersion
// then makes the revocation visible to every API. The request waits for both, as
// it did before workflows: the revocation must be live when the admin is told.
func ChangeRoleWorkflow(ctx workflow.Context, in identityflow.RoleChangeInput) (json.RawMessage, error) {
	res, err := eventflow.Change(ctx, identityflow.ActivityChangeRole, in)
	if err != nil {
		return nil, err
	}
	var changed identityflow.RoleChanged
	if err := json.Unmarshal(res, &changed); err != nil {
		return nil, err
	}
	if err := setTokenVersion(ctx, in.TargetUserID, changed.TokenVersion); err != nil {
		return nil, err
	}
	return res, nil
}

// UpdateProfileWorkflow renames the user and hands off identity.user_profile_updated.
func UpdateProfileWorkflow(ctx workflow.Context, in identityflow.ProfileInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, identityflow.ActivityUpdateProfile, in)
}

// BootstrapAdminWorkflow activates the first admin's pending, verified account,
// then promotes it, in two steps with an event each, and hands both events to
// one detached publish, in that order: a consumer never sees the role change of
// a user it has not yet seen activated. If the promotion fails for good after the
// activation committed, the activation event is still handed off on its own.
func BootstrapAdminWorkflow(ctx workflow.Context, in identityflow.BootstrapInput) (json.RawMessage, error) {
	// Both inputs are the user id alone, so the bootstrap input converts directly.
	activated, err := eventflow.RunStep(ctx, identityflow.ActivityActivateUser, identityflow.ActivateInput(in))
	if err != nil {
		return nil, err
	}
	promoted, err := eventflow.RunStep(ctx, identityflow.ActivityChangeRole, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
	if err != nil {
		// The activation is committed: its event must still go out, or consumers
		// never learn of an active user. A handoff failure wins, being the worse.
		if herr := eventflow.HandOffOutcomes(ctx, activated); herr != nil {
			return nil, herr
		}
		return nil, err
	}
	if err := eventflow.HandOffOutcomes(ctx, activated, promoted); err != nil {
		return nil, err
	}
	res := promoted.Result
	var changed identityflow.RoleChanged
	if err := json.Unmarshal(res, &changed); err != nil {
		return nil, err
	}
	if err := setTokenVersion(ctx, in.UserID, changed.TokenVersion); err != nil {
		return nil, err
	}
	return res, nil
}

// setTokenVersion runs the Redis write with the same unlimited, quickly capped
// retry as a database change: it is idempotent (the activity only ever raises the
// stored version), and giving up would leave a revoked token valid.
func setTokenVersion(ctx workflow.Context, userID uuid.UUID, version int16) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, RetryPolicy: eventflow.ChangeRetry})
	return workflow.ExecuteActivity(actx, identityflow.ActivitySetSessionVersion, identityflow.TokenVersionInput{UserID: userID, Version: version}).Get(ctx, nil)
}
