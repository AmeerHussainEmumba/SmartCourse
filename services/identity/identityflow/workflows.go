package identityflow

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
)

// Registry is the part of a Temporal worker Register needs.
type Registry interface {
	RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions)
}

// Register registers every workflow of this package under its contract name.
func Register(r Registry) {
	r.RegisterWorkflowWithOptions(ActivateUserWorkflow, workflow.RegisterOptions{Name: ActivateWorkflowName})
	r.RegisterWorkflowWithOptions(ChangeRoleWorkflow, workflow.RegisterOptions{Name: RoleChangeWorkflowName})
	r.RegisterWorkflowWithOptions(UpdateProfileWorkflow, workflow.RegisterOptions{Name: ProfileWorkflowName})
	r.RegisterWorkflowWithOptions(BootstrapAdminWorkflow, workflow.RegisterOptions{Name: BootstrapAdminWorkflowName})
}

// ActivateUserWorkflow completes a registration: the API has saved the user as
// pending (with its email-verification token) and started this workflow with the
// user id alone. ActivateUser moves the user to active and returns
// identity.user_registered, which is handed to a detached publish. Nobody waits on
// it: the sweeper starts it again for a user that stays pending.
func ActivateUserWorkflow(ctx workflow.Context, in ActivateInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, ActivityActivateUser, in)
}

// ChangeRoleWorkflow changes a user's role and status, then writes the new token
// version to Redis. ChangeRole commits the change, bumps token_version and returns
// identity.user_role_changed (handed off to a detached publish); SetTokenVersion
// then makes the revocation visible to every API. The request waits for both, as
// it did before workflows: the revocation must be live when the admin is told.
func ChangeRoleWorkflow(ctx workflow.Context, in RoleChangeInput) (json.RawMessage, error) {
	res, err := eventflow.Change(ctx, ActivityChangeRole, in)
	if err != nil {
		return nil, err
	}
	var changed RoleChanged
	if err := json.Unmarshal(res, &changed); err != nil {
		return nil, err
	}
	if err := setTokenVersion(ctx, in.TargetUserID, changed.TokenVersion); err != nil {
		return nil, err
	}
	return res, nil
}

// UpdateProfileWorkflow renames the user and hands off identity.user_profile_updated.
func UpdateProfileWorkflow(ctx workflow.Context, in ProfileInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, ActivityUpdateProfile, in)
}

// BootstrapAdminWorkflow activates the first admin's pending, verified account,
// then promotes it, in two steps with an event each, in that order.
func BootstrapAdminWorkflow(ctx workflow.Context, in BootstrapInput) (json.RawMessage, error) {
	// Both inputs are the user id alone, so the bootstrap input converts directly.
	if _, err := eventflow.Change(ctx, ActivityActivateUser, ActivateInput(in)); err != nil {
		return nil, err
	}
	res, err := eventflow.Change(ctx, ActivityChangeRole, RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
	if err != nil {
		return nil, err
	}
	var changed RoleChanged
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
	return workflow.ExecuteActivity(actx, ActivitySetSessionVersion, TokenVersionInput{UserID: userID, Version: version}).Get(ctx, nil)
}
