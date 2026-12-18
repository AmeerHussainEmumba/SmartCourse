package identity

import (
	"encoding/json"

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

// ChangeRoleWorkflow runs the ChangeRole step, the deciding step: identity
// re-reads the acting admin's authorization entry (in.ActorID), then locks the
// admins and the user, deletes the user's authorization entry (confirmed by
// the standby), commits the new role and status and describes
// identity.user_role_changed. No entry is written: the next request rebuilds it
// under the lock (sequence doc, flow 3). Freeing a suspended or deleted
// student's seats and archiving an instructor's live courses follow in a later
// part of the redesign build.
func ChangeRoleWorkflow(ctx workflow.Context, in identityflow.RoleChangeInput) (json.RawMessage, error) {
	return eventflow.Change(ctx, identityflow.ActivityChangeRole, in)
}

// BootstrapAdminWorkflow activates the first admin (identity.user_activated) and
// makes them an admin with the usual role-change step
// (identity.user_role_changed). The identity-admin CLI saved the user, pending
// and with the password it was given. Both events go to one detached publish,
// in that order: a consumer never sees the role change of a user it has not
// yet seen activated. If the promotion fails after the activation committed,
// user_activated is still handed off before the workflow returns the error.
func BootstrapAdminWorkflow(ctx workflow.Context, in identityflow.BootstrapInput) (json.RawMessage, error) {
	// Both inputs are the user id alone, so the bootstrap input converts directly.
	activated, err := eventflow.RunStep(ctx, identityflow.ActivityActivateUser, identityflow.ActivateInput(in))
	if err != nil {
		return nil, err
	}
	promoted, err := eventflow.RunStep(ctx, identityflow.ActivityChangeRole, identityflow.RoleChangeInput{TargetUserID: in.UserID, Role: "admin", Status: "active"})
	if err != nil {
		// The activation is committed even though the promotion was refused
		// (an active admin already exists) or the workflow was cancelled: its
		// event still goes out, on a context a cancellation does not stop.
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		if hErr := eventflow.HandOffOutcomes(dctx, activated); hErr != nil {
			workflow.GetLogger(ctx).Error("hand off user_activated after the promotion failed", "error", hErr)
		}
		return nil, err
	}
	if err := eventflow.HandOffOutcomes(ctx, activated, promoted); err != nil {
		return nil, err
	}
	return promoted.Result, nil
}
