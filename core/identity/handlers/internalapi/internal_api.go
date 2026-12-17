// Package internalapi is identity's internal API: the steps the orchestrator
// calls to run the identity workflows (ADR-0039). Each POST runs one step in
// one transaction of the identity schema, under the identity of the calling
// activity, so a retried call returns the first answer. The routes are mounted
// on an internal listener that is never published, behind the service token.
package internalapi

import (
	"context"

	"github.com/gin-gonic/gin"

	usersvc "github.com/AmeerHussainEmumba/SmartCourse/core/identity/services/user"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
)

// Register mounts every internal route on r, which already has the token check.
// With a nil service a request that gets through panics, which the token tests
// rely on: a refused request must not run a step.
func Register(r gin.IRoutes, svc *usersvc.Service) {
	// ActivateUser: pending (with a password) to active, and
	// identity.user_activated with the full row. An unknown user is a 404
	// refusal; an already active one changes nothing.
	r.POST(identityflow.PathActivateUser, server.Handle(func(ctx context.Context, f step.Flow, in identityflow.ActivateInput) (eventflow.Outcome, error) {
		ev, err := svc.DoActivate(ctx, f, in.UserID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(map[string]string{"user_id": in.UserID.String()}, ev)
	}))
	// ChangeRole: the deciding step of a role change (admins locked, user
	// locked, entry deleted and confirmed, role and status committed,
	// identity.user_role_changed). The last-admin guard is a 409 refusal.
	r.POST(identityflow.PathChangeRole, server.Handle(func(ctx context.Context, f step.Flow, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		res, err := svc.DoChangeRole(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(res.Result, res.Event)
	}))
}
