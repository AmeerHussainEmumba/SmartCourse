// Package internalapi is the identity service's internal API: the steps the
// orchestrator calls to run the identity flows (ADR-0039): activating a pending
// user, changing a role, updating a profile and writing the committed token version
// to Redis. This one file holds every internal route and handler of the service and
// nothing else; the request and response types are in libs/contracts/identityflow,
// so the orchestrator never imports the service.
//
// A step is a business step, not table access: one POST runs one existing
// identity.Service method, in one transaction of the identity schema (the
// token-version write is the one Redis write, a service-owned cache), under the flow
// identity of the calling activity, so step.Run's stored result and lock stay
// here and a retried call returns the first answer. The routes are mounted on an
// internal listener that is never published to the host, behind the service token.
package internalapi

import (
	"context"

	"github.com/gin-gonic/gin"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/identityflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/step"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/server"
	"github.com/AmeerHussainEmumba/SmartCourse/services/identity/identity"
)

// Register mounts every internal route of the identity service on r. The caller
// passes a router that already has the token check (server.RequireToken). A route
// whose service is nil panics if a request reaches it, which the token tests rely
// on: a refused request must not run a step.
func Register(r gin.IRoutes, svc *identity.Service) {
	// ActivateUser moves a pending user to active and describes
	// identity.user_registered from the row (the first step of the registration and
	// of the first-admin bootstrap). An unknown user is a 404 rejection.
	r.POST(identityflow.PathActivateUser, server.Handle(func(ctx context.Context, f step.Flow, in identityflow.ActivateInput) (eventflow.Outcome, error) {
		ev, err := svc.DoActivateUser(ctx, f, in.UserID)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(map[string]string{"user_id": in.UserID.String()}, ev)
	}))
	// ChangeRole changes a user's role and status and bumps the token version in one
	// transaction; it returns the version the change committed (the workflow writes
	// it to Redis next) and the event. An unknown user and the last-admin guard are
	// rejections.
	r.POST(identityflow.PathChangeRole, server.Handle(func(ctx context.Context, f step.Flow, in identityflow.RoleChangeInput) (eventflow.Outcome, error) {
		v, ev, err := svc.DoChangeRole(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(v, ev)
	}))
	// UpdateProfile renames the user and describes identity.user_profile_updated.
	r.POST(identityflow.PathUpdateProfile, server.Handle(func(ctx context.Context, f step.Flow, in identityflow.ProfileInput) (eventflow.Outcome, error) {
		ev, err := svc.DoUpdateProfile(ctx, f, in)
		if err != nil {
			return eventflow.Outcome{}, err
		}
		return eventflow.NewOutcome(nil, ev)
	}))
	// SetTokenVersion writes a committed token version to Redis. It only ever raises
	// the stored value, so a repeat, or a stale one arriving late, changes nothing.
	// It is its own step so a Redis outage retries only this write, never the
	// committed role change.
	r.POST(identityflow.PathSetSessionVersion, server.Handle(func(ctx context.Context, _ step.Flow, in identityflow.TokenVersionInput) (identityflow.Empty, error) {
		return identityflow.Empty{}, svc.SeedTokenVersion(ctx, in.UserID, in.Version)
	}))
}
