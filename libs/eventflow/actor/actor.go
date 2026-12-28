// Package actor carries the authenticated user behind a piece of work in a
// context. It has no Temporal dependency, so a service that only verifies or
// forwards it (an internal API) does not link the Temporal SDK; eventflow's
// WithActor and ActorFrom are this package.
package actor

import (
	"context"

	"github.com/google/uuid"
)

type key struct{}

// With returns ctx carrying id as the user behind the work.
func With(ctx context.Context, id uuid.UUID) context.Context {
	return context.WithValue(ctx, key{}, id)
}

// From is the user behind the work running in ctx, if any.
func From(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(key{}).(uuid.UUID)
	return id, ok
}
