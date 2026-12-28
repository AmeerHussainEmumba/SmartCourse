// Package internalapi is how the orchestrator reaches the steps a service owns
// (ADR-0039): a signed service token, the headers that carry a workflow
// activity's identity, and a small HTTP client that turns a step's answer into
// the error a Temporal activity returns. The server side (a gin middleware and a
// step handler) lives in internalapi/server.
//
// The contract is deliberately plain: HTTP/JSON, one POST per business step, a
// shared signing key. No mesh, no gRPC, no gateway.
package internalapi

import (
	"context"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/token"
)

// Request headers of an internal call (token.Header*). They carry the identity
// of the workflow activity making the call, so the service can run the step
// exactly once per activity (step.Run keys its stored result on them) and stamp
// the actor and the trace on what the step produces. The token binds them.
const (
	HeaderWorkflowID = token.HeaderWorkflowID
	HeaderRunID      = token.HeaderRunID
	HeaderActivityID = token.HeaderActivityID
	HeaderStep       = token.HeaderStep
	HeaderActor      = token.HeaderActor
)

// CodeStepFailed is the code of a 422 answer: the step ran and failed with a
// reason the workflow may record (a fixed-vocabulary text, never raw error text).
// The call is retryable, as the activities were before they moved behind HTTP.
const CodeStepFailed = "step_failed"

// Identity is who is calling: one run of one activity of one workflow
// (token.Identity, which the token binds).
type Identity = token.Identity

type identityKey struct{}

// WithIdentity returns ctx carrying id, for Client.Call to put in the headers.
func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// IdentityFrom returns the identity WithIdentity stored.
func IdentityFrom(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityKey{}).(Identity)
	return id, ok
}

// ErrUnauthorized is what token verification returns for any bad token
// (token.ErrUnauthorized).
var ErrUnauthorized = token.ErrUnauthorized
