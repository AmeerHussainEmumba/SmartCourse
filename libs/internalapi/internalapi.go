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
	"errors"
)

// Request headers of an internal call. They carry the identity of the workflow
// activity making the call, so the service can run the step exactly once per
// activity (step.Run keys its stored result on them) and stamp the actor and
// the trace on what the step produces.
const (
	HeaderWorkflowID = "X-Flow-Workflow-Id"
	HeaderRunID      = "X-Flow-Run-Id"
	HeaderActivityID = "X-Flow-Activity-Id"
	// HeaderStep is the activity's type name (the step), part of every event id.
	HeaderStep  = "X-Flow-Step"
	HeaderActor = "X-Actor-Id"
)

// CodeStepFailed is the code of a 422 answer: the step ran and failed with a
// reason the workflow may record (a fixed-vocabulary text, never raw error text).
// The call is retryable, as the activities were before they moved behind HTTP.
const CodeStepFailed = "step_failed"

// Identity is who is calling: one run of one activity of one workflow.
type Identity struct {
	WorkflowID string
	RunID      string
	ActivityID string
	// Step is the activity's type name; with WorkflowID it names the events.
	Step string
}

// Valid reports whether every part is set.
func (i Identity) Valid() bool {
	return i.WorkflowID != "" && i.RunID != "" && i.ActivityID != "" && i.Step != ""
}

// Key is the identity of the activity run: the same on every retry of it.
func (i Identity) Key() string { return i.WorkflowID + "/" + i.RunID + "/" + i.ActivityID }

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

// ErrUnauthorized is what token verification returns for any bad token. It never
// says why (a wrong signature, an unknown key id, an expired token, a wrong
// audience look the same to the caller), so it is no oracle.
var ErrUnauthorized = errors.New("internalapi: unauthorized")
