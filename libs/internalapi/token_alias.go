package internalapi

import "github.com/AmeerHussainEmumba/SmartCourse/libs/internalapi/token"

// The request-bound service token lives in package token (no Temporal
// dependency, so a service that only verifies tokens stays small); these are
// its names here for the callers that already use them.
type (
	Claims   = token.Claims
	Binding  = token.Binding
	KeyRing  = token.KeyRing
	Signer   = token.Signer
	Verifier = token.Verifier
)

// DefaultTokenTTL is token.DefaultTokenTTL.
const DefaultTokenTTL = token.DefaultTokenTTL

// BindingOf is token.BindingOf: the Binding of a received request.
var BindingOf = token.BindingOf

// NewSigner and NewVerifier are package token's.
var (
	NewSigner   = token.NewSigner
	NewVerifier = token.NewVerifier
)
