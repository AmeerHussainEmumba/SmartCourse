// Package mail sends identity's two kinds of mail: the verification link and
// the password-reset link. identity-worker sends them from a queued job, after
// the transaction that made the link committed, so no request waits for SMTP.
package mail

import "context"

// Kind is the kind of link.
type Kind string

const (
	KindVerify Kind = "verify"
	KindReset  Kind = "reset"
)

// Link is one mail to send.
type Link struct {
	Kind  Kind
	Email string
	Token string
}

// Sender sends a link.
type Sender interface {
	Send(ctx context.Context, l Link) error
}

// SenderFunc adapts a function to Sender.
type SenderFunc func(ctx context.Context, l Link) error

// Send calls f.
func (f SenderFunc) Send(ctx context.Context, l Link) error { return f(ctx, l) }
