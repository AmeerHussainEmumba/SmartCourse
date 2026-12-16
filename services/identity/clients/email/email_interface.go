package email

import "context"

// Sender is identity's own email seam (RFC §4.4): identity never imports a
// notification package. Password-reset
// and verification emails are, per RFC §6.7/ADR-0014, ordinary Asynq
// delivery jobs, but no such sender is built: every wiring (identity-api,
// identity-worker, identity-admin) uses LoggingSender, so reset and
// verification mail is only logged and is never sent. Swapping in a real
// Asynq-backed implementation at wiring time (e.g.
// services/identity/cmd/identity-api/wire.go) is the only change needed;
// nothing in service.go changes.
type Sender interface {
	SendPasswordReset(ctx context.Context, toEmail, rawToken string) error
	SendEmailVerification(ctx context.Context, toEmail, rawToken string) error
}
