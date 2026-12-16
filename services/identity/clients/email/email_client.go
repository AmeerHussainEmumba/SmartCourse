// Package email is identity's client for sending its own mail: password-reset
// and email-verification links. email_interface.go is the seam the identity
// service codes against; email_client.go is the implementation wired today.
package email

import (
	"context"
	"log/slog"
)

// LoggingSender is the placeholder used by every wiring today: it logs what would have been
// sent instead of sending it. This is intentional, not an oversight — see
// the Sender doc comment in email_interface.go.
type LoggingSender struct{}

func (LoggingSender) SendPasswordReset(ctx context.Context, toEmail, rawToken string) error {
	slog.Info("would send password reset email", slog.String("to", toEmail))
	return nil
}

func (LoggingSender) SendEmailVerification(ctx context.Context, toEmail, rawToken string) error {
	slog.Info("would send email verification email", slog.String("to", toEmail))
	return nil
}
