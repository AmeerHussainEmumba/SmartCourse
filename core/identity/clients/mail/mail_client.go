package mail

import (
	"context"
	"fmt"
	"net/url"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/smtp"
)

// SMTPSender sends links through an SMTP provider (Mailpit locally). The link
// points at the frontend, which posts the token back to identity-api.
type SMTPSender struct {
	provider smtp.Provider
	baseURL  string
}

// NewSMTPSender returns a Sender over provider; baseURL is the frontend's
// address (APP_PUBLIC_URL).
func NewSMTPSender(provider smtp.Provider, baseURL string) *SMTPSender {
	return &SMTPSender{provider: provider, baseURL: baseURL}
}

// Send sends l. A permanent SMTP refusal is returned as is: the job gives up
// on it (smtp.IsPermanent) instead of retrying.
func (s *SMTPSender) Send(ctx context.Context, l Link) error {
	var path, subject, text string
	switch l.Kind {
	case KindVerify:
		path, subject = "/verify-email", "Confirm your SmartCourse account"
		text = "Open this link within 1 day to set your password and name and activate your account:\n\n%s\n\nIf you did not sign up, ignore this mail."
	case KindReset:
		path, subject = "/reset-password", "Reset your SmartCourse password"
		text = "Open this link within 1 hour to choose a new password:\n\n%s\n\nIf you did not ask for this, ignore this mail; your password stays as it is."
	default:
		return fmt.Errorf("mail: unknown kind %q", l.Kind)
	}
	link := s.baseURL + path + "?token=" + url.QueryEscape(l.Token)
	return s.provider.Send(ctx, smtp.Message{To: l.Email, Subject: subject, Text: fmt.Sprintf(text, link)})
}
