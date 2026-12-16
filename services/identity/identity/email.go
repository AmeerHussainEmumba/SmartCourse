package identity

import "github.com/AmeerHussainEmumba/SmartCourse/services/identity/clients/email"

// The email seam lives with its client (clients/email); these aliases keep the
// identity package's names.
type (
	EmailSender        = email.Sender
	LoggingEmailSender = email.LoggingSender
)
