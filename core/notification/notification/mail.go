package notification

import "github.com/AmeerHussainEmumba/SmartCourse/core/notification/clients/smtp"

// The mail types live with the SMTP client (clients/smtp); these aliases keep
// the notification package's names.
var ErrPermanent = smtp.ErrPermanent

type (
	Message      = smtp.Message
	Provider     = smtp.Provider
	ProviderFunc = smtp.ProviderFunc
)
