# libs/smtp

The SMTP client both mail senders use:
- notification-worker sends event mail;
- identity-worker sends the verification and reset links.

It moved here from `core/notification/clients/smtp` because services may not import each other. `sanitize` (display names and lines in headers) moved with it.

- `smtp_interface.go`: `Message`, `Provider`, and the error classification (`IsPermanent`): a 5xx reply is permanent, everything else is retryable.
- `smtp_client.go`: `New(cfg config.SMTPConfig, ...)`. It refuses credentials over a cleartext link, never falls back from STARTTLS to cleartext, neutralises header injection, refuses a recipient address with control characters, and has connect and send timeouts.
- `smtptest`: an in-process SMTP server for tests.

Configured by `SMTP_*` (`libs/config/smtp.go`); the local stack uses Mailpit.
