# libs/smtp

The SMTP client both mail senders use:
- notification-worker sends event mail;
- identity-worker sends the verification and reset links.

It moved here from `core/notification/clients/smtp` because services may not import each other. `sanitize` (display names and lines in headers) moved with it.

- `smtp_interface.go`: `Message`, `Provider`, and the error classification (`IsPermanent`): a 5xx reply is permanent, everything else is retryable.
- `smtp_client.go`: `New(cfg config.SMTPConfig, ...)`. It refuses credentials over a cleartext link, never falls back from STARTTLS to cleartext, neutralises header injection, refuses a recipient address with control characters, and has connect and send timeouts. Connections are pooled: at most `SMTP_POOL_SIZE` (default 4) are open, each handshaken (EHLO, STARTTLS, AUTH) once and reused with `RSET` between messages; a connection that saw an error is closed, one idle past `SMTP_POOL_IDLE_TIMEOUT` (default 30s) is redialled, and a stale one is replaced at `RSET`, before any of the message is sent. A send that finds every connection busy waits within its send timeout. `Close` QUITs the idle connections; each worker builds one client and closes it on shutdown.
- `smtptest`: an in-process SMTP server for tests (counts connections; `DropAfterMessage` simulates an idle drop).

Configured by `SMTP_*` (`libs/config/smtp.go`); the local stack uses Mailpit.
