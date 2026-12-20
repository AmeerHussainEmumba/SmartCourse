# Changelog — libs/smtp

## [Unreleased]

- Fixed (2026-12-20, PR #67 review): a 5xx during the handshake (greeting, STARTTLS, AUTH, e.g. 535 after a password rotation) is retryable, not `ErrPermanent`; only replies to MAIL, RCPT and DATA are classified. Added `Message.BeforeSend`, called after the pool-slot wait and the dial, just before MAIL; its error stops the send unchanged and the connection goes back to the pool. `smtptest` gained `Greeting` and `FailAuth`.
- New module (2026-12-18, redesign PR 2): the SMTP client, `smtptest` and `sanitize` moved from `core/notification` so identity-worker can send its own links. Schema redesign PR 8: the client pools connections (`SMTP_POOL_SIZE`, `SMTP_POOL_IDLE_TIMEOUT`; RSET between messages, redial on error, idle timeout or stale connection) and has `Close`; `smtptest` answers RSET and counts connections.
