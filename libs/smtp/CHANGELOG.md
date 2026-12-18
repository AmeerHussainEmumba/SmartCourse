# Changelog — libs/smtp

## [Unreleased]

- New module (2026-12-18, redesign PR 2): the SMTP client, `smtptest` and `sanitize` moved from `core/notification` so identity-worker can send its own links. Schema redesign PR 8: the client pools connections (`SMTP_POOL_SIZE`, `SMTP_POOL_IDLE_TIMEOUT`; RSET between messages, redial on error, idle timeout or stale connection) and has `Close`; `smtptest` answers RSET and counts connections.
