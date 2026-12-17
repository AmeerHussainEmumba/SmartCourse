# Changelog — libs/internalapi

## [Unreleased]

- Redesign (2026-12-17): a signing key per receiving service (`NewSigner` takes one ring per audience; `NewClient` refuses an audience it has no key for) and an allowed-issuer list on `NewVerifier`; the `X-Flow-Step` header and `Identity.Step`; the client retries 408, 423, 425 and 429, keeps every other 4xx final, and logs an alert on 401/403.

- Used by `identity-api` (server) and the orchestrator (client) for the identity flows too (audience `identity`).

- New module (ADR-0039): service token, flow identity headers, pooled client with the status-to-error mapping, and a gin middleware and step handler.
