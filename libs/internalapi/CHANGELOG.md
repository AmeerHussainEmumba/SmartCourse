# Changelog — libs/internalapi

## [Unreleased]

- Pre-merge review fixes (2026-12-20): **breaking (wire)**: the token also binds the flow identity headers and `X-Actor-Id` (`Binding.Flow`, `Binding.Actor`, claims `wid`, `rid`, `aid`, `stp`, `act`; `claimsVersion` 2, a version 1 token is refused, no compatibility since nothing is deployed), so a captured token replayed with a new activity id or another actor is refused; `BindingOf(r, body)` is the binding of a received request and `RequireToken` uses it. A step's reserved-status refusal answered as 409 carries `original_status`, which `ErrorFromAnswer` restores (still final). `NewClient` refuses a base URL with a path or query. Key ids follow one pattern, `^[A-Za-z0-9_-]{1,32}$`, shared with `libs/config`.

- The token code moves to `token` (aliases stay in the root); new `plain` package: the token check and a JSON step handler with no Temporal dependency, for services whose steps need no stored result (analytics and notification in the stats check). `server.RequireToken` is `plain.RequireToken`.

- Redesign review fixes (2026-12-18): tokens carry a claims version and are bound to the request (`Token(audience, Binding)`, `Verify(token, Binding)`; `RequireToken` hashes the body and puts it back); `server.Handle` answers a step's 401/403/408/423/425/429 as a final 409.

- Redesign (2026-12-17): a signing key per receiving service (`NewSigner` takes one ring per audience; `NewClient` refuses an audience it has no key for) and an allowed-issuer list on `NewVerifier`; the `X-Flow-Step` header and `Identity.Step`; the client retries 408, 423, 425 and 429, keeps every other 4xx final, and logs an alert on 401/403.

- Used by `identity-api` (server) and the orchestrator (client) for the identity flows too (audience `identity`).

- New module (ADR-0039): service token, flow identity headers, pooled client with the status-to-error mapping, and a gin middleware and step handler.
