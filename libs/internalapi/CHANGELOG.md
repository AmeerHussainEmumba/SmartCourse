# Changelog — libs/internalapi

## [Unreleased]

- Used by `identity-api` (server) and the orchestrator (client) for the identity flows too (audience `identity`).

- New module (ADR-0039): service token, flow identity headers, pooled client with the status-to-error mapping, and a gin middleware and step handler.
