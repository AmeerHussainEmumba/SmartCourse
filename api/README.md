# api/

The API contract — `openapi.yaml` (OpenAPI 3.0). This is the source of truth for what the HTTP API looks like (RFC §15.1); the root README's endpoint table and each module's README describe things in prose, but this file is what a client generator, a linter, or Postman would actually read.

## What's in here

- **`openapi.yaml`** — every public endpoint of the four HTTP services after the schema redesign: `identity-api` (signup by email link, login, refresh, logout, password reset, `/me`, `/admin/users`), `course-api` (categories, catalogue and search, authoring, publish, archive/unarchive/delete, enrollments, progress, certificates), `analytics-api` (`/analytics/*`, counted on read) and `audit-api` (`/admin/failed-events`, `/admin/audit-log`), with request/response schemas, error codes, the 202 flows and keyset pagination. Every call that starts a workflow answers 202 at once with a `Location` header naming its status read, and the status read answers 200 with the current state (owner decision 2026-12-28; ADR in `docs/adr/smartcourse-adr.md`). The status reads added for this are `GET /enrollments/{id}` (now also pending, rejected, failed, withdrawing), `GET /enrollments/{id}/progress` (status, course_completed), `GET /courses/{id}/students/{studentId}`, `GET /admin/categories/{id}` and `GET /admin/users/{id}/role-changes/{requestId}`. `POST /auth/verify-email/confirm` answers 202 with no `Location`; its status read is login. An endpoint not listed here isn't built. Not in this contract: the internal step APIs that the orchestrator calls with request-bound HMAC tokens (course, identity, analytics and notification), the internal `/metrics` and `/health/*` listeners, the public `/health/live` and `/health/ready` routes, and the Kafka event contracts (`libs/events`). `notification-worker`, `orchestrator-worker` and every `*-worker` have no public HTTP API.

## Keeping it current

This file is grown alongside the code, module by module — not written once and left to drift. When you add or change an endpoint (routes in `core/<service>/controllers`, bodies in `core/<service>/api/v1`), update the matching path here in the same change. A contract that doesn't match the code is worse than no contract, because it actively misleads.

## Why it's not generated from code

Some frameworks generate OpenAPI from route annotations automatically. This project writes it by hand deliberately: the contract is a design artifact worth thinking about explicitly (what's optional, what error codes exist, what a client actually needs), not a byproduct of whatever the code happens to do.

## `servers`: four absolute URLs and one relative

Four absolute URLs — `http://localhost:8090/api/v1` (identity-api), `:8091` (course-api), `:8092` (analytics-api), `:8093` (audit-api) — plus one relative, `/api/v1`. A browser-hosted tool reading this file from its own origin (Swagger UI) has no "relative to here" to resolve a relative URL against, so it needs absolute ones. Each path also repeats its own service as a path-level `servers` list (through YAML anchors), so "Execute" fires at the right port without picking one in the dropdown. The relative entry stays for when this spec is ever served from the same origin as the API itself, which isn't true of any local dev tool today.

## Actually calling the API from this file, not just reading it

`docker-compose.yml`'s `core` profile includes a Swagger UI container (`make dev-core` starts it) reading this file live — **http://localhost:8089**. Its "Execute" button fires real requests at whichever server is selected in the dropdown. That only works cross-origin because `env.example`'s `CORS_ALLOWED_ORIGINS` default includes `http://localhost:8089`, and identity-api, course-api and analytics-api read that same config value — change that port here and in `docker-compose.yml`'s `swagger-ui` service together, or the browser silently blocks every "Execute" click with no indication why (RFC §11.9's deny-by-default CORS policy doing exactly what it's for). Postman doesn't have this problem — it isn't a browser, so CORS doesn't apply — just File → Import this file directly. **`audit-api` has no CORS policy** (`core/audit/README.md`), so Swagger UI's "Execute" against the `/admin/failed-events` and `/admin/audit-log` routes is blocked by the browser; call those with Postman, curl or the E2E harness, with an admin bearer token.
