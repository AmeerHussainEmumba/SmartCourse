# libs — shared kernel

Everything every service is allowed to depend on (RFC §4.3). Services import only `libs/*`; no service imports another service's code (ADR-0033, `docs/plans/microservices-split.md`). Nothing in here knows about courses, enrollments, or students — if a change here needs to know what a "course" is, it belongs in a domain module instead.

This used to be one package tree, `internal/platform/`. Each directory here is now its **own Go module** (`github.com/AmeerHussainEmumba/SmartCourse/libs/<name>`, its own `go.mod`), so that different people can own different libraries and a library only declares the third-party dependencies it actually uses. See `docs/plans/module-split.md`.

## How the modules fit together

- Dependencies between libraries form a DAG with no cycles. Non-test imports today (verify with `grep` or `scripts/check-module-graph.sh`; `go.mod` files also list test-only edges such as `testenv`): `httpx → errors`, `router → httpx`, `auth → config, errors, httpx`, `ratelimit → errors, httpx`, `idempotency → errors, httpx`, `cache → config`, `db → config`, `smtp → config`, `infra → cache, config, db, router, telemetry` (and its `infra/observe` sub-package), `runtime → config, infra/observe, logging`, `temporal → config, eventflow, telemetry`, `eventing → logging`, `eventflow → errors, eventing, telemetry`, `internalapi → errors, eventflow, httpx`, `asynqx → logging, telemetry`, `eventbus → config, events, eventing, kafka, logging, telemetry`, `jobs → asynqx, idempotency`, `testenv → config, db`. `errors`, `config`, `contracts`, `logging`, `events`, `kafka`, `mongostore`, and `telemetry` import no sibling. `testenv` is imported only by tests.
- A library's `go.mod` lists a `replace` for **every** sibling library it depends on, including indirect ones, because Go does not inherit `replace` directives from dependencies. When you add an import of another library, add its `require` and `replace` lines (and those of anything it depends on) to your module's `go.mod`, then run `go mod tidy` with `GOWORK=off`.
- `go.work` at the repo root lists every module for local development. CI and the Dockerfiles build with `GOWORK=off`, so a missing `replace` fails there even if it works on your machine.
- `go test ./...` does not cross module boundaries. Use `make test` (or `scripts/for-each-module.sh go test ./...`), which runs the command in every module.

## What's here

| Package | Owns | Used by (service binaries) |
|---|---|---|
| `config` | Fail-fast env config. No secret has a default — a missing `JWT_PUBLIC_KEYS` stops the process at boot, not at first use. `LoadWith(Requirements)` lets a binary declare which groups it needs. | all eleven |
| `logging` | Structured `slog` JSON logging, request-scoped via context. | all but `identity-admin` (through `runtime`) |
| `runtime` | Process bootstrap for every long-running binary: `runtime.Main`, `WithDependencies`, `WithConfig`, `WithWorkflows`, signals, the internal listener (`/metrics`, `/health/live`, `/health/ready`), graceful shutdown. See its README. | all ten long-running binaries (not `identity-admin`) |
| `db` | The PostgreSQL connection (GORM + pgx), pool sizing, readiness ping. | via `infra` |
| `cache` | The Redis connection. | via `infra`; `audit-api` |
| `errors` | The `*AppError` type every handler returns — stable `code`, safe `message`, internal detail kept out of the response. | the four APIs |
| `httpx` | Request ID middleware, error-response writing, DTO binding, keyset-pagination cursor helpers. | the four APIs |
| `idempotency` | `Idempotency-Key` middleware for non-idempotent POST routes, against the service's own `idempotency_keys` table (DR-023). | `course-api`; pruned by `course-worker` |
| `auth` | argon2id hashing, EdDSA access tokens, signed refresh tokens, one-time link tokens, the authorization entries in the auth Redis, and the middleware (`Authenticator.Require`, `RequireRole`). See its own README. | the four APIs |
| `ratelimit` | GCRA rate limiting (ADR-0020) via `go-redis/redis_rate` — per-IP middleware and a per-identity `Allow` call. | `identity-api`, `course-api` |
| `eventflow` | How a state change becomes a Kafka event (ADR-0037): the deterministic event id, the idempotent database step (`step.Run`, `flow_results`), `Change`/`HandOff` and the publish workflow and activity, the request-to-flow runner, the actor propagator, `eventflowtest`. See its own README. | `orchestrator-worker` (the workflows and the publish activity); `identity-api`, `course-api` (start flows, run steps through `step`); `identity-worker`, `course-worker`, `identity-admin` (start flows) |
| `eventing` | The seam between Kafka and the handlers (was `relay`, whose outbox engine ADR-0037 removed): `DecodedEvent`, `Handler`, `Deliver`, `Publisher`, `DeadLetterSink`, `Source`. See its own README. | every worker, `audit-api`, and through `eventflow` the binaries that start flows |
| `events` | Event contracts: `.proto` files, generated Go code, the envelope, the Schema Registry codec and `register-schemas`. | via `eventbus`; `audit-worker`, `audit-api` |
| `kafka` | The pure-Go Kafka client layer (franz-go, ADR-0030): idempotent producer, consumer-group runner, retry budget and `OnExhausted` hook, a broker `Ping`/`HealthCheck`, and `kafka/topics` (event topics and one `retry.<consumer>` topic each, idempotent `Ensure`). Used through `eventbus`. | `orchestrator-worker` (the only producer), `course-worker`, `analytics-worker`, `notification-worker`, `audit-worker`, `audit-api` |
| `eventbus` | The Kafka side of the event transport shared by every service (ADR-0029): publisher, transactional and stream consumer runners, codec, topic routing, replay-by-republish. It was `services/worker/transport` (before the services moved under `core/`). | the same six binaries as `kafka` |
| `jobs` | Scheduled-job plumbing on Asynq: `Job`, `Register`, and the shared prunes (`PruneFlowResults`, `PruneIdempotencyKeys`). | `identity-worker`, `course-worker`, `analytics-worker`, `notification-worker` |
| `asynqx` | Asynq wrapper: idempotent enqueue, bounded per-queue pools, a cron scheduler, an inspector, and a per-service queue namespace so services sharing one Redis never consume each other's tasks. | the same four workers |
| `mongostore` | MongoDB archive, audit log and failed-event parking (ADR-0031). See its own README. | `audit-worker`, `audit-api` (store); `orchestrator-worker`, `identity-worker`, `course-worker`, `notification-worker`, `analytics-worker` (dead-letter sink); `analytics-api` (metric) |
| `telemetry` | OpenTelemetry tracing, W3C trace-context for the envelope, Gin middleware and Prometheus metrics (ADR-0032). | every binary, wired by `runtime`/`infra` |
| `router` | Assembles the Gin engine: middleware chain, health endpoints. | the four APIs |
| `infra` | Opens the Postgres and Redis clients (`Connect`), builds readiness checks and the observability set-up (`infra/observe` has no database code). Imports no domain module. | every binary with a database (all but the audit pair and `orchestrator-worker`, which use only `infra/observe`) |
| `temporal` | Builds the lazy Temporal client (with the tracing interceptor and the actor propagator). Separate from `infra` so binaries that never use Temporal never link the SDK. | `orchestrator-worker` (the Temporal workers); `course-api`, `course-worker`, `identity-api`, `identity-worker`, `identity-admin` (clients that start flows) |
| `contracts` | The flow contracts shared by the orchestrator and the services (ADR-0039): `courseflow`, `publishflow`, `identityflow`, `statsflow` (names, ids, inputs, results, internal-API paths). No database, no service imports. See its README. | `orchestrator-worker` and the services that start flows or serve steps |
| `internalapi` | The signed, request-bound service token and the client and server of the internal HTTP APIs the orchestrator calls (ADR-0039). See its README. | `orchestrator-worker` (client); `identity-api`, `course-api`, `analytics-api`, `notification-worker` (server) |
| `smtp` | The pooled SMTP client and header sanitising (moved from `core/notification`). See its README. | `identity-api`, `identity-worker`, `notification-worker` |
| `testenv` | Real Postgres (with the per-service roles), Redis, Kafka and MongoDB containers for integration tests: `Setup`, `Env.ServiceDB`, `ServiceDSN`, `Qualify`, `Env.Owner`. Test-only, no binary imports it. See its README. | tests only (services, libs, `test/e2e`) |

## Why this exists as a separate layer

Every service module (`core/identity`, `core/course`, ...) is laid out the same way, by role then subject (`handlers/v1/<subject>`, `services/<subject>`, `repository/<subject>`, `domain`, `consumers`, `jobs`; `core/course/README.md`). That uniformity only holds if the cross-cutting stuff — how an error becomes JSON, how a password gets hashed, how a token is validated — is written once here and reused, not reinvented per module. `scripts/check-module-graph.sh` fails if any service requires another service's module (a service may require only `libs/*`); `.golangci.yml`'s `depguard` rules keep the packages inside `core/course` apart.

## Auth: two checks on every request, ownership in the service

1. **`Authenticator.Require()`**: a valid EdDSA access token (user and session), and both authorization entries in the auth Redis (the user's role and status, the session). It runs on every protected route, so a role change or suspension counts on the next request. A missing entry is 401 `auth_entry_missing` (the client refreshes through identity, the only writer of entries); a Redis outage is 503. It attaches `Identity{UserID, SessionID, Role}` to the request's `context.Context`, so service code reads it with `auth.FromContext(ctx)` without depending on HTTP.
2. **`RequireRole("instructor")`**: coarse, route-level. It cannot check *which* course; that is not known at middleware time.

A third check — **ownership** ("this student owns *this* enrollment") — is not here. It lives in each module's `service.go`, because only the service has loaded the resource to compare against. See `core/course/services/enrollment/service.go` (`own`) for a worked example.

## Testing

Unit tests for `auth` (password hashing round-trips, JWT signature/expiry/alg-confusion rejection, token generation) live alongside the code (`*_test.go`). No database or Redis needed — see `docs/guides/testing.md`.
