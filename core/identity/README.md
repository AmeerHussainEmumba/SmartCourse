# core/identity

SmartCourse's identity service: users, credentials, roles and every token type that authenticates a request. One Go module, three binaries, one Postgres schema. It imports only `libs/*` (`docs/plans/microservices-split.md`); no other service imports it.

| Binary | What it is | Image |
|---|---|---|
| `identity-api` (`cmd/identity-api`) | The public HTTP API (`/api/v1/auth/*`, `/me`, `/admin/users/{id}/role`, public health routes). | `core/identity/cmd/identity-api/Dockerfile` |
| `identity-worker` (`cmd/identity-worker`) | The token-version re-seeder, the housekeeping jobs (the `flow_results` prune) and the pending-user sweeper, which starts the activation workflow as a client. It hosts no Temporal worker and publishes no event (ADR-0039). | `core/identity/cmd/identity-worker/Dockerfile` |
| `identity-admin` (`cmd/identity-admin`) | CLI that creates the first admin. Built into the identity-api image (`/usr/local/bin/identity-admin`). | `core/identity/cmd/identity-api/Dockerfile` |

Every long-running binary is `libs/runtime.Main`: config, Postgres and Redis, telemetry, signals and graceful shutdown. `/metrics`, `/health/live` and `/health/ready` are on an internal listener (`METRICS_HTTP_ADDR`, default `:9100`); `/metrics` is never on the public API port.

## Data

Schema `identity` (migrations `migrations/identity`): `users`, `refresh_tokens`, `password_reset_tokens`, `email_verification_tokens`, `flow_results` and the `event_seq` sequence (`000003_event_seq`; the `outbox` table of `000002` is dropped by `000004_drop_outbox`, ADR-0037). No `processed_events` (identity consumes nothing) and no idempotency table. The binaries connect as the Postgres role `svc_identity` with `POSTGRES_SEARCH_PATH=identity,public`; the role cannot touch any other service's schema, and the unqualified `flow_results` and `event_seq` resolve to the identity schema's own. Other services never read these tables: they take the caller from the JWT claims and keep event-fed mirrors.

## What it produces (Kafka, via Temporal workflows)

`identity.user_registered`, `identity.user_role_changed`, `identity.user_profile_updated` (each a workflow, ADR-0037: `identity-api` starts it by a request-scoped id (registration without waiting, role change and profile update waiting for their database step); the orchestrator runs the workflow and calls `identity-api`'s internal listener (`internalapi/internal_api.go`) for each step, which makes the change and describes the event in one transaction, and its detached publish step sends the event to Kafka with no attempt limit (ADR-0039); see `identity/identityflow/README.md`, including what enters Temporal's workflow history). With Temporal unreachable a registration, role change or profile update answers 503 within 5 s and commits nothing. Consumers (course's instructor mirror, for example) are other services' concern.

## identity-worker components

Each is independent: one failing is logged and shown as `component:<name>: failed` in `/health/ready` (status `degraded`) and never stops the others (`libs/runtime`).

- `temporal`: one Temporal worker on `TEMPORAL_IDENTITY_TASK_QUEUE` (default `identity-flows`, activities capped by `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`): the identity workflows (`identityflow`), their activities and the publish workflow and activity of `libs/eventflow`. The Kafka publisher is built lazily, so a Kafka outage at start does not stop the workflows; the publish step retries until Kafka answers. With `MONGO_URI` set a permanent failure (an event that cannot be encoded) is parked in MongoDB `failed_events` (listable and replayable through `audit-api`, ADR-0031); without it that publish fails without retry and shows in the Temporal UI. Non-fatal readiness check `temporal`; `runtime.WithWorkflows` exports `workflow_*`.
- `token-version-reseeder`: after a Redis flush, re-writes every `token_version` above 1 (`SET NX`, sentinel-guarded, safe on several replicas) so other services stop answering `token_stale` (F-38). It used to run inside `identity-api`.
- `jobs`: the Asynq scheduler and servers (pool sizes from `ASYNQ_*`); `PruneFlowResults` only (`JOBS_PRUNE_INTERVAL`; a fixed 7-day retention in `wire.go`).

Readiness: Postgres and Redis are fatal; Kafka and `temporal` are non-fatal (a Kafka outage is absorbed by the publish step's retries). Needs `KAFKA_BROKERS` and `SCHEMA_REGISTRY_URL`.

## identity-admin

```
IDENTITY_ADMIN_EMAIL=admin@example.com IDENTITY_ADMIN_PASSWORD='...' \
  docker compose run --rm -e IDENTITY_ADMIN_EMAIL -e IDENTITY_ADMIN_PASSWORD identity-api identity-admin
```

Creates the first admin through `BootstrapAdminWorkflow` (the service layer's `Service.BootstrapAdmin`, ADR-0037), so it needs Temporal, the orchestrator and `identity-api` (its internal listener) running (it waits for the workflow, up to 2 minutes): the password is validated by the registration rules and hashed with the configured Argon2 settings; one transaction writes the user, `identity.user_registered`, the role change and `identity.user_role_changed`. Idempotent: an existing account with that email is left untouched and the command exits 0. Never prints the password or hash. Exit codes: 0 created or exists, 1 failure, 2 missing or invalid input. `tools/seed` and the E2E harness call it before they use the HTTP API.

## Run and test

```
go run ./core/identity/cmd/identity-api      # needs POSTGRES_DSN (svc_identity), REDIS_{AUTH,QUEUES,CACHE}_ADDR, JWT_SIGNING_KEY, ...
go run ./core/identity/cmd/identity-worker   # no Kafka (optional MONGO_URI: parks a job that gave up)
go test ./...                                    # unit
go test -race -tags=integration -count=1 ./...   # Docker: Postgres, Redis and (worker dead-letter test) MongoDB containers, service-role connections
```

Integration tests use `env.ServiceDB(t, "identity")` (the connection a binary has). The Kafka producer is replaced by a recording publisher in the worker's wiring tests; a live broker is covered by `libs/eventbus` and the container E2E harness, not here. Module docs: `identity/README.md` (the domain), `cmd/*/README.md` (each binary).
