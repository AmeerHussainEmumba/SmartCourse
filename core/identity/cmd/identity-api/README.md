# core/identity/cmd/identity-api

SmartCourse's identity HTTP service (ADR-0023). One of identity's three binaries; see `core/identity/README.md`.

```
go run ./core/identity/cmd/identity-api
docker compose --profile core up -d   # or containerized
```

## What's here

`main.go` is one line: `runtime.Main("identity-api", wire, options()...)` (`options` sets `runtime.WithDependencies(infra.Connect)` and the config loader). `wire.go` builds the Gin router (`newRouter`: identity's routes from `core/identity/identity`, the public health routes, tracing and request metrics) and registers the HTTP server as a critical component.

- **`/metrics` is not on the public port.** It is served by the internal listener (`METRICS_HTTP_ADDR`, default `:9100`) together with `/health/live` and `/health/ready`. `TestIdentityAPI_MetricsOnlyOnTheInternalListener` pins it.
- **The token-version re-seeder is not here.** It runs in `identity-worker` (`TestIdentityAPI_DoesNotRunTheTokenVersionReseeder`).
- Connects as `svc_identity` (`POSTGRES_SEARCH_PATH=identity,public`).

## Why this split out cleanly

Nothing outside the service reads its tables; every other module reads the caller from the JWT claims (`auth.FromContext`), never a lookup into `users`. Its events (`identity.user_registered`, `identity.user_role_changed`, `identity.user_profile_updated`) are published by Temporal workflows: `identity-api` starts them through `eventflow.TemporalRunner` (a lazy Temporal client; the authenticated user travels as the flow's actor) on `TEMPORAL_IDENTITY_TASK_QUEUE` (registration without waiting, role change and profile update waiting for their database step), and the orchestrator runs them, calling `identity-api`'s internal listener (`INTERNAL_API_ADDR`, default `:8190`, never published to the host, signed service token required) for each step (ADR-0037, ADR-0039). With Temporal unreachable, registration, role change and profile update answer 503 within 5 s. See ADR-0023 and ADR-0024.

## Configuration

**Required:** `POSTGRES_DSN` (the `svc_identity` login), `POSTGRES_SEARCH_PATH=identity,public`, `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR`, `JWT_SIGNING_KEY` (groups Postgres, Redis, JWT; Argon is validated, it has defaults).

**Optional:** `HTTP_PORT`, `JWT_ACCESS_TTL`, `JWT_REFRESH_TTL`, `JWT_ISSUER`, `ARGON2_*`, `CORS_ALLOWED_ORIGINS`, the HTTP hardening settings, `METRICS_HTTP_ADDR`, `OTEL_*`.

**Not read:** Kafka, Schema Registry, MinIO, MongoDB, SMTP. Declared in `main.go` as `requirements` and loaded with `config.LoadWith` through `runtime.WithConfig`; `config_test.go` proves the binary loads with only these variables and names a missing one. Per-variable reference: `env.example` and `libs/config/README.md`.
