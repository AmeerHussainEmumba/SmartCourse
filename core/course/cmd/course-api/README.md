# core/course/cmd/course-api

The public HTTP API of the course service. Its background half is `cmd/course-worker`. The routes are listed in `core/course/README.md`.

```
go run ./core/course/cmd/course-api
docker compose --profile core up -d   # or containerized, alongside the other services
```

## Internal listener (ADR-0039)

A second listener, `INTERNAL_API_ADDR` (default `:8191`), serves the orchestrator's course steps from `core/course/handlers/internalapi`: the same hardened router, a signed, request-bound service token on every route, a 4 MiB body cap and timeouts. It is never published to the host in compose. It serves the publish flow's steps (`publishflow` paths); enrollment and the course lifecycle steps return in PRs 5 and 6. A bind failure stops the process (critical component).

## What's here

`main.go` is one `runtime.Main` call (`libs/runtime`); `wire.go` builds the lazy Temporal client (publish starts `PublishCourseWorkflow` on `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE` with the instructor as actor), one `eventflow.TemporalRunner` on the course queue with the client's data converter (enroll, withdraw, remove, the completion, the lifecycle and the category delete start on it, and the status reads look their runs up through it, so the memo is readable with the payload codec on; no request waits for a workflow, ADR-0048), the public router (`newRouter`), the asset store (nil when MinIO cannot be configured) and the HTTP server as a critical component, and mounts the category, catalogue and authoring routes (`registerRoutes`). Every protected route goes through `auth.Authenticator` (the caller's entries in the auth Redis); `GET /courses/{id}` runs `Optional()`, so a visitor reads the public outline without a token. `POST /courses` has the Idempotency-Key middleware.

**`/metrics` is not on this binary's public router.** The runtime serves `/metrics`, `/health/live` and `/health/ready` on the internal listener (`METRICS_HTTP_ADDR`, default `:9100`); the public port keeps only its `/health` routes. `boot_integration_test.go` and `TestNewRouter_HasNoMetricsRoute` pin it.

## Database

The `svc_course` role with search path `course,public` (`POSTGRES_SEARCH_PATH`); the role cannot reach `identity` or `analytics`. Instructor and student names come from `course.user_directory`, kept current by `cmd/course-worker`.

## Telemetry

`runtime.Main` calls `deps.Observe` (tracing, RED metrics). Tracing is a no-op without `OTEL_EXPORTER_OTLP_ENDPOINT`. `wire_telemetry_test.go` proves a real course-detail request produces an HTTP server span with a Postgres child span in one trace and a RED series by route template (`/api/v1/courses/:id`), with no slug in a label.

## Tests

`wire_test.go`: the real routes boot (no wildcard clash), the catalogue is public, authoring needs an instructor, categories need an admin. `authoring_http_integration_test.go`: the authoring and catalogue handlers end to end over HTTP (binding, the error-to-status mapping, the shared `GET /courses/{id}`, Idempotency-Key replay, cursors, content gating). `boot_integration_test.go`: the whole binary through `runtime.Run`.

## Config

**Required:** `POSTGRES_DSN`, the auth Redis, `JWT_PUBLIC_KEYS` and the JWT settings, `TEMPORAL_PAYLOAD_KEY`, the internal API keys, `MINIO_*` for uploads.

**Optional:** `HTTP_PORT`, `MINIO_USE_SSL`, `MINIO_BUCKET_ASSETS`, `MINIO_PUBLIC_ENDPOINT`, `TEMPORAL_*` (dialled lazily), `CORS_ALLOWED_ORIGINS`, the HTTP hardening settings, `METRICS_HTTP_ADDR`, `OTEL_*`.

**Not read:** Kafka, Argon, MongoDB. Declared in `main.go` as `requirements`; `config_test.go` proves the binary loads with only these variables and names a missing one. Per-variable reference: `env.example` and `libs/config/README.md`.
