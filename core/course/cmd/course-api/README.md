# core/course/cmd/course-api

The public HTTP API of the course service: courses, enrollments, progress, certificates and asset upload URLs. Its background half is `cmd/course-worker` (ADR-0022, ADR-0023).

```
go run ./core/course/cmd/course-api
docker compose --profile core up -d   # or containerized, alongside the other services
```

## Internal listener (ADR-0039)

A second listener, `INTERNAL_API_ADDR` (default `:8191`), serves the publish flow's steps to the orchestrator from `core/course/handlers/internalapi/internal_api.go`: the same hardened router, a signed service token (`INTERNAL_API_SIGNING_KEY`) on every route, a 4 MiB body cap and timeouts. It is never published to the host in compose; the orchestrator reaches it as `http://course-api:8191`. A bind failure stops the process (critical component).

## What's here

`main.go` is one `runtime.Main` call (`libs/runtime`); `wire.go` builds the lazy Temporal client, the public router (`newRouter`) and the HTTP server as a critical component, and registers the course, enrollment, progress and certificate routes together (`registerRoutes`). The bootstrap (config, Postgres as `svc_course`, Redis, telemetry, signals, graceful shutdown) is the runtime's. The background half is `cmd/course-worker`.

**`/metrics` is not on this binary's public router.** The runtime serves `/metrics`, `/health/live` and `/health/ready` on the internal listener (`METRICS_HTTP_ADDR`, default `:9100`); the public port keeps only its `/health` routes. `boot_integration_test.go` and `TestNewRouter_HasNoMetricsRoute` pin it.

## Why these three stay together

Enrollment locks the `courses` row (`SELECT ... FOR UPDATE`) in the exact same database transaction it writes an enrollment row in — that's ADR-0012's seat-limit guarantee, proven by `TestEnroll_SeatLimit_NeverExceededUnderConcurrency`. A same-transaction guarantee requires both operations to run in one process against one connection; splitting `course` and `enrollment` into separate binaries would force that lock to become a distributed transaction or a network round-trip mid-lock, which is exactly the kind of correctness risk the per-service-table proposal was already rejected for (`docs/rfc/differences-from-requirements.md` DR-010). `progress` rides along because progress rows are created at enrollment time and have no independent reason to be elsewhere. See ADR-0023 for the full reasoning.

This service's database connection is the `svc_course` role with search path `course,public` (`POSTGRES_SEARCH_PATH`, ADR-0024): `course`/`enrollment`/`progress`/`certificate` share one Postgres schema for the reason above, their state changes and the events they produce are Temporal workflows whose database step writes `course.flow_results` and takes `course.event_seq` (ADR-0037), and the role cannot reach `identity` or `analytics` at all. The one place this service used to reach across what's now a schema boundary — `ListCatalogue` joining against `identity.users` for instructor names — now reads `course.instructor_mirror` instead, kept current by `cmd/course-worker` consuming identity's events (`core/course/consumers/course/consumer.go`).

## Publishing (M2, ADR-0025)

`course.Service.Publish` holds a lazy Temporal client (`libs/temporal.Connect`, built from `TEMPORAL_HOST_PORT`/`TEMPORAL_NAMESPACE`/`TEMPORAL_COURSE_TASK_QUEUE`) and starts `PublishCourseWorkflow` by its contract name (`publishflow.WorkflowName`) on the course queue `TEMPORAL_COURSE_TASK_QUEUE` (default `course-flows`, which `course-worker` polls for every course workflow and its activities) on `POST /courses/{id}/publish`, returning `202` immediately. The same client, through `eventflow.TemporalRunner` (with the request's user as the flow's actor), starts the enroll, withdraw, lesson-complete and archive workflows and waits for their database step; a rejection is answered with its original status and code, and with Temporal unreachable the call answers `503` within 5 s. Building the client is never fatal to this binary's boot (it is dialled lazily); Temporal is in the `core` Compose profile now, so the stack that boots this binary also has it. `cmd/course-worker` runs the workflow and its activities (ADR-0036); this service only starts it and reads its result back from `GET /courses/{id}/publish-status`, straight off `course_versions`, never Temporal's own API.

## Asset upload (ADR-0019, RFC §11.7)

`registerRoutes` builds a `core/course/clients/objectstore` client from `MINIO_*` and attaches it to the course service for `POST /assets/upload-url`. If it cannot be built the route answers `503 assets_unavailable` and nothing else is affected. Pre-signed URLs are written for `MINIO_PUBLIC_ENDPOINT` when set (the address a browser can reach), otherwise `MINIO_ENDPOINT`; inside Compose `MINIO_ENDPOINT` is `http://minio:9000`, which a browser cannot reach, so set the public one for real uploads. The `smartcourse-assets` bucket must exist (Compose's `minio-init` creates it) and, for browser uploads, allow CORS `PUT` from the client origin.

## Observability

`runtime.Main` calls `deps.Observe` (tracing, RED metrics); `wire.go` calls `temporal.Observe` (the client interceptor, so `POST /courses/{id}/publish` continues into the workflow run). `/metrics` is served only on the internal listener, unauthenticated by design, so bind it privately. Tracing is a no-op without `OTEL_EXPORTER_OTLP_ENDPOINT` and never delays start-up when the collector is down. `wire_telemetry_test.go` proves a real course-detail request produces an HTTP server span with a Postgres child span in one trace and a RED series by route template, and that the service exposes no outbox gauges. That the trace and the actor reach the events a request produces (through Temporal) is the job of E2E scenario E02 and the actor scenario; it was not run when this was written.

## Configuration

**Required:** `POSTGRES_DSN` (`svc_course`), `POSTGRES_SEARCH_PATH=course,public`, `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR`, `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY_ID`, `MINIO_SECRET_ACCESS_KEY`, `JWT_SIGNING_KEY` (groups Postgres, Redis, MinIO, JWT).

**Optional:** `HTTP_PORT`, `MINIO_USE_SSL`, `MINIO_BUCKET_ASSETS`, `MINIO_PUBLIC_ENDPOINT`, `TEMPORAL_*` (dialled lazily), `JWT_ISSUER` and TTLs, `CORS_ALLOWED_ORIGINS`, the HTTP hardening settings, `METRICS_HTTP_ADDR`, `OTEL_*`.

**Not read:** Kafka (events are published by the workflows course-worker runs), Argon (it hashes no password), MongoDB. Declared in `main.go` as `requirements` and loaded with `config.LoadWith` through `runtime.WithConfig`; `config_test.go` proves the binary loads with only these variables and names a missing one. Per-variable reference: `env.example` and `libs/config/README.md`.
