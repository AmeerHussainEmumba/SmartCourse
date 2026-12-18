# core/identity/cmd/identity-worker

Identity's background process (`docs/plans/microservices-split.md` §6). `main.go` is `runtime.Main("identity-worker", wire, ...)`; it hosts no Temporal worker and publishes no event (ADR-0039): the orchestrator runs the identity workflows and owns the Kafka producer. `wire.go` registers independent components (see `core/identity/README.md`):

| Component | What | Notes |
|---|---|---|
| `temporal` | one Temporal worker on `TEMPORAL_IDENTITY_TASK_QUEUE` (default `identity-flows`) | The identity workflows (`identityflow`), their activities and the publish workflow and activity of `libs/eventflow`, activities capped by `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`. Retries connecting with backoff (a fresh client per attempt). The Kafka publisher is built lazily, so a Kafka outage at start does not stop identity workflows. With `MONGO_URI` set a permanent publish failure is parked in MongoDB `failed_events` (`deadletter.go`, as course-worker's); without it the publish fails without retry (ADR-0031, ADR-0037). Non-fatal readiness check `temporal`. |
| `token-version-reseeder` | `Service.RunTokenVersionReseeder`, every 15 s | Repairs `user:tv:<id>` after a Redis flush (F-38). Moved here from identity-api. |
| `jobs` | `libs/asynqx` servers and scheduler, `libs/jobs` | `PruneFlowResults` only (`JOBS_PRUNE_INTERVAL`, fixed 7-day retention). |

Internal listener `METRICS_HTTP_ADDR` (`:9100`; compose publishes it on 9111): `/metrics`, `/health/live`, `/health/ready`. Postgres and Redis fatal; Kafka and `temporal` non-fatal. A component failing is shown degraded and never stops the others. Connects as `svc_identity`.

**Asynq queue namespace.** This worker's queues are prefixed `identity:` (`identity:low`; `asynqx.Namespace`) because every worker shares one Redis database and the same logical queue names; without the prefix a worker would dequeue and archive another service's tasks. The `queue` label of the `asynq_*` gauges carries the prefixed name.

Tests: unit wiring guards and the `temporal` readiness check (`wire_test.go`); `-tags=integration` (`wire_integration_test.go`): real Postgres and Redis through `runtime.Run` with the Temporal worker, a recording publisher in place of Kafka (the re-seeder writes the key, a prune task runs, Kafka down does not stop the workflows, a poison event is parked in `failed_events` against a MongoDB container). `deadletter_test.go`: the sink parks and maps the record, a refused park returns an error and is not counted, a hanging store times out, the metric counts only parked events. Not covered here: a live Kafka broker and schema registry (`libs/eventbus` and the container E2E harness) and a live Temporal server (E2E).

## Configuration

**Required:** `POSTGRES_DSN` (`svc_identity`), `POSTGRES_SEARCH_PATH=identity,public`, `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR`, `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL` (groups Postgres, Redis, Kafka).

**Optional:** `TEMPORAL_*` (`TEMPORAL_IDENTITY_TASK_QUEUE`, `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, host and namespace), `KAFKA_*` tuning, `ASYNQ_*`, `JOBS_PRUNE_INTERVAL`, `METRICS_HTTP_ADDR`, `OTEL_*`, `MONGO_URI` (+ `MONGO_*`: dead-letter parking; optional, as in course-worker; MongoDB connects in the background and never blocks the worker, its readiness is not checked).

**Not read:** `JWT_SIGNING_KEY`, MinIO, SMTP; Argon settings fall back to their defaults (the re-seeder hashes nothing). Declared in `main.go` as `requirements` and loaded with `config.LoadWith` through `runtime.WithConfig`; `config_test.go` proves the binary loads with only these variables and names a missing one. Per-variable reference: `env.example` and `libs/config/README.md`.
