# core/course/cmd/course-worker

The background half of the course service, built on `libs/runtime` (`main.go` is one call). It connects as the `svc_course` role (search_path `course,public`). Components run side by side; one failing does not stop the others (it is logged and shows as `component:<name>` in `/health/ready`).

| Component | Does | Critical |
|---|---|---|
| `consumers` | one `eventbus.Consumers` over `course.Handlers()` (instructor mirror), `enrollment.Handlers()` (course archival) and `certificate.Handlers()` (certificate issuer); one group per consumer name, each also on `retry.<name>`; exports `kafka_consumer_lag` | no |
| `jobs` | Asynq pool (low queue, `ASYNQ_LOW_CONCURRENCY`) and scheduler for the six jobs listed in `core/course/README.md`; exports the Asynq queue gauges | no |
| `mongo` (only with `MONGO_URI`) | connects MongoDB in the background, retrying | no |

This process runs no Temporal worker and publishes no events: the course workflows and the Kafka publish run in `orchestrator-worker` (ADR-0039). It only STARTS workflows (the certificate issuer consumer, the stale-publish reconciler) through a lazily dialled Temporal client.

Readiness: Postgres and Redis are fatal, Kafka (`kafka.HealthCheck`) is non-fatal, because the consumers retry until it is back, and so is `temporal` (the client answers `CheckHealth`; `degraded` while Temporal is unreachable). Start-up never waits for Kafka: the topics are provisioned best-effort for up to 20 s (`provisionTopics`) and the consumers retry on their own. The `workflow_*` counters are not exported here (no workflow worker runs here; they are the orchestrator's); the Temporal client is built after `libtemporal.Observe` with tracing only, so a consumer's trace context reaches the workflow it starts.

**Asynq queue namespace.** This worker's queues are prefixed `course:` (`course:low`; `asynqx.Namespace`) because every worker shares one Redis database and the same logical queue names; without the prefix a worker would dequeue and archive another service's tasks. The `queue` label of the `asynq_*` gauges carries the prefixed name.

## Dead letters

A consumer that spends its retry budget, or an event the publish step can never publish (it cannot be encoded), is parked in MongoDB `failed_events` (`deadletter.go`) when `MONGO_URI` is set, idempotently per (event, consumer), with `dead_letter_total{consumer}` counted only for events really parked. A failed park returns an error, so the event stays retryable instead of being dropped. Without `MONGO_URI` there is no sink: the transport logs the event in full and drops it (the documented gap). `audit-api` lists and replays parked records by republishing to `retry.<consumer>`; this worker only writes them. This is the park-before-drop contract of the retired shared worker, with unit and MongoDB tests.

## Configuration

**Required:** `POSTGRES_DSN` (`svc_course`), `POSTGRES_SEARCH_PATH=course,public`, `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR`, `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY_ID`, `MINIO_SECRET_ACCESS_KEY`, `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL` (groups Postgres, Redis, MinIO, Kafka).

**Optional:** `MONGO_URI` and `MONGO_*` (dead-letter parking), `TEMPORAL_*` (`TEMPORAL_COURSE_TASK_QUEUE`: the one queue for the course workflows and their activities; `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, default 16: keep it below `POSTGRES_MAX_OPEN_CONNS` with room for the consumers' in-flight handlers), `KAFKA_*` tuning, `ASYNQ_*`, `PROCESSED_EVENTS_RETENTION` (`cfg.Jobs.ProcessedEventsRetention`, default `336h`; zero, negative or unparsable stops startup), the `JOBS_*_INTERVAL` settings (`JOBS_PRUNE_INTERVAL` is the shared prune cadence), `METRICS_HTTP_ADDR`, `OTEL_*`.

**Not read:** `JWT_SIGNING_KEY`, Argon, SMTP. Declared in `main.go` as `requirements` and loaded with `config.LoadWith` through `runtime.WithConfig`; `config_test.go` proves the binary loads with only these variables. Per-variable reference: `env.example` and `libs/config/README.md`.

`wiring_test.go` and `deadletter_test.go` (no Docker): consumer groups and retry topics, the six jobs and their specs (the repair job's result handling too), the Asynq pool, the park sink. `worker_integration_test.go` (Docker): the whole worker through `runtime.Run` (readiness with Kafka, an event the course wrote goes through Kafka into the worker's own consumer, marker in `course.processed_events`); start-up fails naming Kafka when it is unreachable; MongoDB parking. Not covered here: the Temporal worker (workflow and activities) against a live Temporal server (E2E, `TestE2E_E12_PublishUnderFault` and the flow scenarios; the workflows themselves are tested in `courseflow` and `publishflow` with Temporal's test environment).
