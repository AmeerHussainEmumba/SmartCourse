# libs/config

Fail-fast environment configuration (RFC §11.8). `Load()` (or `LoadWith` for a binary that needs fewer groups) reads every `cmd/*` binary's settings from the environment and validates them before anything else runs. **Used by** all eleven binaries (through `libs/runtime`'s `WithConfig`, or directly by `identity-admin`) and by the service packages that take a `*config.Config`.

## Why this exists as its own package

"Fail-fast" means two specific things here, both load-bearing enough to be worth stating explicitly rather than left implicit in the code:

- **No secret has a default.** `JWT_PRIVATE_KEY`, `POSTGRES_DSN`, `REDIS_AUTH_ADDR`, and the rest of the `req()`-wrapped vars have no fallback value — a missing one fails boot, not first use. The alternative (silently falling back to a development constant) is exactly the kind of mistake that reaches production unnoticed.
- **Every error is collected, not just the first.** `Load()` doesn't return on the first missing/malformed var; it appends every validation failure into one slice and returns them together. An operator fixing a broken `.env` sees every problem in one run instead of fixing one var, rerunning, hitting the next one, repeating.

`PostgresConfig.SearchPath` and `TemporalConfig` are the two fields worth knowing about if you're new to this codebase: the former is the connection-level `search_path` (`<schema>,public`; ADR-0024, ADR-0033), which differs per service and is paired with that service's own Postgres role in its `POSTGRES_DSN`; the latter is all-optional with working defaults, deliberately — see `TemporalConfig`'s own doc comment for why requiring it would be disproportionate (`orchestrator-worker` hosts every workflow; the course and identity binaries only start flows, and only when a flow starts, not at boot — ADR-0025, ADR-0037, ADR-0039). `TEMPORAL_COURSE_TASK_QUEUE` (default `course-flows`), `TEMPORAL_IDENTITY_TASK_QUEUE` (`identity-flows`) and `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE` (`publish-flows`) are the queues of the course, identity and publish flows and their steps; `TEMPORAL_PUBLISH_TASK_QUEUE` (`publish-events`) is the Kafka publish activity's own queue. All are served by `orchestrator-worker`. `TEMPORAL_MAX_CONCURRENT_ACTIVITIES` (default 16, at least 1) caps the steps one orchestrator process runs at once, `TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES` (default 16) the publish attempts.

## Argon2 settings

`ARGON2_MEMORY_KIB` (8 to 1048576), `ARGON2_ITERATIONS` (1 to 100) and `ARGON2_PARALLELISM` (1 to 64) set the hash cost. `ARGON2_MAX_CONCURRENT` (1 to 1024; default `clamp(GOMAXPROCS / parallelism, 2, 8)`) bounds how many hashes run at once, so peak hashing memory is about `ARGON2_MAX_CONCURRENT x ARGON2_MEMORY_KIB`; `ARGON2_QUEUE_TIMEOUT` (default 5s, up to 1m) is how long a request waits for a slot before identity answers 503. The gate itself is `libs/auth.ArgonGate`.

## Temporal activity cap and the Postgres pool

`SMTP_*` (`smtp.go`) points the mail senders (notification's dispatcher, identity-worker's link mails) at a mail server: `SMTP_HOST` unset means no provider (deliveries stay pending), `SMTP_PORT`, `SMTP_FROM`, optional `SMTP_STARTTLS`, `SMTP_USERNAME`, `SMTP_PASSWORD`, `SMTP_ALLOW_INSECURE_AUTH` (credentials are refused over a cleartext link unless explicitly allowed) the connect and send timeouts, and the connection pool (`SMTP_POOL_SIZE`, `SMTP_POOL_IDLE_TIMEOUT`). The local stack uses Mailpit with no auth. `ASYNQ_*`, `FLOW_RESULTS_RETENTION` and `JOBS_*_INTERVAL` configure the Asynq pools, retry policy and scheduled jobs of the workers that run them (`asynq.go`; names, defaults and ranges are in `env.example`). Intervals are whole minutes dividing 60 or whole hours dividing 24, because every replica of a worker must derive the same cron tick (`CronSpec`). `Load` does not check the Asynq pool sizes against `POSTGRES_MAX_OPEN_CONNS`: which handlers use the database is each worker's wiring (RFC §10.2).

`TEMPORAL_MAX_CONCURRENT_ACTIVITIES` (default 16) bounds the steps `orchestrator-worker` runs at once. Each step is an HTTP call to a service's internal API, whose handler runs the database transaction on that service's pool, so the cap bounds the load a burst of retries (Postgres coming back after an outage) puts on the services' pools; keep it below their `POSTGRES_MAX_OPEN_CONNS` (default 20) with headroom for their own requests and consumers. This is not checked at startup: a larger cap only makes the internal API calls wait for a connection. The relay pool rule (`RELAY_WORKERS`, `Requirements.Relay`) was removed with the relay (ADR-0037).

## Testing

`config_test.go` (no build tag — pure env-var logic, no infra) verifies the fail-fast behavior directly: every required var missing individually and in combination (confirming the aggregation, not just that *an* error comes back), the JWT key checks (`JWT_PRIVATE_KEY`, `JWT_PUBLIC_KEYS`; in `auth_test.go`), and that a malformed optional var (an int/bool/duration that fails to parse) is rejected rather than silently falling back to its default.

## Kafka

Kafka is the only event transport (ADR-0029, ADR-0033, `docs/plans/microservices-split.md`): `EVENT_TRANSPORT` and the in-process mode no longer exist, and a stale `EVENT_TRANSPORT` in the environment is ignored. `KAFKA_BROKERS` (comma-separated host:port) and `SCHEMA_REGISTRY_URL` (http or https) are a **required group** for a binary that asks for it (`Requirements.Kafka`): both must be set and are checked for shape. A binary that does not ask neither requires nor reads them. The consumer tuning (`KAFKA_CONSUMER_MAX_IN_FLIGHT`, `..._MAX_ATTEMPTS`, `..._BACKOFF_BASE`, `..._BACKOFF_MAX`, `..._SHUTDOWN_TIMEOUT`) and `KAFKA_PRODUCE_TIMEOUT` have defaults and are range-checked in every binary. `KAFKA_PRODUCE_TIMEOUT` is capped at 25s because one publish attempt of the workflow step gets 30s in all (`libs/eventflow`). `KAFKA_CONSUMER_MAX_IN_FLIGHT` is per consumer group and each running handler holds a Postgres connection, so the worst case is groups x that value; the pool queues the excess rather than failing, and `Load` does not check it against `POSTGRES_MAX_OPEN_CONNS`. The defaults here (in flight 4, attempts 8) are the ones the binaries run; they differ on purpose from `libs/kafka`'s own library defaults (`MaxInFlight` 10, `MaxAttempts` 5), which apply only when a caller of `kafka.NewConsumer` leaves the fields at zero. See `libs/kafka/README.md`.

## MongoDB

`MONGO_URI` is optional unless a binary asks for it (`Requirements.Mongo` makes it required). Whenever it is set, its shape (`mongodb://` or `mongodb+srv://`, a host) and the `MONGO_*` timeouts are validated, and the URI is never echoed in an error.

## Retention

`FLOW_RESULTS_RETENTION` (`Config.Jobs.FlowResultsRetention`, default `168h` = 7 days, between 1 h and 365 days; validated at startup) is meant to be how long a `flow_results` row (the stored result of a workflow's database step, `libs/eventflow`) is kept before the prune job deletes it; it must exceed Temporal's workflow retention. `course-worker` and `identity-worker` pass it to `libs/jobs.PruneFlowResults`. `JOBS_PRUNE_INTERVAL` (`Config.Jobs.PruneInterval`, default `1h`) is the shared cadence of the maintenance prunes (`flow_results`, idempotency keys).

## Telemetry (Phase 7)

All optional; validated at `Load`, never dialled (an unreachable collector must not stop a service).

| Variable | Default | Meaning |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty (tracing off) | OTLP/HTTP collector, `host:port` or an `http(s)` URL without credentials. |
| `OTEL_SDK_DISABLED` | `false` | `true` turns tracing off even with an endpoint. |
| `OTEL_SERVICE_NAME` | the binary's own name | `service.name`; no whitespace. |
| `OTEL_TRACES_SAMPLER_ARG` | `1` | Head-sampling ratio from 0 to 1. |
| `METRICS_ENABLED` | `true` | Off: no `/metrics`, no collectors, no request metrics. |
| `METRICS_HTTP_ADDR` | `:9100` | The internal listener (`host:port`) every binary serves `/metrics`, `/health/live` and `/health/ready` on (`libs/runtime`); `/metrics` is never on the API port. |

## Declaring what a binary needs (`LoadWith`)

`Load()` is `LoadWith(AllRequirements())`: Postgres, Redis, MinIO, JWT and Argon (Kafka and Mongo are not in it; a binary that needs them asks through `LoadWith`). A binary calls `config.LoadWith(config.Requirements{Postgres: true, ...})` and passes it to the runtime with `runtime.WithConfig`. Groups:

| Group | Required when requested |
|---|---|
| `Postgres` | `POSTGRES_DSN`, `POSTGRES_SEARCH_PATH`; pool sizes are checked |
| `Redis` | `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR` (each with optional `_PASSWORD` and `_DB`) |
| `MinIO` | `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY_ID`, `MINIO_SECRET_ACCESS_KEY` |
| `JWT` | `JWT_PUBLIC_KEYS` (Ed25519, `kid=base64`), `JWT_ACCESS_TTL` checked |
| `JWTSigner` | `JWT_PRIVATE_KEY` (Ed25519 seed) and `REFRESH_TOKEN_KEY`; the session settings (`auth.go`) |
| `Argon` | `ARGON2_*` validated (they have defaults) |
| `Kafka` | `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL`, both validated |
| `Mongo` | `MONGO_URI` |

Unrequested groups are not required and not validated; their fields keep their zero value or documented default. Optional settings (Temporal, Telemetry, SMTP, Asynq and jobs, the Kafka and Mongo tuning, HTTP limits) are always read and shape-validated. The per-binary choices are in `env.example` and each `cmd/*/README.md`; `LoadWith(config.Requirements{})` asks for no required group. Tests: `requirements_test.go`, `kafka_test.go`, `mongo_test.go`, `asynq_test.go`.

## Internal API keys

A service that exposes steps (`InternalAPIServer`) reads its own key, `INTERNAL_API_SIGNING_KEY` (`_KEY_ID`, `_PREVIOUS_KEYS`), and `INTERNAL_API_ISSUERS` (default `orchestrator`), the services allowed to call it. The orchestrator (`InternalAPIClient`) reads, for every service in `InternalAPITargets`, `INTERNAL_API_<NAME>_URL` and that service's key, `INTERNAL_API_<NAME>_SIGNING_KEY` (`_KEY_ID`, `_PREVIOUS_KEYS`). A key that leaks from one service cannot forge calls to another. A target URL is `scheme://host:port` only (no path, query or credentials): the token is bound to the request path, so a path prefix would make every call fail with 401. Every key id (`TEMPORAL_PAYLOAD_KEY_ID`, the `INTERNAL_API_*_KEY_ID`s and the ids in `_PREVIOUS_KEYS`) is 1 to 32 letters, digits, `_` or `-`.

## Production checks

`APP_ENV` must be `development`, `test`, `staging` or `production`. In every environment but `development` (so `test`, `staging` and `production`), `Load` also refuses a configuration that would send data or credentials in the clear or with a development default: `POSTGRES_DSN` must set `sslmode=require`, `verify-ca` or `verify-full` and carry a non-default password; every configured Redis needs a non-default password; MinIO needs TLS and a non-default secret; `MONGO_URI` needs TLS (`tls=true` or `mongodb+srv`); certificate checks may not be disabled, and it must authenticate, with a user and a non-default password or with `authMechanism=MONGODB-X509`; SMTP needs `SMTP_STARTTLS=true`. Redis has no TLS setting in this config: only its passwords are checked, and its transport must be a private network or TLS at a proxy. Kafka and Temporal have neither a credential nor a TLS setting here: their transport and authentication are the network's alone. The development defaults are listed in `production.go`.
