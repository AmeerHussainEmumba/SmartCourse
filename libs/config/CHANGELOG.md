# Changelog — libs/config

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`. A change that removes or alters an exported identifier, or alters behaviour this module's README documents, is a major-version change once the module is being tagged.

## [Unreleased]

- Pre-merge review fixes (2026-12-20): `INTERNAL_API_<NAME>_URL` must be `scheme://host:port` with no path, query, fragment or credentials (the token binds the request path, so a prefix meant 401 on every call). Key ids (`TEMPORAL_PAYLOAD_KEY_ID`, `INTERNAL_API_*_KEY_ID`, ids in `_PREVIOUS_KEYS`) no longer accept `.`, matching `libs/internalapi`, which refused such an id at start-up.

- Schema redesign PR 11 review fix (2026-12-20): the production checks now also apply to `APP_ENV=test` (only `development` is exempt), and `MONGO_URI` must authenticate: a user with a non-default password, or `authMechanism=MONGODB-X509`. A URI with no credential at all used to pass. The doc comment no longer claims Kafka and Temporal passwords are checked (this config has none).

- Schema redesign PR 2 review fix (2026-12-18): `AUTH_REDIS_WAIT_REPLICAS=0` is refused at startup when `APP_ENV` is `staging` or `production` (a revoked authorization entry must reach a standby before its delete is reported done); development and test still accept 0 for a single local Redis.

- **Breaking, schema redesign PR 9a:** `JobsConfig.AnalyticsReconcileInterval`, `RepairDerivedInterval` and `EnrollmentCountInterval` are removed and `JOBS_ANALYTICS_RECONCILE_INTERVAL`, `JOBS_REPAIR_DERIVED_INTERVAL` and `JOBS_ENROLLMENT_COUNT_INTERVAL` are no longer read or validated: no job uses them since the redesign (the twice-daily stats check replaced the reconcilers and the derived-data repair).

- `APP_ENV` must be development, test, staging or production; staging and production refuse: Postgres without `sslmode=require|verify-*`, empty or development-default passwords (Postgres, Redis, MinIO), MinIO (both endpoints) without TLS, MongoDB without TLS or with certificate checks off, SMTP without STARTTLS.

- Removed `PROCESSED_EVENTS_RETENTION` and `JobsConfig.ProcessedEventsRetention` with the `processed_events` table.

- `InternalAPITargets` adds `analytics` and `notification`.

- Redesign (2026-12-17): `RedisConfig` has three instances (`Auth`, `Queues`, `Cache`; `REDIS_<ROLE>_ADDR`, `_PASSWORD`, `_DB`) and `REDIS_ADDR` is gone; the internal API has a key per service (`INTERNAL_API_<NAME>_SIGNING_KEY` on the orchestrator, `Targets`) and `INTERNAL_API_ISSUERS` on the services. `SMTPConfig.PoolSize` (`SMTP_POOL_SIZE`, default 4, 1 to 64) and `PoolIdleTimeout` (`SMTP_POOL_IDLE_TIMEOUT`, default 30s) size the pooled SMTP client (redesign PR 8).

- `INTERNAL_API_IDENTITY_URL` is required by the orchestrator (`InternalAPIClient`), `Requirements.InternalAPIAddr` gives each service its own default `INTERNAL_API_ADDR` (`:8191` course-api, `:8190` identity-api). `identity-worker` no longer requires Kafka or the Schema Registry.

- `INTERNAL_API_*` settings (`InternalAPIServer` and `InternalAPIClient` requirement groups; one shared key-ring loader with the payload key); `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, `TEMPORAL_PUBLISH_TASK_QUEUE`, `TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES` (ADR-0039).

- `Requirements.TemporalCodec` and `TemporalConfig.PayloadKey`, `PayloadKeyID`, `PreviousPayloadKeys` (ADR-0038 (c)): `TEMPORAL_PAYLOAD_KEY` (base64, 32 bytes, required when the group is requested), `TEMPORAL_PAYLOAD_KEY_ID` (default `k1`), `TEMPORAL_PAYLOAD_PREVIOUS_KEYS` (`id=base64,...`). The published placeholder and low-entropy keys are refused outside `APP_ENV=development`; no message echoes a key. Course and identity binaries (course-api, course-worker, identity-api, identity-worker, identity-admin) ask for it.
- `JobsConfig.PendingUsersInterval` (`JOBS_PENDING_USERS_INTERVAL`, default 1m) and `PendingUserGrace` (`PENDING_USER_GRACE`, default 2m, 30s to 24h): identity-worker's pending-user sweeper (ADR-0038).
- `JobsConfig.PendingUsersInterval` (`JOBS_PENDING_USERS_INTERVAL`, default 1m) and `PendingUserGrace` (`PENDING_USER_GRACE`, default 2m, 30s to 24h): identity-worker's pending-user sweeper (ADR-0038).
- `Requirements.TemporalCodec` and `TemporalConfig.PayloadKey`, `PayloadKeyID`, `PreviousPayloadKeys` (ADR-0038 (c)): `TEMPORAL_PAYLOAD_KEY` (base64, 32 bytes, required when the group is requested), `TEMPORAL_PAYLOAD_KEY_ID` (default `k1`), `TEMPORAL_PAYLOAD_PREVIOUS_KEYS` (`id=base64,...`). The published placeholder and low-entropy keys are refused outside `APP_ENV=development`; no message echoes a key. Course and identity binaries (course-api, course-worker, identity-api, identity-worker, identity-admin) ask for it.

- Breaking (ADR-0037): removed `RelayConfig`, `Config.Relay`, `Requirements.Relay`, `RELAY_WORKERS` and the pool rule. `Jobs.OutboxPruneInterval`/`JOBS_OUTBOX_PRUNE_INTERVAL` is now `Jobs.PruneInterval`/`JOBS_PRUNE_INTERVAL`; `Jobs.OutboxRetention`/`OUTBOX_RETENTION` is now `Jobs.FlowResultsRetention`/`FLOW_RESULTS_RETENTION` (default 168h; validated, but the workers still prune with a fixed 7-day constant). `TEMPORAL_TASK_QUEUE`/`TemporalConfig.TaskQueue` is split into `TEMPORAL_COURSE_TASK_QUEUE` (`CourseTaskQueue`, default `course-flows`) and `TEMPORAL_IDENTITY_TASK_QUEUE` (`IdentityTaskQueue`, default `identity-flows`); added `TEMPORAL_MAX_CONCURRENT_ACTIVITIES` (`MaxConcurrentActivities`, default 16, at least 1). Doc comments on the Kafka produce timeout follow the publish step (30 s per attempt).
- Removed `TemporalConfig.ActivityQueue` and `TEMPORAL_ACTIVITY_QUEUE`; `TEMPORAL_TASK_QUEUE` is the one queue of the publish workflow and its activities and its default is now `course-publish` (was `publish-workflows`) (ADR-0036). README: `publishing-worker` is no longer a user of `TemporalConfig`.
- Added `Config.Jobs.RepairDerivedInterval` (`JOBS_REPAIR_DERIVED_INTERVAL`, default `15m`): the tick of course-worker's search-index and cache repair job (ADR-0025 amendment). Same rule as the other intervals (whole minutes dividing 60, or whole hours dividing 24); a bad value fails `Load` in every binary. Additive. Tests: `TestLoad_AsynqAndJobs_Defaults`, `TestLoad_AsynqAndJobs_Rejects`.

- Added `Requirements.Relay`. The startup check that `POSTGRES_MAX_OPEN_CONNS` is at least 2 x `RELAY_WORKERS` now applies only to a binary that runs a relay (`Load`/`AllRequirements`, identity-worker, course-worker). Before, every binary with Postgres was held to it, so a small pool on an API or the identity-admin CLI was rejected for a relay it does not run. Test: `TestLoadWith_NoRelay_SmallPoolIsAccepted`.

- README and comments: stale `services/worker`, shared-worker and API-port `/metrics` statements corrected for the split (per-service `search_path` and role, `METRICS_HTTP_ADDR` is every binary's internal listener, Temporal users, `LoadWith(Requirements{})` for publishing-worker). No code change.

- **Breaking.** Kafka is the only event transport. Removed `EVENT_TRANSPORT`, `KafkaConfig.Transport`, `KafkaConfig.KafkaEnabled()`, `TransportInProcess` and `TransportKafka`; a stale `EVENT_TRANSPORT` is ignored. Removed `Config.Admin`, `AdminConfig` and `ADMIN_HTTP_ADDR` (the admin surface is audit-api now).
- Added `Requirements.Kafka` (`KAFKA_BROKERS` and `SCHEMA_REGISTRY_URL` required and validated for a binary that asks; unrequested, they are not read) and `Requirements.Mongo` (`MONGO_URI` required; its shape is validated whenever it is set). `AllRequirements()` and `Load()` stay as they were: they request neither. The Kafka tuning keeps its defaults and is validated in every binary.
- Added `Config.Jobs.ProcessedEventsRetention` (`PROCESSED_EVENTS_RETENTION`, default `336h`; zero, negative or unparsable is a startup error) and `DefaultProcessedEventsRetention`, replacing the `os.Getenv` reads in course-worker, analytics-worker and notification-worker.

- Added `LoadWith(Requirements)` and `AllRequirements()`: a binary declares which required groups it needs (`Postgres`, `Redis`, `MinIO`, `JWT`, `Argon`). A group that is not requested is neither required nor validated. `Load()` is `LoadWith(AllRequirements())` and behaves exactly as before. The publishing worker uses `LoadWith(config.Requirements{})`. Additive.

- `TemporalConfig.ActivityQueue` (`TEMPORAL_ACTIVITY_QUEUE`, default `course-activities`); `TEMPORAL_TASK_QUEUE` is now the WORKFLOW queue and its default changed from `course-publish` to `publish-workflows` (`libs/contracts/publishing`). A deployment that sets `TEMPORAL_TASK_QUEUE` keeps its value for the workflow, and the activities move to the activity queue: the worker serves both.

- Kafka consumer retry defaults lengthened to 8 attempts, 500 ms base, 30 s cap (about a minute in all), because a handler that depends on another consumer group's mirror (the certificate issuer needs the student name) must outlast that group lagging or starting; with the old 5 x 200 ms it could exhaust in about 3 seconds and park the event. Found by E2E scenario E01.
- Added `Config.Telemetry` (`TelemetryConfig`, new file `telemetry.go`): `OTEL_EXPORTER_OTLP_ENDPOINT` (host:port or http(s) URL; empty means tracing off), `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`, `OTEL_TRACES_SAMPLER_ARG` (0 to 1, default 1), `METRICS_ENABLED` (default true), `METRICS_HTTP_ADDR` (default `:9100`, the worker). All optional; shape-validated at `Load`, never dialled; a URL's credentials are refused and never echoed.

- Added `Config.Mongo` (new file `mongo.go`): `MONGO_URI` (optional; `mongodb://` or `mongodb+srv://`, never echoed in errors), `MONGO_DATABASE` (default `smartcourse`), `MONGO_CONNECT_TIMEOUT` (5s), `MONGO_SERVER_SELECTION_TIMEOUT` (3s), `MONGO_OP_TIMEOUT` (5s); timeouts must be above zero and at most 2m. And `Config.Admin` (new file `admin.go`): `ADMIN_HTTP_ADDR`, a `host:port`, default `:8093`. `Load` fails for a bad value in every binary; defaults are unaffected. Additive.
- Added `Config.Kafka` (new file `kafka.go`): `EVENT_TRANSPORT` (`inprocess` default, or `kafka`; any other value fails `Load` in every binary), `KAFKA_BROKERS` (comma-separated host:port) and `SCHEMA_REGISTRY_URL` (http or https), both required and validated only when the transport is `kafka`, and the tuning `KAFKA_CONSUMER_MAX_IN_FLIGHT` (1 to 256, default 4), `KAFKA_CONSUMER_MAX_ATTEMPTS` (1 to 100, default 5), `KAFKA_CONSUMER_BACKOFF_BASE` (200ms) and `KAFKA_CONSUMER_BACKOFF_MAX` (10s, at least the base), `KAFKA_CONSUMER_SHUTDOWN_TIMEOUT` (30s), `KAFKA_PRODUCE_TIMEOUT` (20s, at most 25s). `KafkaConfig.KafkaEnabled()`. The defaults leave behaviour unchanged. Additive.

- Added `Config.Asynq` and `Config.Jobs` (new file `asynq.go`): `ASYNQ_CRITICAL_CONCURRENCY` / `ASYNQ_DEFAULT_CONCURRENCY` / `ASYNQ_LOW_CONCURRENCY` (1 to 256; default 10/5/3, RFC §10.2), `ASYNQ_MAX_RETRY` (0 to 25, default 5), `ASYNQ_BACKOFF_BASE` (2s) and `ASYNQ_BACKOFF_MAX` (10m, at least the base), `ASYNQ_SHUTDOWN_TIMEOUT` (30s), `OUTBOX_RETENTION` (1h to 365d, default 168h) and the five scheduled-job intervals `JOBS_RECONCILE_PUBLISHES_INTERVAL`, `JOBS_ANALYTICS_RECONCILE_INTERVAL` (1m each), `JOBS_ENROLLMENT_COUNT_INTERVAL`, `JOBS_IDEMPOTENCY_PRUNE_INTERVAL`, `JOBS_OUTBOX_PRUNE_INTERVAL` (1h each). An interval must be a whole number of minutes that divides 60, or whole hours that divide 24 (`CronSpec` renders it as the cron expression the asynqx scheduler needs). `Load` fails for a value outside these in every binary; the defaults are unaffected. Additive.

- Added optional `MinIOConfig.PublicEndpoint` (`MINIO_PUBLIC_ENDPOINT`): the endpoint written into pre-signed URLs for browsers, when it differs from the internal `MINIO_ENDPOINT`. Additive; empty means the same as `Endpoint`.

- Added `RELAY_WORKERS` (1 to 64, default 4) as `Config.Relay.Workers`, and a startup check that `POSTGRES_MAX_OPEN_CONNS` is at least 2 x `RELAY_WORKERS` (ADR-0027: each relay worker holds a claim connection while its handlers need another). `Load` now fails for a smaller pool in every binary; the defaults (20 and 4) are unaffected. `services/worker` now passes `Relay.Workers` to `relay.WithWorkerCount`.

- Added `ARGON2_MAX_CONCURRENT` (1 to 1024; default derived from GOMAXPROCS and parallelism, clamped to 2..8) and `ARGON2_QUEUE_TIMEOUT` (default 5s, max 1m), exposed as `Argon2Config.MaxConcurrent` / `QueueTimeout`, plus `DefaultArgon2MaxConcurrent` (F-26 residue). Additive.

## [0.1.0] - not yet tagged

- Module created by the module split (ADR-0026, `docs/plans/module-split.md`). Nothing has been tagged; consumers reference it through a `replace` directive.
