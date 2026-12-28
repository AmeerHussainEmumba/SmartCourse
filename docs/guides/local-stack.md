# The local stack

How `docker-compose.yml` runs the ten-process topology (the ten long-running binaries; `identity-admin` is a one-shot CLI) (`docs/plans/microservices-split.md` sections 2 and 6) on one machine: profiles, ports, per-service Postgres roles, memory and known issues. Everything is published on `127.0.0.1` only and uses local-dev placeholder credentials.

## Profiles

Profiles are cumulative (ADR-0018). Each `make` target maps to one `docker compose --profile <name> up -d`.

| Profile / target | Contains |
|---|---|
| `core` / `make dev-core` | postgres, pgbouncer, redis-auth + redis-auth-standby, redis-queues, redis-cache, minio + minio-init, mailpit, kafka + kafka-init, schema-registry + schema-init, mongodb, temporal, swagger-ui, and ten binaries: identity-api, identity-worker, course-api, course-worker, orchestrator-worker, analytics-api, analytics-worker, notification-worker, audit-api, audit-worker |
| `workflow` / `make dev-workflow` | `core` + temporal-ui (Temporal itself is in `core`) |
| `observability` / `make dev-observability` | `workflow` + prometheus, grafana, jaeger, kafka-ui, pgadmin, redis-commander, mongo-express (every binary exports OTLP to `jaeger:4318`; the exporter just drops spans when Jaeger is not running; Kafka UI is a read-only browser for topics, events and consumer lag on port 8094; pgAdmin, Redis Commander and Mongo Express are local browsers for Postgres, Redis and MongoDB on 8095 to 8097; the four Redis exporters feed Prometheus's Redis alerts; nothing depends on any of them) |
| `full` / `make dev-full` | everything |

**Temporal is in `core`.** Every write that produces an event (account activation, role changes, enrollment, withdrawal, lesson completion, archive, unarchive, delete, publish) is a Temporal workflow started by `identity-api`, `course-api` or a worker's job and run by `orchestrator-worker`, the only Kafka publisher (ADR-0037, ADR-0039; the orchestrator's steps call the internal listeners of `identity-api` (`:8190`), `course-api` (`:8191`), and, for the stats check, `analytics-api` (`:8192`) and `notification-worker` (`:8193`), which are never published to the host). With Temporal down those routes answer 503 within about 5 seconds and the processes report `degraded` on their `temporal` readiness check. With the orchestrator down, course writes are accepted or queued but do not finish until it is back. `identity-admin` needs Temporal, `orchestrator-worker` and `identity-api` (its internal listener) too (it waits up to two minutes for the bootstrap workflow). `workflow` only adds the Temporal UI, at port 8088. Settings: `TEMPORAL_COURSE_TASK_QUEUE`, `TEMPORAL_IDENTITY_TASK_QUEUE`, `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE` and `TEMPORAL_PUBLISH_TASK_QUEUE` (the four queues the orchestrator serves) and `TEMPORAL_MAX_CONCURRENT_ACTIVITIES` (default 16); the `x-env-temporal` block of `docker-compose.yml` sets them. **Temporal payloads are encrypted** (ADR-0038): every binary that connects to Temporal needs `TEMPORAL_PAYLOAD_KEY`, a base64 key of 32 bytes (`openssl rand -base64 32`). `env.example` and the `x-env-temporal` block of `docker-compose.yml` carry a published development placeholder, so `make dev-core` works on a fresh clone; outside `APP_ENV=development` the binaries refuse to start with it. The Temporal UI (port 8088) therefore shows ciphertext for payloads, on purpose. To rotate, give the new key a new `TEMPORAL_PAYLOAD_KEY_ID` and move the old one to `TEMPORAL_PAYLOAD_PREVIOUS_KEYS` (`id=base64`); every binary must carry the same keys. `make dev-events` is a deprecated alias of `dev-core` (Kafka, the registry and MongoDB moved into `core`). `make dev-down` stops every profile; `docker compose down -v` also deletes the data volumes (`pgdata`, `miniodata`, `temporaldata` and the Redis volumes).

`make dev-core UP_FLAGS=--build` rebuilds the images (plain `up -d` only builds the ones that do not exist yet).

## First run

```bash
make stack-up        # postgres + registry, migrate-up (+ roles), register-schemas, every service, then identity-admin
# or by hand:
make dev-core && make migrate-up && make register-schemas
docker compose run --rm --no-deps --entrypoint identity-admin \
  -e IDENTITY_ADMIN_EMAIL=admin@smartcourse.local -e IDENTITY_ADMIN_PASSWORD='...' identity-api
```

`make stack-up` creates the admin only when `IDENTITY_ADMIN_EMAIL` and `IDENTITY_ADMIN_PASSWORD` are set (environment or `.env`; the password follows the registration rules, 8 to 128 characters). It uses the published ports with the dev DSN unless `.env` overrides `POSTGRES_DSN`, and is safe to repeat. `STACK_PROFILE=core` limits it to `core`. Migrations never run on container start (RFC 5.8): the workers retry a few times (`restart: on-failure:5`) when started before `migrate-up`, so run it promptly or use `stack-up`, which migrates before starting them.

The `identity-admin` binary ships in the identity-api image; `--entrypoint identity-admin` is needed because the image's entrypoint is `identity-api` (the command in `env.example` omits it).

## Ports (host, 127.0.0.1)

| Port | What | Port | What |
|---|---|---|---|
| 8090 | identity-api | 9101 | identity-api internal listener |
| 8091 | course-api | 9102 | course-api internal listener |
| 8092 | analytics-api | 9103 | analytics-api internal listener |
| 8093 | audit-api | 9104 | audit-api internal listener |
| 8089 | Swagger UI | 9111 | identity-worker internal listener |
| 8088 | Temporal UI | 9112 | course-worker internal listener |
| 8025 / 1025 | Mailpit web+API / SMTP | 9113 | analytics-worker internal listener |
| 8081 | Schema Registry | 9114 | notification-worker internal listener |
| 8094 | Kafka UI (read-only) | 9117 | orchestrator-worker internal listener |
| 8095 | pgAdmin (Postgres; local superuser, session opened read-only) | | |
| 8096 | Redis Commander (read-only) | | |
| 8097 | Mongo Express (read-only) | | |
| 5433 / 6432 | Postgres / PgBouncer | | |
| 6380 / 6381 / 6382 | Redis auth / queues / cache | | |
| 9002 / 9003 | MinIO S3 / console | 9116 | audit-worker internal listener |
| 29092 | Kafka (host listener) | 7233 | Temporal |
| 27017 | MongoDB | 9090 / 3001 / 16686 | Prometheus / Grafana / Jaeger UI |

APIs listen on 8080 inside their container. The internal listener (container port 9100 in every binary) serves `/metrics`, `/health/live` and `/health/ready`; `/metrics` is never on a public port (checked: 404 on 8090 to 8093). The containers' healthchecks probe `/health/ready` there, and `depends_on` uses them: services wait for Postgres and Redis (healthy), the workers also for `kafka-init` and `schema-init` (completed), audit for MongoDB, notification-worker for Mailpit, course-api for `minio-init`.

## Per-service Postgres roles

Each binary with Postgres connects with its own role and `POSTGRES_SEARCH_PATH=<schema>,public` (ADR-0024, split plan 3.2). The roles come from `scripts/db-roles.sh`, which the postgres container runs on the first start of an empty volume (so a fresh stack has them before any migration) and `make migrate-up` / `make db-roles` re-run.

| Binaries | Role | Search path |
|---|---|---|
| identity-api, identity-worker, identity-admin | `svc_identity` | `identity,public` |
| course-api, course-worker | `svc_course` | `course,public` |
| analytics-api, analytics-worker | `svc_analytics` | `analytics,public` |
| notification-worker | `svc_notification` | `notification,public` |
| audit-api, audit-worker | none (no Postgres) | |

The dev passwords default to the values in `env.example` (`svc_<x>_dev`); the compose file reads `SVC_<X>_PASSWORD` from `.env` or the shell if you change them, for the postgres init and the DSNs alike (change all or none). Temporal's own databases use the owner login `smartcourse`.

## Memory

The default Docker Desktop VM is about 8 GB (`docker info` here: 7.75 GiB). Measured with `docker stats --no-stream` on 2026-11-25 (Docker 29.5.3, apple silicon VM, images already built):

| Moment | Containers | Sum of container memory |
|---|---|---|
| `workflow` profile, a minute after the flow below | 20 running | about 2.6 GB |
| `workflow` + Prometheus, Grafana, Jaeger, a few minutes later | 23 | about 2.6 GB (Grafana alone about 620 MiB; the Go services had settled to 15 to 150 MiB each) |
| `observability` profile with Kafka UI, after a drill session (2026-12-07, Docker 29.5.3) | 24 | about 3.8 GB in total; Kafka UI itself about 315 to 375 MiB (`JAVA_OPTS=-Xmx384m`). The total is higher than the row above because this stack had run seeds, drills and a larger data set, so do not read the difference as the cost of Kafka UI alone. Measured separately on 2026-12-08 (27 containers): pgAdmin about 280 MiB, Redis Commander about 78 MiB, Mongo Express about 85 MiB |

Largest consumers (second snapshot): Kafka about 405 to 490 MiB, Schema Registry about 340 MiB, Temporal about 280 MiB, MongoDB 95 to 285 MiB, Postgres about 200 MiB, MinIO about 140 MiB, identity-api about 150 MiB (argon2 hashing), Grafana about 620 MiB. Every Go binary stayed under 150 MiB.

Tuning in `docker-compose.yml`:

- **Kafka**: `KAFKA_HEAP_OPTS=-Xms256m -Xmx512m` (the image default is a 1 GiB heap). Measured: a default-heap broker idle for 40 s used 340 MiB; the capped broker carrying the whole flow used 405 to 490 MiB, i.e. the cap bounds the heap at 512 MiB while the broker grows with load instead of reserving 1 GiB. Not measured: a sustained load test, so raise the cap in a `docker-compose.override.yml` for that. `kafka-init` gets a 128 MiB heap (it only lists and creates topics).
- **Schema Registry**: `SCHEMA_REGISTRY_HEAP_OPTS=-Xms128m -Xmx256m`; it settled at about 330 to 340 MiB resident (JVM overhead on top of the heap).
- **MongoDB**: `--wiredTigerCacheSizeGB 0.25` (the default cache is half of RAM minus 1 GiB).
- Redis, Postgres, Temporal, MinIO: defaults.

## What was verified (2026-12-18, the redesigned build)

The first run of the redesigned build (schema redesign, rd-12-wrapup at `b28bf92`) on the real Compose stack, which the E2E harness does not use (it bypasses PgBouncer and runs one Redis per role without the compose wiring). A disposable project (`COMPOSE_PROJECT_NAME=sc-compose`, fresh volumes, removed with `down -v`) in a scratch worktree, on Docker 29 / Compose v5.1.4, apple silicon, an 8 GB VM. No `.env` was used: the compose defaults (the `env.example` development values) applied. Another project on the machine already published 5433, 6432 and 9002/9003, so an uncommitted `docker-compose.override.yml` moved `postgres`, `pgbouncer` and `minio` to 15433, 16432 and 19002/19003 (with `ports: !override`) and set course-api's `MINIO_PUBLIC_ENDPOINT` to match; nothing else differed from the committed file.

- `make stack-up STACK_PROFILE=full UP_FLAGS=--build` (with `STACK_DSN` on 15433 and the admin variables set) took about 110 s with the Go module cache warm and the images just built: the five migration sets and the roles applied, 19 schema subjects registered (the 15 event messages and the four topic value subjects), all BACKWARD, every long-running container of the `full` profile came up (36 containers: all ten binaries, PgBouncer, the three Redis roles and the auth standby, the four Redis exporters, Kafka, Schema Registry, MongoDB, MinIO, Mailpit, Temporal with its own `temporal-db`, Temporal UI, Prometheus, Grafana, Jaeger, Kafka UI, pgAdmin, Redis Commander, Mongo Express, Swagger UI), every container with a healthcheck reported healthy, and `kafka-init`, `schema-init` and `minio-init` exited 0. `identity-admin` created the first admin.
- All ten internal listeners answered `/health/ready` 200 `ready` with every check `ok` (the binaries behind PgBouncer read their `search_path` from the role default as ADR-0046 says; the orchestrator's four internal-API checks, Kafka and Temporal ok). identity-worker logged one non-fatal `temporal` readiness failure at boot, before Temporal accepted connections, and none after.
- `make seed` (the rewritten `tools/seed`) created 15 accounts through signup, the Mailpit link and the admin role endpoint, 6 courses (4 live, 1 draft, 1 archived), 6 enrollments and 9 lesson completions in about 2 minutes, most of it waiting out the per-IP signup limit (5 a minute; compose does not set `TRUSTED_PROXIES`). A second `make seed` created nothing: `0 created, 15 already existed`, `0 created, 6 already existed`, no completions sent.
- `scripts/verify-deliverables.sh` (every live row, not the E rows, `MINIO_URL=http://localhost:19002`): 28 passed, AD-3 skipped (superseded by ADR-0043). This covers signup and login, authoring, publish (a second click joins the run; `live`), search, enrollment (201, duplicate 409, the Idempotency-Key replay, 10 concurrent requests with one key making one enrollment), progress, the asset upload through the pre-signed URL and VerifyAssets failing a never-uploaded asset, the enrollment mail in Mailpit through `notification:critical`, `enrollment.events` keyed by the enrollment id, the MongoDB archive, the Schema Registry subjects (all BACKWARD), analytics (platform, course stats for the owner only, daily enrollments, popular courses), `GET /admin/failed-events`, every binary's `/metrics`, Prometheus with 15 targets all up (the ten binaries, the four Redis exporters and itself), the Grafana dashboard and Jaeger traces from the services.
- By hand: the catalogue listed the live courses (not the draft or the archived one); `GET /admin/audit-log` held `course.course_published`, `course.course_archived`, `course.publish_failed`, `identity.user_role_changed` and `progress.certificate_issued` records; `GET /analytics/platform` counted 20 students, 5 instructors and 7 published courses; the topics were `identity.events`, `course.events`, `enrollment.events`, `resync.events` and the four `retry.*` topics. No service logged an error other than the expected activity refusals (duplicate and unknown-course enrollments, the missing asset).
- Memory: 36 containers, about 3.3 GB together after the run.

Not verified on this run: a cold build without the Go module cache; a Linux or Windows host; outages (Kafka, MongoDB, Temporal, the auth Redis failover to its standby) on this stack, which the E2E scenarios cover on their own topology; the stats check schedule firing (07:00 and 19:00); load.

## What was verified (2026-11-25)

A disposable project (`COMPOSE_PROJECT_NAME=sc-split`, fresh volumes, removed with `down -v`; the then-pinned official MinIO images could not be pulled, so a scratch override pointed `minio` and `minio-init` at locally cached `latest` images; since replaced by the `pgsty/minio` fork, see "Object store image" below): `make stack-up` took 46 s with every image and the Go module cache already built and the `migrate` CLI cached. It started the `workflow` profile and all long-running containers reported healthy. The roles existed, the six migration sets applied, 15 schema subjects registered, `identity-admin` created the first admin. All ten internal listeners answered 200 on `/health/ready` and `/metrics`, and the four public API ports answered 404 on `/metrics`. Then over HTTP: admin login, two registrations, role change to instructor, a course with a module and a lesson, publish (202) and `ready` about 1 s later through Temporal and publishing-worker, an enrollment (201). Afterwards: `identity.outbox` 5 of 5 and `course.outbox` 2 of 2 rows published (max attempts 0); topics `identity.events`, `course.events`, `enrollment.events`, `progress.events` and the six `retry.*` topics existed; Mailpit held the welcome mails and "You are enrolled in Proof of Stack"; `GET /analytics/platform` and the course stats showed 1 active enrollment; MongoDB `events` held 7 archived events (identity.user_registered 3, identity.user_role_changed 2, course.course_published, enrollment.student_enrolled) and `audit-api` listed no failed events; Prometheus showed all ten targets UP, all 9 rules then in the file loaded (there are now 10, with `DeadLetterRecordHeld`), and the dashboard expressions returned data. A second round (three more students enrolling) was run after the Redis change below: 10 mails sent, no `handler not found`. (`progress.events` existed then; the redesign moved its events to `enrollment.events`.)

Not verified: a cold run including image builds and the Go module download; Windows or Linux hosts; Docker VMs smaller than 8 GB; behaviour under load; Kafka or MongoDB outages on this stack; `make stack-up` with `STACK_PROFILE=core`; the e2e harness.

## Redis persistence

Since ADR-0045 there are three Redis instances (plus the auth standby), each `redis:7-alpine` with its own password and a 256 MB `maxmemory`:

| Service | Holds | Persistence |
|---|---|---|
| `redis-auth` (host `127.0.0.1:6380`) and `redis-auth-standby` (its replica) | the authorization entries (ADR-0042); deletes confirmed with `WAIT 1` | `appendonly yes`, named volumes `redisauthdata`, `redisauthstandbydata`; `noeviction` |
| `redis-queues` (host `127.0.0.1:6381`) | the Asynq queues and the rate limits | `appendonly yes`, named volume `redisqueuesdata`; `noeviction` |
| `redis-cache` (host `127.0.0.1:6382`) | what Postgres can rebuild: course outlines, analytics figures (10 s) | none (`--save ""`, `appendonly no`), `allkeys-lru`: disposable by design |

The named volumes survive `docker compose down` (not `down -v`). Everything in Redis is still rebuildable: a lost authorization entry answers 401 `auth_entry_missing` and identity writes it again on the next refresh or login (ADR-0042); a lost cache entry is read from Postgres. Before ADR-0045 a single `redis` service ran with no command and an anonymous volume, so `down` without `-v` lost its data (tested 2026-11-27); that is no longer the case. Not tested: production Redis, which this repository does not describe.

## Object store image

`minio` runs `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` and `minio-init` runs `pgsty/mc:RELEASE.2026-11-12T00-00-00Z` (both pinned by tag and digest in `docker-compose.yml`): a third-party community fork of MinIO, AGPLv3, used because the official `minio/minio` and `minio/mc` images can no longer be pulled on a fresh machine. Same ports (9002 S3, 9003 console), same `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`, same `/minio/health/live`. Verified 2026-11-25 on a disposable project (`sc-minio`): bucket created by `minio-init`, pre-signed PUT, a lesson referencing the asset, publish to `ready`, and a missing or wrong asset failing the publish. Risk and revert steps: ADR-0019 amendment.

## Upgrading a stack that already has data

Run `make migrate-up` **before** starting or restarting the new binaries. The schema redesign (ADR-0040) replaced every earlier migration with one fresh `000001` per service, so a database migrated by a build from before it cannot be upgraded in place: wipe the volume (`down -v`) and start again. A fresh database runs every migration in order, so the README quick start needs no extra step.

Compose projects keep their volumes. A stack started under the default project name `smartcourse` from an older checkout still holds that old database; for a clean slate run `docker compose --profile workflow --profile observability down -v` in that project (this deletes its data) or start a new project with another `COMPOSE_PROJECT_NAME`.

### Deploying a workflow whose commands changed: drain first

A Temporal workflow replays its history on the new code. When a change adds, removes or reorders a workflow's commands (an activity, a child workflow, a timer) without a `workflow.GetVersion` gate, an open run replayed on the new build fails with a nondeterminism error. Nothing is deployed yet, so these changes are not gated; the orchestrator CHANGELOG marks each one **Drain before deploy**. Before rolling such a change out over a running system:

1. Stop new runs of the affected workflow at the source (for publish: hold course-api's publish endpoint, or deploy at a quiet time).
2. Wait until no run of it is open: `temporal workflow list --query 'WorkflowType="PublishCourseWorkflow" AND ExecutionStatus="Running"'` returns nothing (or watch the Temporal UI, `make dev-workflow`). Do not terminate a publish run to hurry this: one that has committed Promote would not hand off its `course_published`.
3. Deploy the services and `orchestrator-worker` together when the change also adds an internal route.

Example: the publish refresh-cache step (`PublishRefreshCache`, after Promote, beside the hand-off of `course_published`) added an activity to `PublishCourseWorkflow` and the route `/internal/v1/publish/refresh-cache` on course-api, so open publish runs are drained and course and the orchestrator are deployed together.

## Known issues

- **Asynq queues were shared between workers (fixed: per-service queue namespace).** identity-worker, course-worker, analytics-worker and notification-worker used the same queue names (`critical`, `default`, `low`) in one Redis database, so a worker dequeued other services' tasks and archived them (`handler not found for task "notification:deliver"`, a mail delivery left `pending`). Each worker now prefixes its queues with its service name (`identity:low`, `notification:critical`, ...; `libs/asynqx` `Namespace`), so all services share Redis database 0 again and the compose file has no per-worker `REDIS_DB`. The `queue` label of `asynq_queue_depth` / `asynq_retry_count` carries the prefixed name. Verified in a cold-start compose run (2026-11-26): the queues in Redis are `notification:critical`, `course:low`, `analytics:low`, and the workers export their depth and retry gauges.

  **Upgrading a Redis that an older build used:** the unprefixed queues (`critical`, `default`, `low`, with keys `asynq:{critical}:...`) are no longer served by any worker, so tasks still waiting in them are never run. Before deploying, drain them with the old build (queue depth 0), or after deploying check `redis-cli smembers asynq:queues` for names without a service prefix and delete or re-enqueue what is left. A development Redis can simply be flushed (`redis-cli flushall`); `make dev-down` removes the container, and the next `up` starts with a new anonymous volume, leaving the old one orphaned (see "Redis persistence").
- `identity-admin` logs a GORM `record not found` line at error level when it creates the first admin (the lookup that precedes the insert); the command succeeds. Cosmetic.
- Starting without the `observability` profile still logs one `opentelemetry error ... no such host` warning a minute per binary (the OTLP endpoint is set to `jaeger:4318`); remove `OTEL_EXPORTER_OTLP_ENDPOINT` from `x-env-base` to silence it.
- Temporal's auto-setup logs `Namespace default is not found` errors while it creates the namespace on first start; they stop once it is created.
- `make seed` is a plain HTTP client of the published ports (`tools/seed/README.md`); it creates the first admin with `identity-admin` first. It was not part of the 2026-11-25 verification run above and has not been re-verified on this stack.

## The stats check

The search-index and cache repair job (`maintenance:repair-derived-data`) and the per-minute reconcilers are gone with the schema redesign: search reads the course version's own `search_vector` and title, and a cached outline is replaced at Promote. What drifts between services (analytics' mirrors, course's `user_directory`, notification's `recipients`) is found and repaired by the twice-daily stats check, a Temporal schedule (`stats-check`, 07:00 and 19:00 Asia/Karachi) that `orchestrator-worker` creates at start (ADR-0043; `core/orchestrator/workflows/stats/README.md`). To run it now, trigger the schedule from the Temporal UI (`make dev-workflow`) or `temporal schedule trigger --schedule-id stats-check`.

## The orchestrator and the internal API (ADR-0039)

`orchestrator-worker` runs in the `core` profile (host port 9117 for its internal listener). It hosts every workflow (publish, course, identity and the stats check) and is the only Kafka publisher, and has no database: no `POSTGRES_DSN` or `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR` reaches it. It calls the services' internal listeners (`INTERNAL_API_ADDR`: `identity-api:8190`, `course-api:8191`, `analytics-api:8192`, `notification-worker:8193` inside the compose network, **not** published to the host) with a signed service token bound to the request; each service has its own key (`INTERNAL_API_SIGNING_KEY` on the service, `INTERNAL_API_<SERVICE>_SIGNING_KEY` on the orchestrator; dev placeholders in `env.example` and `docker-compose.yml`, refused outside `APP_ENV=development`; generate a real one with `openssl rand -base64 32`). If the orchestrator is down, a publish is accepted (202) and waits in Temporal until it is back; `GET /courses/{id}/publish-status` shows `publishing`. The other flows wait the same way: every call that starts a workflow answers 202 at once, and its status read shows pending until the orchestrator runs it (ADR-0048). `make dev-core` starts it with everything else.


## PgBouncer, MinIO account, limits

- **PgBouncer.** The services reach Postgres through `pgbouncer:6432` (host `127.0.0.1:6432`), in transaction pooling mode; `scripts/pgbouncer/pgbouncer.ini` holds the connection budget and what the services rely on (role search_path, PgBouncer's prepared-statement tracking, transaction-scoped advisory locks only). Migrations, `make db-roles` and pgAdmin use Postgres directly (`127.0.0.1:5433`). Only the four service roles can log in through PgBouncer: the superuser is not in its auth file, and there is no PgBouncer admin console user.
- **MinIO.** `minio-init` makes `smartcourse-assets` private and creates the scoped account the services use (`MINIO_ASSETS_ACCESS_KEY`, default `svc-assets`; policy `scripts/minio/assets-policy.json`: list, get, put and delete in that bucket only). The root user is for `minio-init` and operators.
- **Limits.** Every binary runs with a 1 CPU / 512 MiB limit and `GOMEMLIMIT=450MiB` (`x-limits-binary`, `x-env-base`); the Redis exporters with 0.25 CPU / 64 MiB (`x-limits-sidecar`).
- **Redis alerts.** The `observability` profile adds one `redis_exporter` per Redis (`redis-auth-exporter`, `redis-auth-standby-exporter`, `redis-queues-exporter`, `redis-cache-exporter`; pinned `oliver006/redis_exporter`, port 9121 on the compose network only, passwords from the same `REDIS_*_PASSWORD` variables as the instances). Prometheus scrapes them as job `redis` with label `redis` (auth, auth-standby, queues, cache). Alerts: `RedisMemoryNearLimit` (used over 90% of `maxmemory` for 5m on the noeviction instances; the LRU cache is excluded because it sits at its limit by design), `RedisDown`, `RedisAuthStandbyDown` (the auth primary has no replica, or the standby's link is down: `WAIT 1` cannot confirm, so role changes, logouts and resets answer 503) and `RedisExporterDown`.
- **Worker shutdown.** `orchestrator-worker` stops its four Temporal workers in parallel, each waiting up to 20 s for running activities (`WorkerStopTimeout`) inside the 25 s runtime shutdown; its container has `stop_grace_period: 30s` so Docker does not kill it at the default 10 s. `ActivityRetrying` fires when a Temporal activity keeps retrying (`activity_retries_total`, counted by the worker's interceptor).
- **Backups.** See `docs/guides/backup-runbook.md`.
