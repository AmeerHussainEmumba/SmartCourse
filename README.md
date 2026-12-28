# SmartCourse

A course-delivery platform backend for EduCorp: course authoring and publishing, enrollment, progress tracking, and analytics — built to stay consistent and observable under concurrent load, not just functionally correct in a single-user test.

This README is the fast path to running the system and finding your way around. For *why* it's built this way, see the docs linked at the bottom — they're not optional reading, they're where every non-obvious decision is actually explained.

## Quick start

```bash
cp env.example .env          # for native `make run-*` and the Makefile; docker compose does not need it
make dev-workflow            # the whole stack: infrastructure + the ten long-running binaries + Temporal (see Profiles below)
make migrate-up              # apply the schema (five migration sets: platform, identity, course, analytics, notification) and create the per-service Postgres roles
make seed                    # optional — creates the first admin (identity-admin), then a realistic dataset over the HTTP APIs; safe to re-run
```

On a fresh machine, `make stack-up` does the first-run sequence in one go: starts the infrastructure, runs `migrate-up`, registers the event schemas, starts every service and, when `IDENTITY_ADMIN_EMAIL` and `IDENTITY_ADMIN_PASSWORD` are set, creates the first admin (`identity-admin`).

Notes from running this on a clean clone (2026-11-29): `make seed`, the `db-roles` fallback and `scripts/verify-deliverables.sh` call `docker compose`, so if you started the stack under a different project name, export the same `COMPOSE_PROJECT_NAME` in that shell first. After `make migrate-down-all` on a running stack, restart the app containers (their pooled connections hold dropped types and fail with `cache lookup failed for type`) before `make migrate-up && make seed`. Without `make dev-observability`, workers log one "traces export ... lookup jaeger" warning a minute; that is expected.

Check it's alive (each binary also has an internal listener with `/health/ready` and `/metrics`, on `127.0.0.1` only):

```bash
curl localhost:8090/health/ready    # identity-api   (internal listener :9101)
curl localhost:8091/health/ready    # course-api     (:9102)
curl localhost:8092/health/ready    # analytics-api  (:9103)
curl localhost:8093/health/ready    # audit-api      (:9104)
curl localhost:9111/health/ready    # identity-worker; course-worker 9112, orchestrator-worker 9117, analytics-worker 9113, notification-worker 9114, audit-worker 9116
```

Browse and run every endpoint without writing curl by hand: **http://localhost:8089** (a Swagger UI reading `api/openapi.yaml` live, also started by `make dev-core`) — or `File → Import` that same file into Postman. See `docs/for-the-devs/GETTING_STARTED.md`, "Where to look while it runs".

### Services and binaries

Six modules, eleven binaries (ten long-running processes and the `identity-admin` CLI): five services plus the orchestrator. Each service is its own Go module and imports only `libs/*`.

| Service | Binary | Host port (public / internal) | What it does |
|---|---|---|---|
| identity | `identity-api` | 8090 / 9101 | register, login, tokens, profile, roles (`/auth/*`, `/me`, `/admin/users/*`) |
| identity | `identity-worker` | internal 9111 | link mails (SMTP), signup cleanup, stuck-activation restart and session pruning (it starts workflows as a client; no Temporal worker, no Kafka, ADR-0039) |
| identity | `identity-admin` | none (CLI) | creates the first admin (`make seed`, `make stack-up`) |
| course | `course-api` | 8091 / 9102 | courses, modules, lessons, assets, publish, enrollments, progress, certificates |
| course | `course-worker` | internal 9112 | the user-directory consumer (`course-user-directory`) and scheduled jobs (pruning, stale-publish release, restart of stopped archives and deletes, unused-file cleanup); runs no Temporal worker and publishes no events (it only starts workflows) |
| orchestrator | `orchestrator-worker` | internal 9117 | hosts every Temporal workflow (ADR-0039): the publish flow, the course flows (enroll, withdraw, complete, recheck, archive, delete), the identity flows and the twice-daily stats check. Its activities are HTTP calls to the services' internal APIs (no database access), and it is the only Kafka publisher; the publish activity runs on a queue of its own |
| analytics | `analytics-api` | 8092 / 9103 | read-only analytics (`/analytics/*`) |
| analytics | `analytics-worker` | internal 9113 | the event consumer (`analytics-aggregator`) and the course tombstone prune |
| notification | `notification-worker` | internal 9114 | consumers, Asynq pools, SMTP delivery (no API) |
| audit | `audit-api` | 8093 / 9104 | failed-event list, inspect and replay (admin only) |
| audit | `audit-worker` | internal 9116 | archives every event into MongoDB |

### Profiles

| Command | Starts |
|---|---|
| `make dev-core` | Postgres, Redis, MinIO, Mailpit, Kafka, Schema Registry (+ schema bootstrap), MongoDB, Temporal, Swagger UI and ten binaries: identity-api/-worker, course-api/-worker, orchestrator-worker, analytics-api/-worker, notification-worker, audit-api/-worker |
| `make dev-workflow` | `core` + the Temporal UI (http://localhost:8088). Temporal itself is in `core`: every write that publishes an event (signup activation, role changes, enrollment, progress, publishing, archiving) is a Temporal workflow, so those writes answer 503 without it |
| `make dev-observability` | `workflow` + Prometheus, Grafana, Jaeger, Kafka UI, pgAdmin, Redis Commander, Mongo Express |
| `make dev-full` | everything |

`make dev-events` still works as an alias of `dev-core` (Kafka is in `core` now); `make dev-down` stops everything (volumes are kept). `make build` / `make build-<binary>` and `make run-<binary>` build and run the binaries natively. See [`docs/guides/local-stack.md`](docs/guides/local-stack.md) for ports, per-service Postgres roles, memory and known issues, and [`docs/adr/smartcourse-adr.md` ADR-0018](docs/adr/smartcourse-adr.md#adr-0018--docker-compose-profiles-for-tiered-local-development) for why the environment is tiered.

| Host port | What |
|---|---|
| 8090 / 8091 / 8092 / 8093 | identity-api / course-api / analytics-api / audit-api |
| 9101-9104 / 9111-9117 | internal listeners (`/metrics`, `/health/*`) of the APIs / of the workers (identity 9111, course 9112, analytics 9113, notification 9114, audit 9116, orchestrator 9117) |
| 8089 / 8025 / 8088 | Swagger UI / Mailpit web / Temporal UI |
| 8094 | Kafka UI (read-only; `observability` profile) |
| 8095 | pgAdmin (Postgres browser; `observability` profile) |
| 8096 | Redis Commander (read-only; `observability` profile) |
| 8097 | Mongo Express (read-only; `observability` profile) |
| 5433 / 6380 / 6381 / 6382 / 9002 / 9003 | Postgres / Redis auth / Redis queues / Redis cache / MinIO S3 / MinIO console |
| 29092 / 8081 / 27017 | Kafka (host listener) / Schema Registry / MongoDB |
| 7233 / 9090 / 3001 / 16686 | Temporal / Prometheus / Grafana / Jaeger UI |

### Object store image

The S3-compatible object store is `pgsty/minio` (a community fork of MinIO with prebuilt images, AGPLv3), pinned by tag and digest in `docker-compose.yml`, with `pgsty/mc` creating the bucket. The official `minio/minio` and `minio/mc` images can no longer be pulled on a fresh machine, which is why. See the amendment in [ADR-0019](docs/adr/smartcourse-adr.md#adr-0019--minio-for-learning-asset-object-storage) for the risk and how to revert.

## Architecture, in one paragraph

PostgreSQL is the system of record (everything a user can assert as fact about their own account — enrolled, completed, certified — is strongly consistent, enforced by database constraints, not application code that can race). Redis and MongoDB hold only derived, rebuildable data. State changes are recorded and their side effects (analytics, notifications, the copies other services keep) happen asynchronously: a state change is a Temporal workflow (run by the orchestrator through HTTP calls to the owning service's internal API) whose database step returns the event, and a detached `PublishEventWorkflow` in the orchestrator, the only Kafka publisher, publishes it with unlimited retries, so a crash mid-request never silently loses work or desyncs a dashboard from reality (ADR-0037; it replaced the transactional outbox). The system is split into services that share no code but the libraries in `libs/*` (ADR-0033, ADR-0039): `identity`, `course`, `analytics`, `notification` and `audit`, plus the `orchestrator-worker` (which hosts every Temporal workflow), built as eleven binaries (an `-api` and a `-worker` per service where it has both; `notification-worker` has no API, and `identity-admin` is a CLI). Each service owns its Postgres schema (and, where it produces events, its own `flow_results` table and `event_seq` sequence; `course` also keeps `idempotency_keys`), and connects with its own Postgres role (`svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`; `audit` uses MongoDB only), so a query across a service boundary fails with `permission denied` instead of silently working ([ADR-0024](docs/adr/smartcourse-adr.md#adr-0024--schema-per-service-within-one-shared-database), [ADR-0033](docs/adr/smartcourse-adr.md#adr-0033--independent-services-per-service-outbox-and-idempotency-tables-kafka-only-integration-per-service-roles); the shared `platform` schema no longer exists). Services talk through Kafka events (Protobuf, Schema Registry); where one needs another's data it keeps an event-fed copy rather than reaching across. No service publishes to Kafka itself: the orchestrator publishes the events its workflow steps describe; consumers are idempotent by their own keys in the same transaction as the effect (a copy skips an event whose `event_seq` is not newer than its `last_event_seq`, a keyed insert does nothing on conflict; there is no `processed_events` table, ADR-0041). The audit service archives every event in MongoDB and replays failed ones by republishing to a per-consumer retry topic ([ADR-0034](docs/adr/smartcourse-adr.md#adr-0034--the-audit-service-archive-dead-letter-store-and-replay-as-republish)); the workflows (`core/orchestrator/workflows`, with their names and inputs in `libs/contracts/publishflow`, `courseflow`, `identityflow` and `statsflow`; no database access of their own, enforced by tests) and their activities run in `orchestrator-worker`, which has no database access and calls each service's internal API for every step (ADR-0039); the services only start workflows, and their own workers keep consumers and jobs. The costs are that Temporal is in the write path, that the orchestrator is one more thing whose outage stops writes, and that workflow payloads in Temporal's history are encrypted with a payload codec (ADR-0038) instead of being readable in the Temporal UI (`libs/contracts/identityflow/README.md`). Every binary serves `/metrics` and `/health/*` on an internal listener that is never on a public port. The RFC was revised to this topology on 2026-11-29; where any document disagrees with the code, the code wins.


```mermaid
flowchart LR
    client([Client]) --> idapi[identity-api]
    client --> capi[course-api]
    client --> aapi[analytics-api]
    client --> auapi[audit-api]
    idapi --> pg[(PostgreSQL<br/>schema and role per service)]
    capi --> pg
    capi --> redis[(Redis x3<br/>auth, queues, cache)]
    capi --> minio[(MinIO)]
    idapi -- starts workflows --> temporal[Temporal]
    capi -- starts workflows --> temporal
    cw[course-worker] -- starts workflows --> temporal
    idw[identity-worker] -- starts workflows --> temporal
    temporal -- workflows and activities --> ow[orchestrator-worker]
    ow -- internal API --> capi
    ow -- internal API --> idapi
    ow -- internal API --> aapi
    ow -- internal API --> nw
    idw --> pg
    cw --> pg
    ow -- publish step --> kafka{{Kafka<br/>Protobuf, Schema Registry}}
    kafka --> aw[analytics-worker]
    kafka --> nw[notification-worker<br/>Asynq to SMTP]
    kafka --> cw
    kafka --> auw[audit-worker]
    aw --> pg
    auw --> mongo[(MongoDB<br/>archive, failed_events)]
    auapi --> mongo
    auapi -- replay: republish --> kafka
    aapi --> pg
```

The diagram shows the main paths only. Every binary also serves `/metrics` and `/health/*` on an internal port (Prometheus, Grafana, Jaeger, Kafka UI and the pgAdmin, Redis Commander and Mongo Express data browsers run in the `observability` profile). The authoritative description is the ADRs ([ADR-0033](docs/adr/smartcourse-adr.md#adr-0033--independent-services-per-service-outbox-and-idempotency-tables-kafka-only-integration-per-service-roles) to ADR-0047; ADR-0037 removed the outbox, ADR-0039 added the orchestrator, ADR-0040 to ADR-0047 are the schema redesign).

## Repository layout

```
core/                  One Go module per service, each with its own go.mod; no service imports another (ADR-0033, scripts/check-module-graph.sh)
  identity/            identity-api (public API + internal listener `handlers/internalapi/`), identity-worker (jobs), identity-admin (CLI: first admin)
  course/              course-api, course-worker — course, enrollment, progress and certificate in one module, because the seat limit needs one transaction (ADR-0012); the steps the orchestrator calls are in `handlers/internalapi/` (ADR-0039)
  analytics/           analytics-api (with the stats check's internal listener), analytics-worker
  notification/        notification-worker (with the stats check's internal listener)
  audit/               audit-api, audit-worker (MongoDB archive, failed-event replay)
  orchestrator/        orchestrator-worker: every Temporal workflow (`workflows/`) and activity (`activities/`, HTTP calls to the internal APIs), the only Kafka publisher; names and inputs are in `libs/contracts` (ADR-0039)
libs/                  Shared kernel and contracts, one Go module per package (26): asynqx auth cache config contracts db errors eventbus eventflow eventing events httpx idempotency infra internalapi jobs kafka logging mongostore ratelimit router runtime smtp telemetry temporal testenv (see libs/README.md)
tools/seed/            `make seed` — populates a running stack by calling the HTTP APIs (after identity-admin creates the first admin); tools/guardcheck is the compose/source policy checker used by the guard scripts
migrations/          Versioned SQL schema (golang-migrate) — see migrations/README.md
docs/
  for-the-devs/      Start here — onboarding, setup, architecture in brief
  baseline/          The frozen commissioning brief — never edited
  prd/ rfc/ adr/     Living design documents
  plans/             Working plans for multi-step changes, with progress logs
  guides/            How-to docs, including testing.md
api/                 openapi.yaml — the public HTTP API contract of the four API services (one spec, per-path servers)
observability/       Prometheus config and rules, Grafana provisioning and dashboard (`make dev-observability`; placeholder alert thresholds; scrapes all ten long-running binaries)
scripts/             Guards and helpers: check-link-graph.sh, check-module-graph.sh, check-module-hygiene.sh, check-dockerfile-modules.sh, check-dev-defaults.sh, check-http-hardening.sh, check-required-env.sh, test-guards.sh, verify-deliverables.sh, for-each-module.sh
test/e2e/            Container-tier end-to-end scenarios: builds the binaries and runs them against testcontainers (its own Go module, requires no service module; `make test-e2e`; see test/README.md)
go.work              Lists every Go module for local development; CI and Docker build with GOWORK=off
```

Every top-level directory has its own `README.md` explaining what it's for — this map is the summary, not the whole story.

Every service under `core/` is laid out by role, then by subject (`controllers/v1/<subject>`, `handlers/v1/<subject>`, `services/<subject>`, `repository/<subject>`, `domain`, `api/v1`; `core/course/README.md` shows it), and dependencies point one way (controllers → handlers → services → repository → domain). Between services that is enforced by Go modules (`scripts/check-module-graph.sh`); inside `core/course` by `.golangci.yml`'s `depguard` rules, not just code review.

## API overview

REST over JSON, versioned under `/api/v1`, on four ports (8090 identity, 8091 course, 8092 analytics, 8093 audit). Full contract of the public API: `api/openapi.yaml` (one spec, each path tagged with its service). Summary by module:

| Module | Surface |
|---|---|
| `identity` | register, login, refresh, logout, profile, password reset, email verification |
| `course` | course/module/lesson CRUD, catalogue (keyset-paginated), publish, asset upload URLs (`POST /assets/upload-url`) |
| `enrollment` | enroll, withdraw, my-courses (`POST /enrollments` requires an `Idempotency-Key`, which names the enrollment; enroll and withdraw answer 202 with a `Location`, `GET /enrollments/{id}`, ADR-0048) |
| `progress` | mark lesson complete (202; the last lesson answers `completing` and progress shows `course_completed`), progress, certificates (`GET /certificates`, `GET /certificates/{id}`, public `GET /certificates/verify/{code}`); issued in the same step that completes the enrollment (`CompleteCourseWorkflow`, run by `orchestrator-worker` through `course-api`'s internal API) |
| `analytics` | platform metrics and per-course stats (`/analytics/*`) — populated asynchronously from Kafka events by `analytics-worker`, not written directly by any handler above |
| `audit` | admin failed-event list, inspect and replay (`/admin/failed-events`), served by `audit-api` |

Errors are always `{ "code", "message", "details" }` with a stable, documented `code` — never a raw stack trace or database error (see `libs/errors`).

## Tech stack

Go 1.26+ (toolchain 1.26.12 in CI and the images), Gin, GORM (bounded to simple CRUD — see [DR-004](docs/rfc/differences-from-requirements.md#dr-004--gorm-is-bounded-to-simple-crud-raw-sql-elsewhere)) + raw SQL for complex queries, PostgreSQL, Redis, MongoDB, Apache Kafka + Confluent Schema Registry, Temporal, Asynq, MinIO (S3-compatible — [ADR-0019](docs/adr/smartcourse-adr.md#adr-0019--minio-for-learning-asset-object-storage)), OpenTelemetry + Prometheus + Grafana + Jaeger, Kafka UI (kafbat, read-only, local only; [ADR-0032](docs/adr/smartcourse-adr.md#adr-0032--observability-in-week-3-trace-context-through-the-event-envelope) amendment 2026-12-07), Docker Compose.

**Running in the compose stack** (checked end to end on 2026-12-18, see `docs/guides/local-stack.md`): Go, Gin, GORM, PostgreSQL behind PgBouncer (one database, a schema and a role per service), three Redis roles (the auth Redis with the authorization entries and a standby replica, the cache Redis for outlines and stats, and the queues Redis for Asynq and rate limits, ADR-0045), Kafka with Schema Registry and Protobuf events, MongoDB (audit archive and failed events), Temporal (the workflows that publish events: course and identity), Mailpit (a local SMTP sink, not a mail provider) and, under the `observability` profile, Prometheus, Grafana, Jaeger, Kafka UI, pgAdmin, Redis Commander and Mongo Express (browsers, read-only where the tool allows it, local). What is built versus designed is tracked in `docs/plans/week-3.md` (§10 progress log) and `docs/rfc/smartcourse-rfc.md` §21.0, which are not all revised for the split yet.

## Testing

Unit, integration (real Postgres via testcontainers), and concurrency tests, each documented — what they check and how to run them — in [`docs/guides/testing.md`](docs/guides/testing.md).

```bash
make test            # unit tests
make test-race       # everything, with the race detector (always on in CI)
make test-integration # integration + concurrency suite against real Postgres
make test-e2e        # container-tier end-to-end scenarios (Docker, several minutes; E2E_RUN=TestE2E_E01 for one)
```

## Where to start reading

**New to this codebase?** Start at [`docs/for-the-devs/GETTING_STARTED.md`](docs/for-the-devs/GETTING_STARTED.md) — laptop setup, how to run tests, the architecture in brief, and what to know before your first change. It's a better starting point than this README, which is a reference, not a walkthrough.

## Document map

| Document | What it's for |
|---|---|
| [`docs/for-the-devs/GETTING_STARTED.md`](docs/for-the-devs/GETTING_STARTED.md) | Onboarding: setup, tests, how the system is laid out, the ideas behind the code. Start here. |
| [`docs/baseline/SmartCourse.md`](docs/baseline/SmartCourse.md) | The original commissioning brief. Frozen; never edited. |
| [`docs/baseline/Execution Guidelines.md`](docs/baseline/Execution%20Guidelines.md) | The original execution/assignment guidelines. Frozen; never edited. |
| [`docs/prd/smartcourse-prd.md`](docs/prd/smartcourse-prd.md) | Product requirements: use cases, FR/NFR, traceability. |
| [`docs/rfc/smartcourse-rfc.md`](docs/rfc/smartcourse-rfc.md) | The architecture, in full, and why. |
| [`docs/rfc/differences-from-requirements.md`](docs/rfc/differences-from-requirements.md) | Every place the design adds to or reinterprets the frozen brief, and why. |
| [`docs/adr/smartcourse-adr.md`](docs/adr/smartcourse-adr.md) | Every individual architecture decision as a point-in-time record. |
| [`docs/guides/testing.md`](docs/guides/testing.md) | Test categories: what each checks, how to run it. |
| [`docs/plans/week-3.md`](docs/plans/week-3.md) | The Week 3 plan, decisions, and a dated progress log of what is done and what is not. |
| [`docs/plans/week-3-acceptance-matrix.md`](docs/plans/week-3-acceptance-matrix.md) | Every deliverable and how it will be proven; `make verify-deliverables` runs the live checks. |
| [`docs/plans/module-split-findings.md`](docs/plans/module-split-findings.md) | The 38 defects found by adversarial testing and how each was fixed. |
