# core/

One Go module per service. Each service has its own `go.mod`, its own domain packages, and one to three `cmd/<binary>/` entry points (ADR-0022, ADR-0023; the module split is in `docs/plans/module-split.md`, the independence split in `docs/plans/microservices-split.md` and ADR-0033 to ADR-0036). Shared code lives in [`libs/`](../libs/README.md), also one module per package. **A service imports only `libs/*`, never another service.**

There are five services, the orchestrator and eleven binaries (ten long-running processes and one CLI):

| Module | Binaries (`cmd/`) | Owns | What it runs |
|---|---|---|---|
| [`core/identity`](identity/README.md) | `identity-api`, `identity-worker`, `identity-admin` (CLI) | Postgres schema `identity` (incl. `identity.flow_results`, `identity.event_seq`); writes the authorization entries in the auth Redis | Signup by email, the verification link, login, refresh, logout, reset, `/me`, `/admin/users`; the only signer of access tokens. The internal listener serves the steps of the identity workflows (activate user, change role). `identity-worker` sends the link mails and prunes. Produces `identity.user_activated`, `identity.user_role_changed`. |
| [`core/course`](course/README.md) | `course-api`, `course-worker` | schema `course` (incl. `course.flow_results`, `course.event_seq`, `course.processed_events`, `course.idempotency_keys`) | HTTP for courses, enrollment, progress and certificates, kept in **one** module and process because enrollment locks the `courses` row in the same transaction it writes an enrollment row in (ADR-0012). The worker runs the Temporal worker for every course workflow (publish, enroll, withdraw, progress, archive, certificates) and their activities (ADR-0036, ADR-0037), the Kafka consumers (instructor mirror, enrollment archival, certificate issuer) and the scheduled jobs. |
| [`core/orchestrator`](orchestrator/README.md) | `orchestrator-worker` | no data: no Postgres, no Redis (ADR-0039) | Hosts the publish flow: its workflows and steps (HTTP calls to `course-api`'s internal API) and the Kafka publish activity on a queue and worker pool of its own. |
| [`core/analytics`](analytics/README.md) | `analytics-api`, `analytics-worker` | schema `analytics` (incl. `analytics.processed_events`) | Read-only HTTP; the worker consumes events into mirrors and aggregates and runs the reconciler. Emits no events. |
| [`core/notification`](notification/README.md) | `notification-worker` | schema `notification` (incl. `notification.processed_events`) | No HTTP API. Consumes events, writes delivery rows, sweeps and sends mail through Asynq and SMTP (Mailpit locally). Emits no events. |
| [`core/audit`](audit/README.md) | `audit-api`, `audit-worker` | MongoDB (`events`, `audit_log`, `failed_events`); no Postgres | The archiver consumes every topic; the API lists failed events and replays them by republishing to `retry.<consumer>` (ADR-0034). |

Counting convention used across the docs: "eleven binaries" is the `core/*/cmd/<binary>` directories. "Ten long-running binaries", "ten processes" and the "ten-process" harness or topology (compose, Prometheus targets, `test/e2e`) mean the same set without `identity-admin`, the run-once CLI that creates the first admin (`make seed`, the E2E harness) and has no listener or metrics endpoint. The `schema-init` compose helper (`libs/events/cmd/register-schemas/Dockerfile`, which runs `libs/events/cmd/register-schemas`) and `tools/seed` are not counted.

[`tools/seed`](../tools/seed/README.md) is a separate module and a plain HTTP client of the public APIs (`make seed`). [`test/e2e`](../test/README.md) is a separate module that builds and runs the binaries as processes and talks to them over HTTP, Kafka, Postgres, MongoDB and Redis; it requires no service module either.

Every long-running binary is `libs/runtime.Main`: configuration (`config.LoadWith`, only the variable groups that binary needs), telemetry, signals and graceful shutdown, and an **internal** listener (`METRICS_HTTP_ADDR`, default `:9100`) with `/metrics`, `/health/live` and `/health/ready`. `/metrics` is never on a public API port. Each binary's README lists the variables it requires and the ones it does not read.

Kafka is the only integration transport. Each service that writes events does it in Temporal workflows (a database step in one transaction, then a detached publish to Kafka, `libs/eventflow`; ADR-0037), with its own `flow_results` table and `event_seq` sequence; each service that consumes events runs its own consumers (one Kafka consumer group per consumer name, plus `retry.<consumer>`) with the handler and a `processed_events` marker in one transaction. Each service connects to Postgres as its own role (`svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`) with `POSTGRES_SEARCH_PATH=<schema>,public`; the shared `platform` schema no longer exists (`migrations/README.md`). Each worker that uses Asynq prefixes its queues with the service name (`identity:low`, `notification:critical`, ...) so workers sharing one Redis database never take each other's tasks.

## Domain packages

Each domain package follows the same internal shape: `handler.go` (HTTP), `service.go` (domain logic, transactions, authorisation), `repository.go` (the only file importing GORM/raw SQL for that package), `dto.go` (request/response types, never the domain types), `domain.go` (entities). Read [`libs/README.md`](../libs/README.md) first; it explains the conventions every module below builds on.

| Package | Owns | Notes |
|---|---|---|
| [`identity/identity`](identity/identity/README.md) | Users, credentials, roles, refresh/reset/verification tokens | Produces `identity.*` events. |
| [`course/course`](course/course/README.md) | Courses, versions, modules, lessons, publish lifecycle, catalogue and search | Consumes identity events into `instructor_mirror`. `course.Service.Publish` starts the workflow by name. |
| [`course/enrollment`](course/enrollment/README.md) | Enrollments, seat limits, prerequisites | Consumes `course.course_archived` (withdraws active enrollments). |
| [`course/progress`](course/progress/README.md) | Lesson progress, course completion | Produces `progress.*` events. |
| [`course/certificate`](course/certificate/README.md) | Certificates issued once per completed enrollment; owner-only list and get; public verification by code | Consumes `progress.course_completed` (DR-025). |
| [`course/internalapi`](course/internalapi/internal_api.go) | The course service's internal API | The steps the orchestrator calls (publish steps, enroll, withdraw, complete lesson, archive, issue certificate), one file, on an internal listener of `course-api`; each runs an existing service method in one transaction. |
| [`analytics/analytics`](analytics/analytics/README.md) | Mirrors, aggregates and the nine FR-5 metrics | The Failed Events metric reads the audit store's MongoDB collection read-only through `libs/mongostore` (ADR-0034's documented exception). |
| [`notification/notification`](notification/notification/README.md) | Recipient mirror, delivery records, mail provider | No real mail provider, by decision. |
| [`libs/contracts/publishflow`](../libs/contracts/publishflow/README.md) | `PublishCourseWorkflow`, `ReleaseStalePublishWorkflow`, their registration, and the contract (names, queue, DTOs) shared by `course-api` and `course-worker` | Orchestration only: no database, no service imports (ADR-0036; `imports_test.go`). |
| [`libs/contracts/courseflow`](../libs/contracts/courseflow/README.md) | The request-driven workflows: enroll, withdraw, complete lesson, archive, issue certificate | Orchestration only, like `publishflow` (ADR-0037). |
| [`libs/contracts/identityflow`](../libs/contracts/identityflow/README.md) | The identity workflows: register, change role, update profile, bootstrap admin | Orchestration only; its README lists what enters workflow history (ADR-0037). |
| `audit/{archive,deadletter,replay,admin,store}` | Archiver, park sink, replay, admin HTTP, lazy MongoDB | See the audit service README. |

`search` is not a standalone service: `course_search_index`'s write (`course.Service.IndexSearch`, a publish activity) and read (`GET /courses/search`) live inside `core/course/services/course` (ADR-0025; `docs/rfc/smartcourse-rfc.md` section 21.0 lists what is deferred). A standalone search service would consume `course.*` events with its own schema and replace `IndexSearch`, not duplicate it (ADR-0025's reversal trigger).

## Boundaries: what keeps services apart

Four layers, strongest first:

1. **Between services: Go modules.** A service's `go.mod` may list only `libs/*`. `scripts/check-module-graph.sh` (`make check-module-graph`, run in CI) fails if any service, `tools/seed` or `test/e2e` requires a service module, or a library requires a service or tool.
2. **What each binary links: `scripts/check-link-graph.sh`** (`make check-link-graph`). One rule per binary: forbidden package prefixes (for example `course-api` must not link Kafka, Asynq, MongoDB or `libs/jobs`) and a package budget.
3. **The database: per-service Postgres roles.** A role has rights on its own schema only, so a query that crosses a schema fails with `permission denied`. `libs/testenv` proves it for every role pair (`TestRolesCannotTouchOtherServiceSchemas`).
4. **Inside `core/course`: `.golangci.yml` `depguard`.** `course`, `enrollment`, `progress`, `certificate` and `activities` share one module because ADR-0012 needs them in one process, so Go cannot separate them. No package there imports another's repository, domain, or GORM models (RFC §4.4).

Where one package needs data another owns *within the same transaction and the same schema* (enrollment locking the `courses` row, both in the `course` schema, ADR-0024), it issues that SQL directly rather than calling the other package's Go API; see `course/enrollment/README.md`. Where a service needs another service's data, it keeps a small event-fed mirror table (`instructor_mirror`, analytics' `*_mirror`, notification's `recipients`), never a cross-schema query and never a call into the other service's code.

## Workflows run in the service's worker

The course flows run in the orchestrator (`orchestrator-worker`, queues `TEMPORAL_COURSE_TASK_QUEUE`, default `course-flows`, and `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, default `publish-flows`; the Kafka publish activity on `TEMPORAL_PUBLISH_TASK_QUEUE`, default `publish-events`); the identity flows run there too (`TEMPORAL_IDENTITY_TASK_QUEUE`, default `identity-flows`); no service hosts a Temporal worker (`scripts/check-orchestrator-only.sh`). The workflows live in `libs/contracts/publishflow`, `libs/contracts/courseflow` and `libs/contracts/identityflow` (orchestration only, no database or service imports); the orchestrator's activities are HTTP calls to the steps in `core/course/handlers/internalapi`, and the identity activities are HTTP calls to the steps in `core/identity/internalapi`. The API binaries start a flow by deterministic id through `eventflow.TemporalRunner` and wait only for its database step; the event is published by a detached `PublishEventWorkflow` that retries without limit. The orchestrator took the publish and course flows over from `course-worker` in ADR-0039 (which had taken the publish workflow from the separate `publishing-worker` in ADR-0036). Temporal is therefore in the write path of every flow that publishes an event; costs are in ADR-0037 and `libs/eventflow/README.md`.

## Adding a new service or binary

1. Create `core/<name>/` with a `go.mod` (module path `github.com/AmeerHussainEmumba/SmartCourse/core/<name>`), `cmd/<binary>/main.go` and `wire.go` (build on `libs/runtime`), and the domain package(s).
2. For every library you import, add a `require` **and a `replace`**, including the libraries *those* depend on (Go does not inherit `replace` directives). Run `go mod tidy` with `GOWORK=off`.
3. Add the module to `go.work`.
4. Add a rule per binary to `scripts/check-link-graph.sh`. `scripts/check-module-graph.sh` needs no change unless you break the rule that a service requires only libs.
5. Add `cmd/<binary>/Dockerfile` (build context: the repo root) that copies only the modules it needs (`scripts/check-dockerfile-modules.sh`), a compose service, a scrape job in `observability/prometheus/prometheus.yml`, and the binary to the E2E harness (`test/e2e/harness/topology.go`).
6. If it writes events it needs a Temporal worker, its own workflows package and `flow_results` table and `event_seq` sequence (`libs/eventflow`), if it consumes events its own `processed_events` (a migration set under `migrations/<name>/`), a `svc_<name>` role in `scripts/db-roles.sh`, and a consumer name in `libs/kafka/topics` (which also creates its retry topic).
7. Add it to CODEOWNERS, and give the module a README and a CHANGELOG.
