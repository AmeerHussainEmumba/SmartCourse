# RFC-001 — SmartCourse Backend Architecture

| Field | Value                       |
|---|-----------------------------|
| Status | Final: delivered with Week 3 (2026-11-29), accepted at the final code review (2026-12-01) |
| Version | 1.0                         |
| Author | Ameer Hussain               |
| Reviewers | Vajiha                      |
| Last updated | 2026-12-12                  |
| Supersedes | —                           |
| Related | `smartcourse-adr.md`, `differences-from-requirements.md`, `docs/plans/microservices-split.md`, `/docs` |
| Audience | Engineers who build or review the backend, and the supervisor reviewing the design. It assumes you know Go, REST and SQL. Product background is in the PRD; read §4 first for the overall picture, then the section for the area you work on |

> This document describes the system as currently designed. It is expected to change. When a decision is reversed during implementation, this document is edited **and** a superseding ADR is added to `docs/adr/`, so the reasoning history survives the edit. A decision changed with a recorded rationale is a healthy outcome; a decision changed silently is not.

> **Revision note (2026-12-10).** This revision brings the document in line with the five-service topology (ADR-0033, ADR-0034, ADR-0036, `docs/plans/microservices-split.md`) and with ADR-0037 (Accepted, implemented 2026-12-10): every state change that produces an event is a Temporal workflow whose last step publishes the event to Kafka, and the text below describes that state. Designs that were rejected, superseded or removed are kept only in the rejected-alternatives section (§19), where the entries that no longer apply are marked LEGACY, and in the ADRs (`docs/adr/`, section LEGACY OR NOT ACCEPTED). Statements about what is built were checked against the code at the time of the revision; statements about test results are cited from `docs/plans/week-3-acceptance-matrix.md` and the ADRs and were not re-run here. Where an ADR and the code disagree, the code was followed and the disagreement reported to the owner.

> **Revision note (2026-12-12).** This pass reconciles the text with the code at the tip of the open pull-request stack (the payload codec, the 202 flows, pending-user signup and the orchestrator, ADR-0038 and ADR-0039). Those ADRs are Accepted (2026-12-11) and the ADR index (§24) still says *not yet implemented*, because the stack is not merged and its end-to-end run has not happened; read §4 to §8 as the design the stack builds, and the earlier end-to-end results cited in this document as results of the design before it. Statements about what the code does were checked against the code at the time of this revision; a statement that could not be checked is flagged in the pull request, not written here.

---

## Table of contents

1. [Context and problem statement](#1-context-and-problem-statement)
2. [Goals, non-goals, and assumptions](#2-goals-non-goals-and-assumptions)
3. [Consistency model](#3-consistency-model)
4. [Architecture overview](#4-architecture-overview)
5. [Data architecture](#5-data-architecture)
6. [Event architecture](#6-event-architecture)
7. [Course lifecycle and the publishing workflow](#7-course-lifecycle-and-the-publishing-workflow)
8. [Enrollment, progress, and certificates](#8-enrollment-progress-and-certificates)
9. [Analytics](#9-analytics)
10. [Concurrency model](#10-concurrency-model)
11. [Security](#11-security)
12. [Observability](#12-observability)
13. [Non-functional requirements](#13-non-functional-requirements)
14. [Failure analysis](#14-failure-analysis)
15. [API surface](#15-api-surface)
16. [Data lifecycle](#16-data-lifecycle)
17. [Local development and operations](#17-local-development-and-operations)
18. [Testing strategy](#18-testing-strategy)
19. [Rejected alternatives](#19-rejected-alternatives)
20. [Deferred decisions](#20-deferred-decisions)
21. [Delivery plan](#21-delivery-plan)
22. [Onboarding path](#22-onboarding-path)
23. [Glossary](#23-glossary)
24. [ADR index](#24-adr-index)

---

## 1. Context and problem statement

EduCorp operates a learning platform whose growth has outpaced its original design. Five problems were identified in the commissioning brief, and each maps to a specific architectural cause rather than a missing feature:

| Stated problem | Architectural cause | Where this RFC addresses it |
|---|---|---|
| Content publishing is slow and manual | Publishing side effects run inline and serially, with no orchestration or recovery | §7 — durable workflow, concurrent activities |
| Students cannot discover courses effectively | No dedicated read model for search; queries run against normalised OLTP tables | §5.3.6 — denormalised search index |
| Course, progress, and analytics data disagree | Dual writes — state is committed in one place and published to another non-atomically, so any crash between them permanently desynchronises the two | §6.2 — workflow-first publication (ADR-0037) |
| Latency under heavy traffic | Synchronous request paths perform work that does not need to block the caller | §3.4 — sync/async boundary |
| Operational data not processed for reporting or audit | No event log; operational history is discarded | §6, §5.4 — Kafka plus a durable archive |

The unifying cause is that **state changes and their consequences are not separated**. The design below separates them: a request commits state and records an intent; everything downstream is derived, asynchronous, and rebuildable.

### 1.1 Why this is a backend-only design

No user interface is in scope. The API is the product surface, and the OpenAPI specification is the contract. Where a design decision depends on how a frontend would consume the system, that reasoning is stated explicitly (see §5.5, which is decided on frontend access patterns).

---

## 2. Goals, non-goals, and assumptions

### 2.1 Goals

**G1 — Correctness under concurrency.** Enrollment limits, duplicate prevention, and progress tracking remain correct when many users act simultaneously. Correctness is enforced by the database where possible, not by application-level checks that race.

**G2 — No lost work.** A committed state change always produces its downstream effects, eventually. Crashes delay effects; they do not discard them.

**G3 — Low latency on user-facing paths.** A user waits for durability, never for a side effect.

**G4 — Diagnosability.** Any request or background task can be traced end to end, and any failure can be attributed to a component and a cause without reading application logs line by line.

**G5 — Contributor accessibility.** A competent engineer unfamiliar with Go or this domain can understand the structure, run the system, and make a safe change. Uniformity of structure is preferred over local cleverness. This is not a hypothetical courtesy: delivery is solo today but is confirmed to grow to a team (RFC assumption A9), which makes G5 a load-bearing requirement rather than aspirational polish. Documentation and test coverage are scoped accordingly — see §18 and the PRD's §9 — specifically so the original author never becomes a single point of failure for understanding the system.

**G6 — Scale headroom.** The design must not contain decisions known to fail at tens of thousands of concurrent learners, even though that load will not be generated or measured in this phase.

### 2.2 Non-goals

Stated explicitly to bound scope and to preempt "why was X not considered":

- **Payments, billing, subscriptions.** Courses have no price.
- **Video hosting, transcoding, streaming.** Assets are referenced, not processed.
- **Quizzes, assessments, grading.** Completion is self-reported per lesson.
- **Live sessions, chat, forums, social features.**
- **Multi-tenancy.** One logical institution. Tenant isolation is not modelled.
- **Internationalisation and localisation.**
- **Recommendation engine.** "Most popular courses" is a ranked count, not personalisation.
- **Mobile or offline sync.**
- **Production deployment, Kubernetes, IaC, autoscaling.** Docker Compose is the deployment target.
- **Measured load testing.** Scale is a design constraint (G6), not a verified property.

### 2.3 Assumptions

Recorded so a reader can distinguish what was decided from what was assumed. Each is falsifiable; if one proves wrong, the linked section is the one to revisit.

| # | Assumption | Affects | If wrong |
|---|---|---|---|
| A1 | ~~Assumption~~ **Decision (ADR-0019):** learning assets are stored in MinIO, run locally as S3-compatible object storage — a component not present in the SmartCourse.md tech stack, added because "upload learning materials" has no answer without one, and logged in `docs/rfc/differences-from-requirements.md`. The backend issues pre-signed upload URLs; asset bytes never transit the API. | §7.4, §11.7, ADR-0019 | N/A — settled, not assumed |
| A2 | Asset verification means confirming existence, content type, and size — not inspecting or transcoding content | §7.4 | The verification activity becomes long-running and needs its own timeout and retry profile |
| A3 | Certificates are records with a verification code, not rendered PDF documents | §8.4 | A rendering step and a storage location are added |
| A4 | A course is authored by a single instructor | §5.2, §11.4 | Ownership becomes a join table; authorisation checks change shape |
| A5 | Students always see the latest published version of a course | §7.2, §8.3 | Enrollments pin a version; progress and content resolution change materially |
| A6 | Roles are fixed: `student`, `instructor`, `admin`. A user holds exactly one | §11.4 | A role or permission table replaces the enum |
| A7 | Email and push delivery are external providers, treated as unreliable and rate-limited | §6.7 | Delivery may collapse into a Kafka consumer if it becomes a local, reliable operation |
| A8 | Single region, single Postgres primary, no read replicas | §13 | Read/write splitting introduces replica lag as a consistency concern |
| A9 | Solo implementation, with documentation sufficient for later contributors | §17, §22 | Module ownership and parallel work streams would need defining |
| A10 | Audit and event history are a genuine product requirement, queried by administrators | §5.4, §16 | MongoDB is removed; see §19.9 |

---

## 3. Consistency model

This is the root section. The schema, the event design, the sync/async split, and the analytics approach are all derived from it. If a decision here is wrong, most of what follows inherits the error.

The commissioning brief asks for both **"high consistency and accuracy across all data models"** and **an event-driven asynchronous architecture**. These pull against each other. Rather than paper over the tension, this design resolves it by classifying every piece of state and stating what guarantee it carries.

### 3.1 Strongly consistent state

Read-your-writes, transactionally enforced, in a single PostgreSQL transaction boundary:

- User identities, credentials, roles
- Course identity, lifecycle state, and version pointers
- Course content (modules, lessons) as versioned snapshots
- Enrollments and their status
- Lesson-level progress and course completion
- Certificates
- `flow_results` (one per producing service, in that service's own schema, §5.3.5): the committed result of each workflow database step, so a retried step changes nothing twice

**Invariant:** anything a user can assert as fact about their own account — "I am enrolled", "I completed that lesson", "I hold this certificate" — is strongly consistent. Being told you enrolled and then not seeing the enrollment is unacceptable; that class of bug is designed out rather than monitored for.

### 3.2 Eventually consistent read models

Derived state. Never a source of truth. Each is fully rebuildable.

| Read model | Store | Staleness target (p95) | Rebuilt from |
|---|---|---|---|
| Search index | Postgres (`course_search_index`, `course` schema) | Written by the publish workflow before the version is promoted | Postgres (`course_versions`, modules, lessons). Repaired by the scheduled `maintenance:repair-derived-data` job in `course-worker` (2026-11-29; §5.6, ADR-0025 amendment) |
| Course detail cache | Redis | Written by the publish workflow before promotion; 24 h TTL | Postgres, by read-through on a miss (§5.6) |
| Analytics aggregates | Postgres (`analytics` schema) | Updated per event; the reconciler repairs drift about every 60 s (§9.2) | The analytics mirror tables, which are fed by Kafka (retention 7 days by broker default) |
| Popularity ranking | Redis sorted set `analytics:popular_courses` | ≤ 60 s (rebuilt by the reconciler; 5 min TTL) | Postgres (`course_stats` and `course_mirror`); the read falls back to Postgres |
| Event archive and audit log | MongoDB | Seconds when healthy; stalls while MongoDB is down (§13.4) | The archive is the long-term record; Kafka replay is possible only within broker retention |
| Notifications | External providers | Best effort, at-least-once | Not rebuildable — see §6.7 |

**Rebuildability is the design rule that makes eventual consistency safe.** If a read model can be reconstructed, a bug in it is an operational inconvenience rather than data loss. This is the primary justification for Kafka over a plain task queue (§19.3), and it is the direct answer to the brief's complaint that dashboards disagree with platform state: when they disagree, the dashboard is rebuilt from the log.

The 60 s figures are goals for this phase, not measured SLOs. They exist so that "eventually" has a number attached and so a reviewer can tell whether an observed delay is acceptable or a fault.

### 3.3 What a user observes

Stated plainly, because these are the behaviours a reviewer will probe:

- Enroll returns `202` with an enrollment id; the enrollment shows as `pending` at `GET /enrollments/{id}` and, within a moment, as `active` (or `rejected`, for example `course_full`), and then in "my courses" (ADR-0038)
- The enrollment count shown on a course card may lag by seconds
- Publishing returns `202`; the course becomes searchable within seconds of reaching `Ready`
- Completing a lesson updates progress immediately; the completion-rate dashboard lags
- A failed publish never changes what students currently see

### 3.4 The synchronous/asynchronous boundary

**Synchronous** — the user waits:

Authentication · all reads · course and content CRUD · role and profile changes and course archiving (the call waits for its workflow's database step, at most 20 s) · certificate retrieval · search queries · analytics dashboard reads

**Accepted (202), then asynchronous** — the API answers when its cheap checks pass and the workflow has started; the client reads the outcome (ADR-0038):

Signup · enrollment · withdrawal · lesson completion

**Asynchronous** — the user does not wait:

The publishing pipeline · search index updates · analytics aggregation · notification delivery · cache warming · certificate issuance · event archival · audit writes

**The rule:** a learner-facing synchronous request (student or instructor) may write to PostgreSQL and read from PostgreSQL or Redis. It may not call Kafka, Temporal (beyond starting a workflow), an external provider, or MongoDB. Any work that does not affect what the caller is told becomes a later step of the workflow the request started (publishing an event is the usual one). The request starts the workflow. The 202 flows do not wait for it; the flows that wait (role and profile changes, archive) wait for the workflow's result, bounded at 20 s (then 503, and the workflow keeps running); no request waits for Kafka. With Temporal unreachable, starting the workflow fails within 5 s and the request answers 503 and commits nothing (signup is the one exception: its pending user is already saved and the sweeper activates it later, §6.2).

Two admin or metrics paths are deliberate exceptions, and no learner-facing request depends on them (ADR-0004 amendment 2026-11-27, ADR-0034): `audit-api` reads MongoDB and replays a parked event by producing it to Kafka, and `analytics-api` reads the failed-event counts from MongoDB for `GET /analytics/issues`. With MongoDB or Kafka down those routes answer 503 and leave the record parked; enrollment, progress, catalogue and publish-accept are unaffected.

This rule is what keeps the p95 targets in §13 achievable, and it is checkable in code review without measurement.

---

## 4. Architecture overview

### 4.1 Deployment shape — five services, each a modular monolith

| Criterion | Single deployable modular monolith (the original decision) | Five services, one database (built) | Microservices with a database per service (not built) |
|---|---|---|---|
| Transactional integrity | Everything commits atomically | Enrollment, progress init and the counter commit atomically (one workflow step), because `course`, `enrollment`, `progress` and `certificate` share one service and one schema | Distributed saga for a small, naturally atomic write |
| Operational surface | One codebase, one or a few binaries | Eleven binaries (ten long-running plus the `identity-admin` CLI) on top of the infrastructure containers | As built, plus a database per service |
| Delivery feasibility (solo, weeks) | Achievable | Achieved, after the Week 2 review asked for it (ADR-0033) | Not attempted |
| Horizontal scaling | Stateless replicas behind a load balancer | Per-service API and worker replicas | Per-service, including data |
| Failure isolation | Shared process: one module can exhaust shared resources | Per process; a shared Postgres primary remains the common failure point | Strong isolation |
| Later extraction | Low cost **if boundaries hold** | Per-service schema and role: ADR-0033 argues a later database split is possible because every guarantee is per schema (not exercised) | N/A |

**Decision: independent services, each internally a modular monolith, on one PostgreSQL database with a schema and a role per service.** *Superseded by ADR-0033 (with ADR-0022, ADR-0023, ADR-0026), which was decided and accepted on 2026-11-25 and applied to the code and this RFC on 2026-11-26: the original decision was a single deployable modular monolith (ADR-0001). The Week 2 review asked for independently deployable services; the system is now five services (§4.2) that share no code except `libs/*` and integrate only through Kafka. The original reasoning still holds inside the course service: the enrollment path benefits from a local transaction, which is why `course`, `enrollment`, `progress` and `certificate` are one service.* There is still no independent-scaling requirement, so the split was made for service independence and reviewability rather than for load. The cost of the split is that every cross-service effect now needs Kafka and the Schema Registry, including in development, and that order across services is not guaranteed (§6.5).

Within one service the original cost remains: a runaway goroutine in one module degrades that process, which §10 addresses with bounded concurrency and does not eliminate. The honest cost of the shared database is the common failure point: Postgres down is a full outage (§13.4). Per-service roles make the boundary between schemas a database-enforced fact, not only a convention (§4.4).

**One repository, many Go modules (ADR-0026).** The code is a monorepo of 34 Go modules: six services (five that own data, and the orchestrator, which owns none), 25 library modules under `libs/` (including `libs/testenv`, `libs/contracts` and `libs/internalapi`), the E2E test module, the seed tool and the guard-check tool. Each service's binaries link only the code they run, and the boundaries between services are enforced by the module graph. This partly supersedes ADR-0001's single-`go.mod` aspect.

### 4.2 Run modes

Five data-owning services and the orchestrator, eleven binaries (ten long-running plus the `identity-admin` CLI), one repository, one database (ADR-0022, ADR-0023, ADR-0026; made fully independent by ADR-0033 and ADR-0034; the plan is `docs/plans/microservices-split.md`). Each service is its own Go module and imports only `libs/*`, never another service. Every service has a separate API and/or worker binary:

| Service (Go module) | Binaries | Runs |
|---|---|---|
| `core/identity` | `identity-api`, `identity-worker`, `identity-admin` (CLI: creates the first admin) | `identity-api`: HTTP for `identity` only, plus an internal listener (`INTERNAL_API_ADDR`, default `:8190`, never published) for the steps the orchestrator calls (`core/identity/internalapi`). `identity-worker`: the token-version re-seeder, `flow_results` pruning and the pending-user sweeper (no Temporal worker and no Kafka producer, ADR-0039) |
| `core/course` | `course-api`, `course-worker` | `course-api`: HTTP for `course`, `enrollment`, `progress` and `certificate`, in one process because enrollment locks the `courses` row in the same transaction it writes an enrollment row in (ADR-0012); it starts the course workflows (publish, enroll, withdraw, lesson completion, archive) by name. It also serves the course service's internal API (the steps the orchestrator calls, ADR-0039) on a separate listener that is never published to the host. `course-worker`: the consumers (instructor mirror, enrollment archival, certificate issuer, which starts the certificate workflow) and the Asynq jobs (stale-publish reconciliation, enrollment counters, pruning of `flow_results`, `processed_events` and idempotency keys) |
| `core/analytics` | `analytics-api`, `analytics-worker` | `analytics-api`: read-only HTTP. `analytics-worker`: the `analytics-aggregator` consumer and the reconciler job. No Temporal, no event production |
| `core/notification` | `notification-worker` | The `notification-dispatcher` consumer, the Asynq pools, the delivery sweeper and the SMTP provider. No HTTP API |
| `core/audit` | `audit-api`, `audit-worker` | `audit-worker`: the `audit-archiver` consumer over every topic (MongoDB archive, audit log). `audit-api`: failed-event list, inspect and replay by republish to `retry.<consumer>` (ADR-0034) |
| `core/orchestrator` | `orchestrator-worker` | Hosts every Temporal workflow and activity (ADR-0039) on four workers: the identity flows (`TEMPORAL_IDENTITY_TASK_QUEUE`), the course flows (`TEMPORAL_COURSE_TASK_QUEUE`), the publish flow (`TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`) and the Kafka publish activity (`TEMPORAL_PUBLISH_TASK_QUEUE`, its own pool). Its activities are HTTP calls to the internal steps of `course-api` and `identity-api`; it is the only producer of event topics and parks events it cannot publish in MongoDB `failed_events`. It has no database access and no HTTP API |

All API binaries are stateless and scale horizontally behind a load balancer. Workers scale independently, bounded by Kafka partition count for consumers. Every long-running binary also serves `/metrics`, `/health/live` and `/health/ready` on an internal listener (`METRICS_HTTP_ADDR`, default `:9100`), never on the public API port.

**Independence rules (ADR-0033).** No service imports another service's code; `scripts/check-module-graph.sh` fails CI if one service requires another (`tools/seed` and `test/e2e` require no service either). Kafka is the only integration transport: the orchestrator's publish step produces each event a service's step described (§6.2), and each service's worker runs its own consumers. Where a service needs another's data it keeps an event-fed mirror table (for example the instructor mirror in `course`, the user, course and enrollment mirrors in `analytics`). The earlier shared worker, which imported `course` and `analytics` to run their handlers and the publish workflow (ADR-0021, ADR-0026, ADR-0029, DR-009), no longer exists; `services/worker` was deleted.

Each service wires only the modules it runs, in its own `cmd/<binary>/wire.go` on top of `libs/runtime` (signal handling, config, telemetry, the internal listener, graceful shutdown); there is no shared composition root (ADR-0026). `scripts/check-link-graph.sh` keeps, per binary, a list of forbidden packages (other services, and libraries the binary has no use for) and a package budget, so that for example `analytics-api` does not link the Temporal SDK, Kafka or MongoDB code (since ADR-0037 `identity-api` and `course-api` do link the Temporal client; the orchestrator links no database library at all, ADR-0039). (The package counts measured for the pre-split binaries are not repeated here; the budgets were redone per binary by the split.)

Each service owns its own Postgres schema, its own `flow_results`/`processed_events`/idempotency tables where it needs them (§5.3.5) and a per-service Postgres role (`svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`) that can use only its own schema (ADR-0024, ADR-0033). The `audit` service has no Postgres tables and owns the MongoDB store.

### 4.3 Modules

Eight domain modules plus a shared kernel, in five services. Every module is a package inside its service's Go module (`services/<service>/<module>/`) and has the same internal shape:

```
services/<service>/<module>/
  handler.go       HTTP — DTO binding, validation, status codes
  service.go       Domain logic, transactions, authorisation
  repository.go    Data access — the only file importing GORM
  handlers.go      Kafka event handlers, run by the owning worker's consumers (where applicable)
  events.go        Event-type constants and payloads the module writes (where applicable)
  reconcile.go     Scheduled reconciliation run by the owning worker (where applicable)
  dto.go           Request and response types
  domain.go        Entities, value objects, errors
```

Not every module has every file: the layout is a convention, and a module has the files its responsibilities need. The services with no HTTP surface or a different shape (`notification`, `audit`) have their own layout, described in their READMEs.

| Module | Owns | Sync surface | Async surface |
|---|---|---|---|
| `identity` | Users, credentials, roles, refresh tokens | Register, login, refresh, logout, profile | — |
| `course` | Courses, versions, modules, lessons, lifecycle, search index, course detail cache | Catalogue, detail, search (`GET /courses/search`), CRUD, publish | Internal API of the flows' steps (`core/course/handlers/internalapi`), instructor-mirror consumer |
| `enrollment` | Enrollments, seat limits, prerequisites | Enroll, withdraw, my-courses | Enrollment archival consumer |
| `progress` | Lesson progress, completion | Mark complete, progress | — |
| `certificate` | Certificates | Own certificates, public verification | Certificate issuer consumer |
| `analytics` | Mirrors, aggregates, popularity ranking | Dashboard reads, failed-event report | Aggregation consumer, reconciler job |
| `notification` | Recipient mirror, delivery records | — (no HTTP API) | Dispatcher consumer, delivery jobs |
| `audit` | Event archive, audit log, failed events | Admin list, inspect, replay | Archive consumer |

There is no standalone `search` module: the index table and its query live inside `core/course/services/course` (the write is the `IndexSearch` publish activity, ADR-0025, DR-018).

**Shared kernel** (`libs/`, one Go module per package — ADR-0026): eventflow (workflow-first event publication; `eventflow/step` holds the transaction step the services run), eventing (the event, dead-letter and publisher types; `eventing/delivery` holds the handler types and `Deliver`), errors, config, logging, database and Redis clients (`db`, `cache`, `infra`), the Temporal client and payload codec (`temporal`), the shared flow contracts and workflows (`contracts`), the internal API token, client and server helpers (`internalapi`), HTTP helpers and router (`httpx`, `router`), auth middleware (`auth`), rate limiting (`ratelimit`), idempotency keys (`idempotency`), the Kafka client (`kafka`, with the topic list in `kafka/topics`), the Protobuf contracts and registry codec (`events`), the Kafka publisher and consumer runner shared by every service (`eventbus`), process bootstrap (`runtime`: signals, config, telemetry, the internal listener, graceful shutdown), the Asynq wrapper and the housekeeping jobs (`asynqx`, `jobs`), the MongoDB store (`mongostore`), telemetry (`telemetry`), and the integration-test environment (`testenv`). The `processed_events` idempotency marker is written by `libs/eventbus` in the consuming service's own schema (§6.6). See §21.0 for the status of what is built.

### 4.4 Boundary enforcement

Two rules, both mechanically checkable. Since ADR-0026 they are enforced at three levels, strongest first: **(a) between services** by the Go module graph — a service's `go.mod` must list another module before it can import it, and `scripts/check-module-graph.sh` fails CI if a service requires any other service (services require only `libs/*`; the seed tool and `test/e2e` require no service either, ADR-0033), and at runtime by the per-service Postgres roles, which a test proves are refused on every other service's schema; **(b) what each binary links** by `scripts/check-link-graph.sh` (the orchestrator may link no database library, and `scripts/check-orchestrator-only.sh` fails CI if any other service hosts a Temporal worker or builds an event producer); **(c) inside `core/course`**, where `course`, `enrollment`, `progress` and `certificate` share one module because ADR-0012 needs one process, by `depguard`.

**1. No module imports another module's `repository`, `domain`, or GORM models.** Cross-module reads go through an interface declared by the *consumer*:

```go
// core/course/services/enrollment/service.go — enrollment declares what it needs
type CourseReader interface {
    GetPublishedCourse(ctx context.Context, id uuid.UUID) (CourseSummary, error)
}
```

`course` supplies an implementation. `enrollment` depends on its own narrow contract, not on `course`'s internals. Extraction to a service later means swapping the implementation for an RPC client — one file, no call-site changes.

**2. Cross-module writes go through events, not direct calls.** `progress` does not write analytics rows; it emits `CourseCompleted` and the analytics consumer reacts.

Enforced in CI (module graph, link graph and `depguard` as above), so a violation fails the build rather than relying on review vigilance.

### 4.5 System diagram

Five services that own data, each with its own schema, and the orchestrator, which owns none. Kafka is the only path between services; the only other cross-service arrow is the read of MongoDB by `analytics-api` (ADR-0034). Temporal is used for every event-producing state change (ADR-0037, ADR-0039): the API starts a workflow by name, the orchestrator runs it, each of its steps is an HTTP call to the owning service's internal API (an unpublished listener of `course-api` or `identity-api`), the service commits the change and its flow result in one transaction, and the orchestrator publishes the event to Kafka (§6.2, §7.6).

```mermaid
flowchart TB
    Client[API clients]
    KF[["Kafka + Schema Registry<br/>identity.events, course.events,<br/>enrollment.events, progress.events,<br/>retry.consumer-name"]]
    TMP[[Temporal]]
    MG[("MongoDB<br/>events, audit_log, failed_events")]
    RD[("Redis<br/>cache, rate limits, Asynq queues")]
    S3[("MinIO / S3<br/>assets")]
    SMTP[[SMTP]]

    subgraph ORCH["orchestrator service (no database)"]
        OW["orchestrator-worker<br/>every workflow and activity, the only event publisher"]
    end

    subgraph IDS["identity service (schema identity, role svc_identity)"]
        IDAPI["identity-api (+ identity-admin CLI)<br/>public API + internal listener :8190"]
        IDW["identity-worker<br/>token-version re-seeder, pruning, pending-user sweeper"]
        IDPG[("identity schema<br/>users, tokens, flow_results")]
    end

    subgraph CS["course service (schema course, role svc_course)"]
        CAPI["course-api<br/>course, enrollment, progress, certificate<br/>public API + internal listener :8191"]
        CW["course-worker<br/>consumers, Asynq jobs (start workflows)"]
        CPG[("course schema<br/>courses, enrollments, certificates,<br/>flow_results, processed_events, idempotency_keys")]
    end

    subgraph ANS["analytics service (schema analytics, role svc_analytics)"]
        AAPI["analytics-api<br/>read-only"]
        AW["analytics-worker<br/>analytics-aggregator, reconciler"]
        APG[("analytics schema<br/>mirrors, aggregates, processed_events")]
    end

    subgraph NS["notification service (schema notification, role svc_notification)"]
        NW["notification-worker<br/>dispatcher, sweeper, Asynq delivery pool"]
        NPG[("notification schema<br/>recipients, deliveries, processed_events")]
    end

    subgraph AUS["audit service (MongoDB only)"]
        AUAPI["audit-api<br/>failed events: list, inspect, replay"]
        AUW["audit-worker<br/>audit-archiver"]
    end

    Client --> IDAPI
    Client --> CAPI
    Client --> AAPI
    Client --> AUAPI

    IDAPI -->|start workflow by name| TMP
    CAPI -->|start workflow by name| TMP
    IDW -->|sweeper starts workflows| TMP
    CW -->|certificate and stale-release workflows| TMP
    TMP <-->|workflow and activity tasks| OW
    OW -->|internal step, signed token| IDAPI
    OW -->|internal step, signed token| CAPI
    IDAPI -->|step: state + flow result, one transaction| IDPG
    CAPI -->|step: state + flow result, one transaction| CPG
    OW -->|publish step| KF
    OW -->|park an unpublishable event| MG
    AAPI --> APG

    KF -->|consume| CW
    KF -->|consume| AW
    KF -->|consume| NW
    KF -->|consume, every topic| AUW
    CW -->|handler + marker| CPG
    AW -->|handler + marker| APG
    NW -->|handler + marker| NPG

    NW -->|enqueue delivery tasks| RD
    NW -->|send| SMTP
    CAPI --> RD
    CAPI -->|pre-signed URLs, asset checks| S3
    CW -->|Asynq jobs| RD

    AUW --> MG
    AUAPI --> MG
    AUAPI -->|replay: produce to retry.consumer-name| KF
    AAPI -->|failed-event counts, read only| MG
```

Each consuming worker parks an event whose retry budget is spent in MongoDB `failed_events` (§6.9); those arrows (`course-worker`, `analytics-worker`, `notification-worker` to MongoDB) are omitted from the diagram for readability. The API processes also use Redis (rate limiting, the token-version check); only the arrow that matters for the design is drawn.

### 4.6 Data flow and event flow

Three critical paths, traced end to end. Together they cover every execution substrate in the system.

**Path 1 — Enrollment (synchronous write, asynchronous consequences)**

```mermaid
sequenceDiagram
    participant C as Client
    participant A as course-api
    participant P as PostgreSQL
    participant T as Temporal
    participant O as orchestrator-worker
    participant K as Kafka
    participant X as Consumers
    participant Q as Asynq

    C->>A: POST /enrollments (Idempotency-Key)
    A->>P: cheap checks: course open, not already enrolled
    A->>T: start EnrollWorkflow enroll-<enrollmentID> (the API chose the id)
    A-->>C: 202 Accepted {id, status pending} + Location
    Note over C,A: the call ends here; the client polls GET /enrollments/{id}
    T->>O: workflow task, then the Enroll activity
    O->>A: internal step Enroll (signed token; workflow, run and activity ids in headers)
    A->>P: BEGIN; lock course row; insert enrollment + progress + counter + flow_results row; take event_seq
    A->>P: COMMIT
    A-->>O: result + StudentEnrolled event
    C->>A: GET /enrollments/{id} (until it is no longer pending)
    A-->>C: 200 {status active} (or rejected with its code, e.g. course_full)
    O->>T: HandOff: start a detached PublishEventWorkflow
    T->>O: PublishEvent activity (retried with no attempt limit)
    O->>K: publish StudentEnrolled; success after the broker ack
    K->>X: fan-out to independent consumer groups
    X->>P: each service writes its own effect + processed_events marker (analytics mirror, notification delivery row)
    X->>Q: notification sweeper enqueues the delivery task
    Q-->>C: email (retried independently)
```

The commit boundary is the contract: everything before it is guaranteed, everything after it is guaranteed *eventually* (the publish retries until Kafka accepts the event, so a Kafka outage delays the consequences and loses none). The user's 202 depends on none of the downstream work, and on Temporal only for starting the workflow; the enrollment itself exists once the workflow's first step has run.

**Path 2 — Course publishing (durable orchestration)**

```
POST /courses/{id}/publish  (course-api)
  └─> claim the draft version (conditional UPDATE to `publishing`, ADR-0028)
  └─> start workflow publish-{course}-{version} by name on course-flows  ──> 202 Accepted + workflow ID

The orchestrator runs PublishCourseWorkflow on publish-flows; every activity is an HTTP call to a step of course-api's internal API (ADR-0039):
        ValidateMetadata
        ├─ VerifyAssets   (object-store check per asset, bounded to 8 concurrent)
        └─ ComputeMetadata
        BuildOutline
        ├─ IndexSearch    (course_search_index upsert)
        └─ WarmCache      (Redis versioned detail key)
        PromoteAndPublish ── single transaction:
                           swap published_version_id
                           mark old version superseded
                           refresh the search-index row
                           take event_seq and describe course.course_published
  then: the workflow publishes course.course_published (PublishEvent activity, no attempt limit) ──> Kafka ──> consumers
  on any unrecoverable failure: the sibling of a parallel pair is cancelled and waited for; then MarkPublishFailed
                           (version -> publish_failed, one transaction that also describes course.publish_failed),
                           the workflow publishes it, then CleanupFailedPublish removes the failed version's
                           search-index row and cache key
```

Nothing a student can observe changes until `PromoteAndPublish` commits. A failure at any earlier step leaves the live version untouched and moves the draft to `publish_failed`. The analytics `course_stats` row is created by the analytics consumer from `course.course_published`, not by a workflow step (§7.4, ADR-0025). The workflow and its activities run in the orchestrator (§7.6, ADR-0039): each activity is an HTTP call to a step of `course-api`'s internal API.

**Path 3 — Event flow (one fact, many readers)**

What each running consumer does with each emitted event, taken from the consumers' handler registrations (`core/*/*/handlers.go`). Every event is also archived by `audit-archiver`; "+ audit" marks the five types that also produce an `audit_log` record (`core/audit/archive`).

| Event | analytics-aggregator | notification-dispatcher | course-instructor-mirror | enrollment-course-archival | certificate-issuer | audit-archiver |
|---|---|---|---|---|---|---|
| `identity.user_registered` | role mirror, platform counts | recipient mirror, welcome mail | name mirror | — | — | archive |
| `identity.user_profile_updated` | — | recipient mirror | name mirror | — | — | archive |
| `identity.user_role_changed` | role mirror, platform counts | — | — | — | — | archive + audit |
| `course.course_published` | course mirror, `course_stats` row, platform counts | instructor mail, course title | — | — | — | archive + audit |
| `course.publish_failed` | failure mirror (`GET /analytics/issues`) | instructor mail | — | — | — | archive + audit |
| `course.course_archived` | — | — | — | withdraw active enrollments | — | archive + audit |
| `enrollment.student_enrolled` | enrollment mirror, daily series, course stats | confirmation mail | — | — | — | archive |
| `enrollment.student_withdrawn` | enrollment mirror, course stats | — | — | — | — | archive |
| `progress.lesson_completed` | — | — | — | — | — | archive |
| `progress.course_completed` | completion rate, average time | congratulation mail | — | — | issue certificate | archive |
| `progress.certificate_issued` | — | student mail | — | — | — | archive + audit |

The search-index upsert and the course detail cache write have no Kafka consumer: they are the `IndexSearch` and `WarmCache` activities of the publish workflow (ADR-0025, DR-018), so a published course is indexed and cached before it goes live. The consumer names are the Kafka group ids and are listed in `libs/kafka/topics`; the first five columns run in the worker of the service named in §6.5, and `audit-archiver` in `audit-worker`. `enrollment-course-archival` exists because an archived course must not leave its already-enrolled students with an active status pointing at content that is gone (`core/course/services/course/README.md`, "Why archive, not delete"; `core/course/services/enrollment/README.md` has the implementation reasoning).

Each consumer maintains its own offset (its own consumer group) and its own `processed_events` rows, in the schema of the service that runs it (the audit archiver deduplicates by event id in MongoDB instead). A failure in one never blocks another — the property that makes the system diagnosable and independently recoverable. The exception is a refused dead-letter write, which holds the partition that hit the poison record until the store accepts it (§6.9).

### 4.7 Technology allocation

Each technology must satisfy a requirement no already-present technology satisfies. Rejections are recorded in §19.

| Technology | Role | Requirement that forces it |
|---|---|---|
| Go 1.26 (`go 1.26.12` in every `go.mod`, raised from 1.26.5 on 2026-11-29 because older standard libraries carry reachable vulnerabilities), Gin | API and workers | Specified; concurrency primitives suit the workload |
| PostgreSQL | System of record | Multi-row transactional integrity; constraints that enforce invariants |
| GORM | Data access | Specified. Used for CRUD; raw SQL for complex reads (§5.9) |
| Redis | Course detail cache, popularity ranking, rate limiting, token-version cache, Asynq queues | Sub-millisecond shared state across API replicas; one Redis database shared by the services, with Asynq queues namespaced per service (§6.7) |
| Apache Kafka | Domain event log | Multiple independent consumers of one fact, plus **replay** to rebuild read models |
| Schema Registry + Protobuf | Event contracts | Compatibility enforced at publish time across independent consumers; makes the permanent archive interpretable |
| Temporal | Workflow orchestration: publishing, and the write-then-publish flows (ADR-0037) | Durable multi-step execution that survives process death mid-sequence, and reliable event publication. The workflows and the activities run in `course-worker` and `identity-worker` (§6.2, §7.6) |
| Asynq | Job execution and scheduling | Per-job retry and backoff against unreliable third parties without blocking a Kafka partition; periodic jobs |
| MongoDB | Event archive, audit log, failure forensics | Append-only heterogeneous documents; keeps analytical and archival load off the OLTP primary. Owned by the audit service; the other workers only park dead letters into it (ADR-0034) |
| OpenTelemetry, Jaeger, Prometheus, Grafana | Observability | Specified; tracing is the only practical way to follow a flow across four execution substrates. Kafka UI (kafbat) is a local, read-only addition for browsing topics and events (ADR-0032 amendment 2026-12-07); pgAdmin, Redis Commander and Mongo Express are the local data browsers added the same way (ADR-0032 amendment 2026-12-08) |
| Docker Compose | Local environment | Specified |
| MinIO | Learning-asset object storage | **Not in the specified stack.** Added because course/lesson asset upload (SmartCourse.md §1, "upload learning materials") has no storage answer among the listed technologies. S3-API compatible, so a real deployment swaps the endpoint rather than the client. The image is the `pgsty/minio` fork, pinned by tag and digest (ADR-0019 amendment). See ADR-0019 and `docs/rfc/differences-from-requirements.md` |

---

## 5. Data architecture

### 5.1 Store allocation

| Store | Owns | Never |
|---|---|---|
| PostgreSQL | All transactional state; analytics aggregates; search index. One database, a schema and a role per service | — |
| Redis | Cache, popularity ranking, rate-limit state, token-version cache, Asynq queues | A source of truth. Loss of the cache and ranking costs latency; loss of the Asynq queues delays queued work (§5.7) |
| MongoDB | Event archive, audit log, failed-event forensics | Read on a learner-facing request path |

**MongoDB is written by the audit service's archiver and by each worker's dead-letter sink, and read only by admin and metrics routes.** The reads are `audit-api`'s failed-event list, inspect and replay (§15, ADR-0034) and `analytics-api`'s failed-event counts for `GET /analytics/issues`; none is latency-sensitive (ADR-0004 amendment 2026-11-27). If a product feature ever needs MongoDB on a learner-facing path, that is a signal the design has drifted.

### 5.2 Identifiers

**UUIDv7 for all primary keys.**

| Option | Assessment |
|---|---|
| `bigserial` | Leaks record counts; enumerable; requires a round trip before the ID is known |
| UUIDv4 | Random insertion order causes B-tree page splits and index bloat at volume |
| **UUIDv7** | **Chosen.** Time-ordered (append-friendly index locality), generated application-side, non-enumerable |

Stored as native `uuid`, not `varchar` — 16 bytes versus 36, with correct ordering semantics.

### 5.3 PostgreSQL schema

Written as SQL DDL because constraints are design decisions, not implementation detail. Managed by `golang-migrate` as versioned files, one independent migration sequence per Postgres schema (`migrations/{platform,identity,course,analytics,notification,cutover}/`, each with its own `x-migrations-table`). The `platform` set keeps `000001_extensions` (`citext` and `pg_trgm` in `public`); its older `000002` and `000003` still run on a fresh database, and the `cutover` set, which runs last, moves any rows they hold to the owning service and drops the `platform` schema, so no `platform` schema exists afterwards. `AutoMigrate` is not used: it cannot express partial unique indexes, check constraints, or enum types, and running schema inference against a shared database is unsafe.

**One Postgres schema per service (ADR-0024), one database, one Postgres role per service (ADR-0033).** `instructor_id`, `student_id`, and `idempotency_keys.user_id` below are plain `UUID` columns, not foreign keys, where they'd otherwise point at a table in another schema — no code reads across that boundary (callers are authorized via JWT claims, never a fresh lookup), so nothing relies on the database catching a dangling reference there. Foreign keys are kept everywhere a reference stays within one schema (e.g. `course_versions.course_id → courses.id`).

| Schema | §§ below |
|---|---|
| `identity` | 5.3.1, and its `flow_results` and `event_seq` in 5.3.5 |
| `course` (shared by course + enrollment + progress — ADR-0012's seat-limit transaction) | 5.3.2, 5.3.3, 5.3.4, `course_search_index` in 5.3.6, and `flow_results`, `event_seq`, `processed_events`, `idempotency_keys` in 5.3.5 |
| `analytics` | 5.3.6 (except `course_search_index`), and `processed_events` in 5.3.5 |
| `notification` | its own migration set, `migrations/notification`: `recipients`, `course_titles`, `enrollment_courses`, `deliveries` (with a stored `traceparent`) and `processed_events` as in 5.3.5 |

The `audit` service has no Postgres schema.

#### 5.3.1 Identity

```sql
CREATE TYPE user_role AS ENUM ('student', 'instructor', 'admin');

CREATE TABLE users (
    id              UUID PRIMARY KEY,
    email           CITEXT      NOT NULL UNIQUE,
    password_hash   TEXT        NOT NULL,
    full_name       TEXT        NOT NULL,
    role            user_role   NOT NULL DEFAULT 'student',
    status          TEXT        NOT NULL DEFAULT 'active'
                    CHECK (status IN ('active','suspended','deleted')),
    token_version   SMALLINT    NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE refresh_tokens (
    id              UUID PRIMARY KEY,
    user_id         UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash      BYTEA       NOT NULL UNIQUE,
    family_id       UUID        NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    revoked_at      TIMESTAMPTZ,
    replaced_by     UUID        REFERENCES refresh_tokens(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_refresh_user_active ON refresh_tokens(user_id) WHERE revoked_at IS NULL;
CREATE INDEX idx_refresh_family ON refresh_tokens(family_id);

CREATE TABLE password_reset_tokens (
    id              UUID PRIMARY KEY,
    user_id         UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash      BYTEA       NOT NULL UNIQUE,
    expires_at      TIMESTAMPTZ NOT NULL,
    used_at         TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_password_reset_user_active ON password_reset_tokens(user_id) WHERE used_at IS NULL;

CREATE TABLE email_verification_tokens (
    id              UUID PRIMARY KEY,
    user_id         UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash      BYTEA       NOT NULL UNIQUE,
    expires_at      TIMESTAMPTZ NOT NULL,
    used_at         TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_email_verify_user_active ON email_verification_tokens(user_id) WHERE used_at IS NULL;

ALTER TABLE users ADD COLUMN email_verified_at TIMESTAMPTZ;
```

Both new token tables follow the `refresh_tokens` pattern deliberately: only a hash is stored, so a database disclosure yields no usable token; each row is single-use (`used_at`), and a partial index keeps the "does this user have a live token" lookup cheap. Password-reset tokens expire in 30 minutes; email-verification tokens in 24 hours. Requesting a new token does not revoke an unexpired existing one outright — it is superseded on next use, consistent with the refresh-token family design rather than a second, divergent revocation scheme.

**Not built:** delivery of the reset and verification emails. The design was to send them as ordinary Asynq delivery jobs (§6.7) through the notification path. `identity` declares an `EmailSender` interface and every identity binary is wired with `LoggingEmailSender`, which only logs that it "would send" the email (`core/identity/clients/email/email_interface.go`); the `notification` service consumes no identity token event. The token tables, endpoints and single-use semantics are built and tested; the mail is not sent.

**Registration (ADR-0038 (b)).** `POST /auth/register` saves the user with status `pending` and its verification token in one transaction, then starts `ActivateUserWorkflow` with the user id alone (the email and the password hash never enter Temporal), and answers `202` with the same body whether or not the address exists. The workflow's database step moves the user to `active` and describes `identity.user_registered` from the row; a pending user cannot log in, so a client logs in after a short wait. If the workflow cannot be started the request answers `503` and the saved row stays; `identity-worker`'s sweeper (`JOBS_PENDING_USERS_INTERVAL`, `PENDING_USER_GRACE`) starts the activation for every public registration still pending after the grace period and the gauge `identity_pending_users_stale` feeds the `IdentityPendingUsersStale` alert. The gap is stated: between the save and the workflow start a crash leaves a pending user until the sweeper runs.

`POST /auth/password-reset/request` and `POST /auth/verify-email/resend` respond `202` regardless of whether the email exists, for the same reason login failure responses are uniform (§11.3): existence of an account must not be inferable from response shape or timing.

`CITEXT` makes email comparison case-insensitive at the database level, so `Alice@x.com` and `alice@x.com` cannot both register — an application-level `lower()` check races under concurrent registration.

`token_version` backs the privilege-sensitive revocation check (§11.2 addendum, ADR-0015): incremented whenever role or status changes, embedded in the access token at issuance, checked against a Redis-cached current value (`user:tv:<user_id>`) on the small set of routes where a stale token is dangerous. Because Redis can be flushed, `identity-worker` runs a re-seeder that rewrites the cached versions (§11.2).

Refresh tokens are stored as SHA-256 hashes: a database disclosure does not yield usable tokens. `family_id` and `replaced_by` implement rotation with reuse detection (§11.2).

#### 5.3.2 Courses and versions

```sql
CREATE TYPE version_state AS ENUM ('draft','publishing','ready','publish_failed','superseded');

CREATE TABLE courses (
    id                   UUID PRIMARY KEY,
    instructor_id        UUID        NOT NULL, -- no FK: identity.users is a different schema (ADR-0024)
    slug                 TEXT        NOT NULL UNIQUE,
    published_version_id UUID,
    draft_version_id     UUID,
    enrollment_limit     INT         CHECK (enrollment_limit IS NULL OR enrollment_limit > 0),
    enrollment_count     INT         NOT NULL DEFAULT 0 CHECK (enrollment_count >= 0),
    archived_at          TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_courses_instructor ON courses(instructor_id);
CREATE INDEX idx_courses_published ON courses(id)
    WHERE published_version_id IS NOT NULL AND archived_at IS NULL;

CREATE TABLE course_versions (
    id               UUID PRIMARY KEY,
    course_id        UUID          NOT NULL REFERENCES courses(id) ON DELETE CASCADE,
    version_number   INT           NOT NULL,
    state            version_state NOT NULL DEFAULT 'draft',
    title            TEXT          NOT NULL,
    description      TEXT          NOT NULL DEFAULT '',
    category         TEXT,
    level            TEXT          CHECK (level IN ('beginner','intermediate','advanced')),
    tags             TEXT[]        NOT NULL DEFAULT '{}',
    language         TEXT          NOT NULL DEFAULT 'en',
    total_lessons    INT           NOT NULL DEFAULT 0,
    total_duration_s INT           NOT NULL DEFAULT 0,
    workflow_id      TEXT,
    publish_error    TEXT,
    published_at     TIMESTAMPTZ,
    publish_started_at TIMESTAMPTZ, -- when the current publish claim was taken (ADR-0028)
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    UNIQUE (course_id, version_number)
);
CREATE UNIQUE INDEX idx_one_draft_per_course ON course_versions(course_id)
    WHERE state IN ('draft','publishing');

ALTER TABLE courses
    ADD CONSTRAINT fk_published_version
    FOREIGN KEY (published_version_id) REFERENCES course_versions(id),
    ADD CONSTRAINT fk_draft_version
    FOREIGN KEY (draft_version_id) REFERENCES course_versions(id);
```

`idx_one_draft_per_course` is load-bearing: it makes concurrent publish attempts on the same course impossible at the storage layer rather than relying on an application check that races.

A course is publicly visible if and only if `published_version_id IS NOT NULL AND archived_at IS NULL`. Visibility is derived from data, not from a status column that can drift out of sync with reality.

#### 5.3.3 Content

```sql
CREATE TABLE modules (
    id                UUID PRIMARY KEY,
    course_version_id UUID NOT NULL REFERENCES course_versions(id) ON DELETE CASCADE,
    module_key        UUID NOT NULL,
    position          INT  NOT NULL,
    title             TEXT NOT NULL,
    UNIQUE (course_version_id, position),
    UNIQUE (course_version_id, module_key)
);

CREATE TABLE lessons (
    id           UUID  PRIMARY KEY,
    module_id    UUID  NOT NULL REFERENCES modules(id) ON DELETE CASCADE,
    lesson_key   UUID  NOT NULL,
    position     INT   NOT NULL,
    title        TEXT  NOT NULL,
    content_type TEXT  NOT NULL CHECK (content_type IN ('video','text','pdf','link')),
    content      JSONB NOT NULL DEFAULT '{}'
                 CHECK (pg_column_size(content) < 65536),
    asset_key    TEXT,
    duration_s   INT   NOT NULL DEFAULT 0,
    UNIQUE (module_id, position),
    UNIQUE (module_id, lesson_key)
);
CREATE INDEX idx_lessons_key ON lessons(lesson_key);
```

Three decisions here carry weight.

**Content hangs off `course_version_id`, not `course_id`.** Versions are immutable snapshots; publishing a new version copies the tree. The cost is duplication — acceptable at this scale, where a course has tens of lessons. The alternative (shared content rows with version ranges) avoids duplication but makes every content read a temporal query and every edit a range split. Copy-on-write is chosen for comprehensibility. Reversal trigger: courses with thousands of lessons, or storage pressure from version history.

**`lesson_key` is stable across versions; `id` is not.** This is the consequence of immutable versions that is easiest to miss. If progress referenced `lessons.id`, republishing a course would orphan every student's progress, because the new version has new lesson rows. `lesson_key` is carried forward when a version is cloned, so progress survives republication. New lessons get a new key; deleted lessons leave orphaned progress rows that are simply not displayed.

**`content` is JSONB with a hard size cap.** Lesson payloads differ by type — a video lesson holds a duration and captions reference, a text lesson holds markdown. JSONB provides that flexibility without a separate document store, and without losing the join to progress (§5.5). The 64 KB check constraint prevents a single oversized payload from degrading every query that touches the table.

#### 5.3.4 Enrollment and progress

```sql
CREATE TYPE enrollment_status AS ENUM ('active','completed','withdrawn');

CREATE TABLE course_prerequisites (
    course_id     UUID NOT NULL REFERENCES courses(id) ON DELETE CASCADE,
    prerequisite_id UUID NOT NULL REFERENCES courses(id),
    PRIMARY KEY (course_id, prerequisite_id),
    CHECK (course_id <> prerequisite_id)
);

CREATE TABLE enrollments (
    id            UUID PRIMARY KEY,
    student_id    UUID NOT NULL, -- no FK: identity.users is a different schema (ADR-0024)
    course_id     UUID NOT NULL REFERENCES courses(id),
    status        enrollment_status NOT NULL DEFAULT 'active',
    enrolled_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at  TIMESTAMPTZ,
    withdrawn_at  TIMESTAMPTZ,
    CHECK ((status = 'completed') = (completed_at IS NOT NULL)),
    CHECK ((status = 'withdrawn') = (withdrawn_at IS NOT NULL))
);
CREATE UNIQUE INDEX idx_one_active_enrollment ON enrollments(student_id, course_id)
    WHERE status IN ('active','completed');
CREATE INDEX idx_enrollments_student ON enrollments(student_id, status);
CREATE INDEX idx_enrollments_course ON enrollments(course_id) WHERE status <> 'withdrawn';
CREATE INDEX idx_enrollments_enrolled_at ON enrollments(enrolled_at);

CREATE TABLE lesson_progress (
    id            UUID PRIMARY KEY,
    enrollment_id UUID NOT NULL REFERENCES enrollments(id) ON DELETE CASCADE,
    lesson_key    UUID NOT NULL,
    completed_at  TIMESTAMPTZ,
    last_position_s INT NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (enrollment_id, lesson_key)
);
CREATE INDEX idx_progress_enrollment ON lesson_progress(enrollment_id);

CREATE TABLE certificates (
    id                UUID PRIMARY KEY,
    enrollment_id     UUID NOT NULL UNIQUE REFERENCES enrollments(id),
    verification_code TEXT NOT NULL UNIQUE,
    student_name      TEXT NOT NULL,
    course_title      TEXT NOT NULL,
    issued_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    student_id        UUID NOT NULL,                              -- added by course/000007; no FK (identity is another schema)
    course_id         UUID NOT NULL REFERENCES courses(id),       -- added by course/000007
    course_version_id UUID REFERENCES course_versions(id),        -- added by course/000007; nullable
    CHECK (verification_code ~ '^[A-Z2-7]{26}$')
);
```

`idx_one_active_enrollment` is a **partial** unique index. It prevents duplicate active enrollments while permitting re-enrollment after withdrawal — which a plain unique constraint would block. This is the database enforcing the business rule from FR-1; the application check is a courtesy that returns a friendly error, not the guarantee.

The paired `CHECK` constraints on `enrollments` make status and timestamp inconsistency unrepresentable. A row cannot claim `completed` without a completion time.

Certificates snapshot the student name and course title. A certificate must remain accurate if the user later changes their name or the course is retitled — it attests to a historical fact.

#### 5.3.5 Integration tables (`flow_results`, `event_seq`, `processed_events`, `idempotency_keys`)

Each service owns the ones it needs, **in its own schema, with the same columns** (ADR-0024, ADR-0033), and there is no shared `platform` schema (the `migrations/cutover` set moved the rows and dropped it):

| Table | Exists in | Because |
|---|---|---|
| `flow_results` and the sequence `event_seq` | `identity`, `course` | those services produce events (`identity.*`; `course.*`, `enrollment.*`, `progress.*`) through Temporal workflows (§6.2). `flow_results` holds the committed result of each workflow database step; `event_seq` is the ordering number an event carries |
| `processed_events` | `course`, `analytics`, `notification` | those services consume events through `libs/eventbus` (the audit service dedups by event id in MongoDB instead) |
| `idempotency_keys` | `course` | the `Idempotency-Key` header is handled on the course-api `POST` routes only |

The `flow_results` row and the `processed_events` marker are written in the same transaction as the state change or effect they protect, in the owning service's schema. The DDL below is shown once; the table has the same columns in each schema that has it, except `idempotency_keys`, which exists only in `course`. `idempotency_keys.user_id` has no FK into `identity.users` for the same cross-schema-FK reason as `courses.instructor_id` above. Migrations: `identity/000003` and `course/000010` (`event_seq` and `flow_results`), `course/000008` and `course/000009`, `analytics/000005`, `notification/000003`. The `outbox` tables of `identity/000002` and `course/000008` are dropped by `identity/000004` and `course/000011`, which refuse to run while an outbox row is still unpublished: let the previous version drain first.


```sql
CREATE SEQUENCE event_seq;   -- the ordering number of every event of this schema (course/000010, identity/000003);
                            -- the former outbox id sequence, renamed so the numbers continue

CREATE TABLE flow_results (
    key        TEXT        PRIMARY KEY,   -- workflow id / run id / activity id: the same on every retry
    result     JSONB       NOT NULL,      -- what the workflow database step returned (its result and event)
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_flow_results_created_at ON flow_results (created_at);

CREATE TABLE processed_events (
    consumer_name TEXT        NOT NULL,
    event_id      UUID        NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE idempotency_keys (
    key             TEXT        NOT NULL,
    user_id         UUID        NOT NULL, -- no FK: identity.users is a different schema (ADR-0024)
    endpoint        TEXT        NOT NULL,
    request_hash    BYTEA       NOT NULL,
    response_status INT,
    response_body   JSONB,   -- legacy: rows written before course/000009 or moved by the cutover
    response_raw    BYTEA,   -- the response body byte for byte (course/000009)
    response_headers JSONB,  -- Content-Type and Location, replayed with the body
    state           TEXT        NOT NULL DEFAULT 'in_progress'
                    CHECK (state IN ('in_progress','completed')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (key, user_id, endpoint)
);
```

`event_seq` is a plain sequence rather than a UUIDv7 because consumers compare numbers: a mirror applies an event only if its number is greater than the stored `last_event_id`. It is taken inside the transaction that changes the state, so the number reflects the order of the writes (not the order of publication, which is why the guard exists). `flow_results` makes a workflow database step safe to retry: Temporal runs activities at least once, so the step stores its result under the activity's identity in the same transaction as the change, and a retry after a lost acknowledgement finds it and returns it instead of changing the data again (`libs/eventflow`, `Run`).

`processed_events` is keyed on `(consumer, event_id)` — each consumer deduplicates independently, because one consumer having processed an event says nothing about another. Each worker prunes its own `flow_results` (`FLOW_RESULTS_RETENTION`, default 168 h, intended to exceed the Temporal namespace's workflow retention), `processed_events` (`PROCESSED_EVENTS_RETENTION`, default 336 h; it must exceed the Kafka topic retention and the longest wait before a parked event is replayed, or a late duplicate would be applied again) and, in `course`, expired idempotency keys.

`idempotency_keys` records `request_hash` (method, path, query and body) so that the same key with a *different* request is rejected as a client error (`422 idempotency_key_reused`) rather than silently returning the earlier response. The `in_progress` state handles concurrent retries of an in-flight request (`409 idempotency_request_in_progress`). A completed 2xx response is stored byte for byte in `response_raw`, with its `Content-Type` and `Location` in `response_headers`, and replayed with `Idempotent-Replayed: true`, so an empty or non-JSON body replays too; rows from before `course/000009` replay from the legacy JSONB `response_body` (`libs/idempotency/README.md`). Which responses are stored and which routes are wrapped is in §15.1.

#### 5.3.6 Read models

`course_search_index` stays in the `course` schema (its FK to `courses(id)` is unchanged — same schema, ADR-0024) until a standalone `search` module is built (none exists; the index is written by the `IndexSearch` publish activity inside `core/course`, ADR-0025); the `analytics_*` tables below moved to their own `analytics` schema and lost the `analytics_` prefix (redundant once namespaced) and their FKs into `course.courses`.

```sql
CREATE TABLE course_search_index (
    course_id        UUID PRIMARY KEY REFERENCES courses(id) ON DELETE CASCADE,
    version_id       UUID NOT NULL,
    title            TEXT NOT NULL,
    description      TEXT NOT NULL,
    instructor_name  TEXT NOT NULL,
    category         TEXT,
    level            TEXT,
    tags             TEXT[] NOT NULL DEFAULT '{}',
    enrollment_count INT  NOT NULL DEFAULT 0,
    search_vector    TSVECTOR NOT NULL,
    indexed_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_search_vector ON course_search_index USING GIN(search_vector);
CREATE INDEX idx_search_title_trgm ON course_search_index USING GIN(title gin_trgm_ops);
CREATE INDEX idx_search_facets ON course_search_index(category, level);
```

**`analytics` schema** (ADR-0024, ADR-0033). `core/analytics/analytics` never queries `course.courses`, `course.enrollments`, or `identity.users` directly — three mirror tables hold exactly the fields it needs, upserted row-by-row by the `analytics-aggregator` consumer from Kafka events (`core/analytics/analytics/consumer.go`), and the aggregate tables below are recomputed from those mirrors (ADR-0017's rebuildability principle, pointed at this schema's own data):

```sql
CREATE TABLE user_role_mirror (
    user_id       UUID PRIMARY KEY,
    role          TEXT NOT NULL,
    last_event_id BIGINT NOT NULL DEFAULT 0, -- guards against a user's events being applied out of order (the producing service's `event_seq`)
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE course_mirror (
    course_id     UUID PRIMARY KEY,
    published     BOOLEAN NOT NULL DEFAULT false,
    instructor_id UUID,  -- nullable, no backfill (analytics/000003): NULL means readable by admins only until the next course_published
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE enrollment_mirror (
    enrollment_id UUID PRIMARY KEY,
    course_id     UUID NOT NULL,
    student_id    UUID NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('active','completed','withdrawn')),
    enrolled_at   TIMESTAMPTZ,  -- NULL until student_enrolled arrives, if a later event arrived first (analytics/000002)
    completed_at  TIMESTAMPTZ,
    last_event_id BIGINT NOT NULL DEFAULT 0, -- ordering guard, as on user_role_mirror
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE course_stats (
    course_id            UUID PRIMARY KEY,
    total_enrollments    BIGINT NOT NULL DEFAULT 0,
    active_enrollments   BIGINT NOT NULL DEFAULT 0,
    completions          BIGINT NOT NULL DEFAULT 0,
    completion_rate      NUMERIC(5,4) NOT NULL DEFAULT 0,
    avg_completion_s     BIGINT,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE daily_enrollments (
    day       DATE NOT NULL,
    course_id UUID NOT NULL,
    count     INT  NOT NULL DEFAULT 0,
    PRIMARY KEY (day, course_id)
);

CREATE TABLE platform_snapshot (
    id                  BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    total_students      BIGINT NOT NULL DEFAULT 0,
    total_instructors   BIGINT NOT NULL DEFAULT 0,
    total_courses_published BIGINT NOT NULL DEFAULT 0,
    avg_courses_per_student NUMERIC(8,3) NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The Workflow Issues half of the ninth metric (analytics/000004, DR-026): the workflow
-- failures are course-schema facts, so they arrive as course.publish_failed events.
CREATE TABLE publish_failures (
    event_id        UUID PRIMARY KEY,
    workflow        TEXT NOT NULL,
    course_id       UUID NOT NULL,
    version_id      UUID NOT NULL,
    version_number  INT NOT NULL,
    failed_activity TEXT NOT NULL DEFAULT '',
    reason          TEXT NOT NULL DEFAULT '',
    failed_at       TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE workflow_issue_stats (
    workflow   TEXT PRIMARY KEY,
    failed     BIGINT NOT NULL DEFAULT 0 CHECK (failed >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

The search index is a **separate table, deliberately not a generated column or trigger on `course_versions`**. A trigger would make index maintenance invisible and synchronous, deleting a required publishing step (FR-2) and coupling index updates to the write transaction. A separate table keeps indexing asynchronous, replayable, and observable — and means substituting OpenSearch later replaces one consumer rather than restructuring the write path.

`platform_snapshot` uses the single-row-table idiom: `id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id)` makes a second row impossible.

`user_role_mirror.last_event_id` (and `enrollment_mirror.last_event_id`) exist because moving analytics off direct table reads reopened a race direct reads never had: a user's `identity.user_registered` and a later `identity.user_role_changed` can be applied out of order (Kafka orders per partition key, the consumer runs several handlers concurrently, and events from different services are not ordered at all, §6.5). A naive upsert would let whichever finishes last win, silently reverting a promotion. `UpsertUserRoleMirror` (`core/analytics/analytics/repository.go`) only applies an update when the incoming event's `event_seq` is newer than what's recorded. `course_mirror` doesn't need the same guard — see `core/analytics/analytics/README.md` for why.

### 5.4 MongoDB collections

Owned by the audit service (`core/audit`, ADR-0034) through `libs/mongostore`; field names are those of `libs/mongostore`.

```
events            { _id: event_id, event_type, schema_id, schema_version, aggregate_type,
                    aggregate_id, occurred_at, trace_id, payload, headers, archived_at,
                    topic, key, partition, offset }
audit_log         { _id, actor_id, actor_role, action, resource_type, resource_id,
                    before, after, ip, user_agent, at, trace_id, event_id }
failed_events     { _id, event_id, consumer, event_type, topic, aggregate_type, aggregate_id,
                    payload, event_seq, schema_id, schema_version, occurred_at, trace_id, span_id,
                    actor_id, attempts, errors[{at, attempt, message}], first_failed_at,
                    last_failed_at, status (parked | replayed), replayed_at }
```

Indexes: `events` on `{aggregate_id, occurred_at}`, `{event_type, occurred_at}`, `{trace_id}` (the `_id` index makes the event id unique); `audit_log` on `{resource_type, resource_id, at}`, `{actor_id, at}` and a partial unique index on `{event_id}` so one source event yields one audit record; `failed_events` on a unique `{event_id, consumer}`, `{status, _id}` and `{status, last_failed_at}`. No collection has a TTL index: the archive and the audit log are permanent (retention policy is deferred, §20 D7).

`events` holds every event the services emit, written by `audit-archiver` with the schema id of the record's registry frame and its Kafka coordinates, idempotently by event id. `audit_log` covers five event types: role change, publish, publish failure, archive and certificate issuance (`core/audit/archive`), plus the `failed_event_replayed` entry that `audit-api` writes with the admin's id. It records the actor (`system` when the event had none), not just the change, which is what distinguishes an audit trail from an event log. **Not built:** audit entries for enrollment overrides and administrative deletion, because those operations and their events do not exist.

`failed_events` is what makes the "Failed Events / Workflow Issues" metric (§9) actionable: it holds the payload and the failure history (one entry per attempt), so an operator can diagnose and replay rather than observe a count.

### 5.5 Why course content is in PostgreSQL, not MongoDB

The most contestable decision in this document, so the reasoning is given in full.

The case for MongoDB is real: a course outline is a nested document, and document stores model nesting naturally. The case against is access patterns. A consuming frontend touches content in three shapes:

1. **Catalogue browse** — 20 cards with title, instructor, level, enrollment count. Touches no content tree.
2. **Course detail** — full outline *joined against this student's per-lesson completion and enrollment status*.
3. **Lesson player** — one lesson payload, plus adjacent navigation and a progress write.

Shape 2 decides it. It is the most-requested authenticated page in a learning product, and it joins content against progress and enrollment. Split across stores, that page becomes a cross-store join stitched in application code: two round trips, no referential integrity between lesson and progress, and a partial-failure mode on the hottest page in the product.

PostgreSQL with JSONB provides the schema flexibility that motivated MongoDB — per-type lesson payloads — while keeping `lesson_key` joinable to `lesson_progress` and enforceable by constraints.

**Reversal trigger:** lesson payloads becoming deeply nested and queried by internal structure, or content volume where copy-on-write versioning becomes a storage problem.

### 5.6 The course detail cache

Shape 2 is read constantly and changes only on publish — an ideal cache target.

The publishing workflow's `BuildOutline` activity assembles the complete detail document of the draft version (course, version, modules, lessons with their keys, titles, durations and ordering) and the `WarmCache` activity writes it to Redis under `course:detail:{course_id}:v{version_number}` with a 24 h TTL. `GET /courses/{slug}` reads the course row and the published version row from PostgreSQL (to learn which version is live and to serve the live `enrollment_count` and `enrollment_limit`, which are never taken from the cache) and then reads the module and lesson tree from Redis, falling back to PostgreSQL and refilling the key on a miss.

Versioning the key means publication does not invalidate anything — it writes a new key before `PromoteAndPublish` swaps the published pointer, so there is no window where the cache is empty under load. Old keys expire by TTL. The cached document holds no per-student data: a student's completion state comes from `GET /enrollments/{id}/progress`, a separate read.

Redis being unavailable degrades latency, never correctness. Reconciliation of the cache and of `course_search_index` (the ADR-0017 gap that ADR-0025 records) is built (2026-11-29): `Service.RepairDerivedData`, run every `JOBS_REPAIR_DERIVED_INTERVAL` (default 15 minutes) by `course-worker`. It rebuilds from Postgres with the publish builders, never writes Postgres, takes the course row `FOR SHARE` so a promotion cannot be overwritten, and is bounded per run (200 index candidates, 200 courses compared for the cache, 2000 keys scanned for eviction). Verified with testcontainers only: not run against the Compose stack or two real replicas, and its per-run cost on a large catalogue is unmeasured.

This also gives the "cache refresh" publishing step (FR-2) real work to do rather than being a token gesture.

### 5.7 Redis keyspace

| Key | Type | TTL | Purpose |
|---|---|---|---|
| `course:detail:{course_id}:v{version_number}` | String (JSON) | 24 h | Course detail structure (§5.6) |
| `analytics:popular_courses` | Sorted set (member `course_id`, score enrollments) | 5 min, rewritten by the analytics reconciler | Most popular courses (§9.1) |
| `ratelimit:{scope}:...` | GCRA state (via `redis_rate`) | Rolling | Rate limiting (§11.3, ADR-0020) |
| `user:tv:{user_id}` | String (int) | None | Cached `token_version`, for the privilege-sensitive revocation check (§11.2 addendum) |
| `{service}:critical`, `{service}:default`, `{service}:low` and Asynq's other keys | Various | Managed by Asynq | Job queues, one namespace per service (`identity`, `course`, `analytics`, `notification`) |

The catalogue reads PostgreSQL, the authoritative `courses.enrollment_count` is reconciled in PostgreSQL by a `course-worker` job, and the ranking key is the one in the table.

The cache, the ranking and the rate-limit state are reconstructible from PostgreSQL, and `identity-worker`'s re-seeder rewrites `user:tv:*` from `users.token_version`. The Asynq keys are not reconstructible by themselves: notification deliveries are recorded in PostgreSQL first and the sweeper re-enqueues rows that stay pending, and periodic jobs are enqueued again by the next scheduler tick, so a flush delays work and does not lose it (ADR-0013 amendment 2026-11-27). That amendment is from reading the code and a local persistence test; a Redis wipe has not been run against a live stack with the workers watching the recovery. After a flush, an admin or an instructor can be refused or briefly over-permitted on freshness-checked routes until the re-seeder runs (§11.2).

### 5.8 Migrations

`golang-migrate`, versioned `NNNNNN_description.up.sql` / `.down.sql` — one independent sequence per service's schema (`migrations/{platform,identity,course,analytics,notification,cutover}/`, ADR-0024, ADR-0033), not one flat directory. Order: `platform identity course analytics notification cutover`. Per-service Postgres roles (`svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`) are created by `scripts/db-roles.sh` from environment variables, never from a committed migration; see `migrations/README.md`. Every migration has a `down` file, and a full up, down-all, up round trip was run on a throwaway Postgres on 2026-11-26 (`docs/plans/week-3-acceptance-matrix.md`, EG-W1-2, status partial). Migrations run as an explicit step, never automatically on service start — an API replica starting during a rolling restart must not race another replica to alter a table.

### 5.9 GORM usage boundary

GORM is used for single-entity CRUD and simple associations. Raw SQL (`db.Raw`) is used for the catalogue query, search, analytics aggregation, and anything with a non-trivial join or window function.

The reason is predictability. GORM's `Preload` issues a second query per association — convenient, and the most common source of N+1 problems in Go codebases. On the catalogue path, the generated SQL must be known rather than inferred. Repository methods return domain types either way, so the choice is invisible outside the repository.

---

## 6. Event architecture

### 6.1 The problem being solved

Publishing an event after committing a transaction is a **dual write**. If the process dies between commit and publish, the database records an enrollment that no consumer ever hears about. Analytics are then permanently wrong, with no mechanism to notice. This is the direct cause of the inconsistency described in the commissioning brief, and it cannot be fixed with retries — the retry state itself is lost with the process.

The obvious cure, a Temporal workflow whose last step publishes the event, only moves the gap if the handler first commits to PostgreSQL and then starts the workflow: a crash between the two leaves a committed change that no workflow will ever publish. The design (§6.2, ADR-0037) therefore starts the workflow *first* and makes the database change its first step.

### 6.2 Workflow-first publication (ADR-0037)

Every state change that produces an event is a Temporal workflow, and nothing is committed before the workflow exists. The handler starts the workflow by a request-scoped id: for enrollment `enroll-<enrollmentID>`, the id the API generates for the request and whose retries the `Idempotency-Key` middleware answers by replaying the stored 202; for the flows that wait, an id built from the aggregate and the `Idempotency-Key` (or a fresh uuid), so a retried request attaches to the run in flight or, for a finished run, gets that run's first answer, success or rejection (`eventflow.TemporalRunner.Run`), while a new request is a new run. Business uniqueness stays with the database constraints, never with the workflow id: a student may enroll again after withdrawing.

```
handler ── start workflow (5 s bound; 503 if Temporal is unreachable) ──▶ Temporal ──▶ orchestrator
  step 1  activity      an HTTP call to the owning service's internal step, which runs
                        BEGIN
                          lock, check, INSERT enrollments ..., UPDATE courses SET enrollment_count ...
                          take event_seq, INSERT INTO flow_results (key, result)
                        COMMIT                      ── the result a waiting request is answered from
  step 2  HandOff       start a detached PublishEventWorkflow (id = the event id); the parent finishes
          PublishEvent  encode and produce to Kafka; retried with no attempt limit
```

- **Exactly-once database effect.** Temporal runs activities at least once. Step 1 runs inside `eventflow.Run`: it takes an advisory lock on the activity's identity, returns the stored `flow_results` row if one exists and otherwise runs the transaction and stores its result in the same transaction. A retry after a lost acknowledgement therefore returns the committed result and the same event instead of changing the data again.
- **At-least-once publication, absorbed by consumers.** The event id is a UUIDv5 of the workflow id and the event type, so a retry, a replay and a redelivery name one event and `processed_events` absorbs the duplicate (§6.6). Duplicates are normal; consumer idempotency is mandatory.
- **No request waits for Kafka.** The 202 flows answer before step 1 runs; the flows that wait (role and profile changes, archive, bootstrap admin) wait for the workflow's result, bounded at 20 s (`eventflow.DefaultResultTimeout`, below the 30 s HTTP write timeout): with no worker polling they answer 503 and the workflow stays queued. `HandOff` lets the parent workflow finish as soon as the child publish workflow has started, so a Kafka outage never slows or fails a request. Flows nobody waits on (publish, the certificate issuer, the stale-publish release) publish inside their own workflow.
- **Rejections and failures.** A rejection of the request (an `AppError` below 500: course full, not found, validation) ends the workflow without retry and reaches the handler with its original status and code (`eventflow.Fail`, `eventflow.Decode`). Any other error is retried (500 ms, doubling to 10 s, no attempt limit, 15 s per attempt) because giving up on a step that may have committed would lose its event. Nothing is rolled back when Kafka is down: a committed enrollment is never undone for a downstream outage.
- **Who the actor is.** The activity does not run in the request, so the authenticated user is carried by a Temporal context propagator (`eventflow.ActorPropagator`, set by the API runners from the request) and stamped on the event as `actor_id`; the orchestrator forwards it to the service's internal step in the `X-Actor-Id` header, and the service stamps it on the event it describes. Consumer-started and system flows have none.
- **Ordering.** The event carries `event_seq`, a number from the schema's `event_seq` sequence taken in the writing transaction, in the Kafka header `event_seq`. Consumers' `last_event_id` guards compare it (§5.3.6). Events of separate workflows for one aggregate can reach Kafka in a different order than they were written. The mirror handlers guard by `event_seq` and aggregates are recomputed from the mirrors, but order-dependence was not re-audited consumer by consumer; the end-to-end ordering scenarios are the check.

**No service publishes to Kafka directly.** The orchestrator's publish step (`libs/eventflow`, through `libs/eventbus`'s publisher) is the only path from state change to event, and `scripts/check-orchestrator-only.sh` fails CI if another service builds an event producer. The one deliberate exception is the audit service's replay, which produces a stored event to a retry topic (§6.9).

**What this costs, stated plainly.** Temporal is now in every write path that produces an event: with it unreachable, enrollment, withdrawal, lesson completion, role and profile changes and archive answer 503 and commit nothing, and registration answers 503 with its pending user already saved, which the sweeper activates once Temporal is back (before, only publishing needed it, and a Kafka outage was buffered by the outbox). Temporal, not an outbox table, now holds the backlog during a Kafka outage, in its own database (the same PostgreSQL server in compose); no load test of a long outage under heavy traffic has been run. Temporal holds the workflow inputs, results and failure messages for its retention period; since ADR-0038 the signup workflow's input is only a user id, and the payload codec (§11.8) encrypts what remains, such as the email address and name inside an event payload. Unlimited retries hide an outage unless something watches them: `event_publish_total{outcome="retry"}` and the `EventPublishRetrying` alert are part of the design (§12.3).

### 6.3 The publish step

`PublishEvent` (`libs/eventflow`) is the Temporal activity that publishes an event. It decodes nothing of its own: it builds the `DecodedEvent` (`libs/eventing`) from the `EventInput` the database step returned, stamps the trace ids of the activity's span, and hands it to the Kafka publisher in `libs/eventbus`, which encodes it (envelope plus Protobuf payload, schema registered) and produces it with `acks=all`. It returns success only after the broker acknowledges.

- **Retry policy.** No attempt limit; first delay 1 s, doubling to a 30 s ceiling, 30 s per attempt (above `KAFKA_PRODUCE_TIMEOUT`, default 20 s, at most 25 s, so Kafka gives up before Temporal cuts the attempt off). After a Kafka outage ends, the backlog drains within about the ceiling. Temporal's documentation says failed attempts of one activity add no history event, so a long outage does not grow a workflow's history. The publish activity runs on its own queue and worker pool in the orchestrator (`TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES`, default 16), apart from the workers that call the services' steps (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, default 16), so a Kafka outage cannot take the slots the database steps need and the burst after recovery cannot starve them.
- **Permanent failures.** A broker problem is `eventing.Transient` and is retried. Any other failure (an event the codec cannot encode, a record the broker rejects) is parked in MongoDB `failed_events` under the consumer name `relay` (kept so already-parked records stay valid), and counts as done; `audit-api` lists and replays it (§6.9). With no MongoDB the activity fails without retry: the event is not delivered and not stored, the workflow shows failed in the Temporal UI, and `event_publish_total{outcome="failed"}` and the `EventPublishFailed` alert report it. A refused park is retried, so an event is never dropped unparked.
- **Per-service queues.** The identity workflows run in the orchestrator on `TEMPORAL_IDENTITY_TASK_QUEUE` (default `identity-flows`), the course workflows on `TEMPORAL_COURSE_TASK_QUEUE` (default `course-flows`) and the publish workflows on `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE` (default `publish-flows`); every queue that hosts flows registers `PublishEventWorkflow`, and the `PublishEvent` activity runs on its own queue (`TEMPORAL_PUBLISH_TASK_QUEUE`, default `publish-events`) with its own worker pool. No service hosts a Temporal worker (`scripts/check-orchestrator-only.sh`).
- **Why not CDC or polling.** Polling an outbox at 200 ms and logical decoding were the earlier alternatives (§19.13). The reversal trigger for this design is Temporal capacity or availability becoming the limit for the write path (ADR-0037): the hottest flows would return to an outbox.

### 6.4 Event envelope

Every event carries the same envelope, with `payload` the only type-specific part:

| Field | Purpose |
|---|---|
| `event_id` (UUID) | Deduplication key |
| `event_type` | e.g. `enrollment.student_enrolled` |
| `schema_version` | Registry version of the payload's subject, so the payload schema is resolvable |
| `aggregate_type`, `aggregate_id` | Source entity; `aggregate_id` is the partition key |
| `occurred_at` | When the state change committed, not when published |
| `trace_id`, `span_id` | W3C trace context — see §12.2 |
| `actor_id` | Who caused it, for audit |
| `payload` | Protobuf-encoded, type-specific |

On the wire the Kafka value is a Schema Registry frame around this envelope, keyed by `aggregate_id`; the record headers carry `event_id`, `event_type`, `event_seq` and, when tracing is on, `traceparent` (`libs/eventbus`). The workflow's database step returns the payload as the JSON of the event's Protobuf message, which the publisher parses strictly into that message before producing; the trace ids are those of the publishing activity's span.

### 6.5 Topics and events

Topic per **aggregate**, not per event type. Per-type topics multiply partitions and destroy ordering between related facts — `CourseCompleted` must not be processed before the `LessonCompleted` that caused it.

| Topic | Events | Key |
|---|---|---|
| `identity.events` | `UserRegistered`, `UserProfileUpdated`, `UserRoleChanged` | `user_id` |
| `course.events` | `CoursePublished`, `CoursePublishFailed`, `CourseArchived` | `course_id` |
| `enrollment.events` | `StudentEnrolled`, `StudentWithdrawn` | `course_id` |
| `progress.events` | `LessonCompleted`, `CourseCompleted`, `CertificateIssued` | `enrollment_id` |

**Status (2026-11-29):** 11 events are emitted and have a Protobuf message and a registry subject (`libs/events`, `events.Types()`). `UserProfileUpdated` is emitted but was not in the original list: the instructor and recipient mirrors needed name changes. `LessonCompleted`, `CertificateIssued` and `CoursePublishFailed` were missing until the E2E run found them (DR-026).

The four topics and one `retry.<consumer>` topic per consumer are created by `kafka-init` in compose and by `topics.Ensure` (`libs/kafka/topics`; a test keeps the two lists equal), with 3 partitions and replication factor 1, a single-broker development setting. The partition count is a placeholder (§20 D5).

Partitioning by aggregate ID guarantees ordering **per aggregate**. No global ordering is assumed anywhere in the design — consumers must tolerate seeing events for different courses out of relative order.

`enrollment.events` is keyed on `course_id` rather than `student_id` so that all enrollment activity for one course lands on one partition, which keeps per-course counter updates ordered.

**Consumers.** Each consumer is its own Kafka consumer group (group id = consumer name) with a retry topic `retry.<consumer-name>`, and runs in the worker of the service that owns the effect (ADR-0033). Status as of 2026-11-29:

| Consumer | Runs in | Subscribes | Does |
|---|---|---|---|
| `analytics-aggregator` | `analytics-worker` | `identity.user_registered`, `identity.user_role_changed`, `course.course_published`, `course.publish_failed`, `enrollment.student_enrolled`, `enrollment.student_withdrawn`, `progress.course_completed` | Update the `analytics` mirrors and recompute the aggregate tables (§9.2) |
| `notification-dispatcher` | `notification-worker` | `identity.user_registered`, `identity.user_profile_updated`, `enrollment.student_enrolled`, `progress.course_completed`, `progress.certificate_issued`, `course.course_published`, `course.publish_failed` | Maintain the recipient and course-title mirrors, write delivery rows; a sweeper enqueues Asynq delivery tasks (§6.7) |
| `audit-archiver` | `audit-worker` | every event type, and its retry topic | Write MongoDB `events` and, for five types, `audit_log` |
| `enrollment-course-archival` | `course-worker` | `course.course_archived` only | Bulk-withdraw every active enrollment on the archived course, decrement `enrollment_count` |
| `certificate-issuer` | `course-worker` | `progress.course_completed` | Issue the certificate, write `progress.certificate_issued` |
| `course-instructor-mirror` | `course-worker` | `identity.user_registered`, `identity.user_profile_updated` | Keep the instructor display-name mirror in the `course` schema |

The search-index upsert and the course detail cache write are the `IndexSearch` and `WarmCache` activities of the publish workflow (ADR-0025, DR-018, §7.4), not Kafka consumers. Cross-service event order is not guaranteed, so a consumer must tolerate a dependency not having arrived yet: a consumer retries a failing record up to `KAFKA_CONSUMER_MAX_ATTEMPTS` (default 8) with backoff from 500 ms to 30 s, about a minute, or keeps a pending state (the notification service parks a delivery until its recipient arrives).

### 6.6 Idempotency

Every consumer, before acting, checks its own service's `processed_events` for `(consumer_name, event_id)` (`course`, `analytics` and `notification` each have one; the audit service dedups by event id in MongoDB). `libs/eventbus` runs the handler in a transaction that also writes the marker, and commits the Kafka offset after it. Where the consumer writes to PostgreSQL, the marker is written **in the same transaction as the effect**, which makes processing exactly-once from the consumer's perspective despite at-least-once delivery.

Where the effect is external (notification delivery), exactly-once is impossible and is not claimed. The mitigation is a delivery row with `UNIQUE (event_id, kind, recipient_id)` that makes a duplicate event, a replay or two replicas insert one delivery, plus a claim before sending; the accepted worst case is a rare duplicate email — the correct trade-off against never sending one. A replay through the retry topic is absorbed by `processed_events` (§6.9); where no marker exists (the audit archiver) the handler is idempotent by event id instead.

Counter updates are written as idempotent operations where possible (recompute from source) rather than blind increments, so a replayed event does not inflate a count.

### 6.7 Asynq and why the Kafka→Asynq hop exists

Asynq handles **job execution**, distinct from event distribution:

- Notification delivery (email) in `notification-worker`, on the `critical` queue
- Scheduled jobs, on the `low` queue, each run by the owning service's worker with its own Asynq queue namespace (`identity:`, `course:`, `analytics:`, `notification:`, so services sharing one Redis never consume each other's tasks): analytics reconciliation (`analytics-worker`); enrollment-counter reconciliation, stale-publish reconciliation, expired idempotency-key cleanup and pruning of `flow_results` and `processed_events` (`course-worker`); `flow_results` pruning (`identity-worker`); `processed_events` pruning (`analytics-worker`, `notification-worker`)
- Certificate generation (today certificates are issued in the `certificate-issuer` consumer, not an Asynq job)

The notification path is the one place a Kafka consumer hands off to a queue, and it needs justification because the hop otherwise looks redundant.

Delivery hits a third-party provider that can be slow, rate-limited, or down. Retrying inside a Kafka consumer means either blocking the partition — one stuck notification stalls every event behind it, including analytics and audit — or dropping to a dead-letter store and losing the retry. A task queue provides per-job exponential backoff without stalling the stream.

So `notification-dispatcher` (in `notification-worker`) records each notification as a row in `notification.deliveries` in the same transaction as its `processed_events` marker and commits the offset; a sweeper is the single path that enqueues Asynq delivery tasks for rows still `pending`, and a delivery task claims its row, sends through the SMTP provider and records `sent`, `failed` or a retry. Delivery reliability lives in the queue and the row, where per-item retry belongs. The provider is a local SMTP sink (Mailpit) by decision; there is no real mail provider (§20 D6).

**Everywhere else, consumers act directly.** The hop is not a pattern to apply by default.

Asynq queues are priority-weighted (the names are prefixed with the service namespace, for example `notification:critical`): `critical` : `default` : `low` at 6:3:1, with one bounded worker pool per queue (§10.2). Retry delays are exponential with jitter (`ASYNQ_BACKOFF_BASE` 2 s, `ASYNQ_BACKOFF_MAX` 10 min, `ASYNQ_MAX_RETRY` 5 by default).

### 6.8 Schema Registry and Protobuf

Protobuf with Confluent Schema Registry, `BACKWARD` compatibility. The registry holds 15 subjects: one envelope subject per topic and one per event payload. They are registered at deploy by `schema-init` (`libs/events/cmd/register-schemas`, which sets `BACKWARD`, checks compatibility and registers, and fails on an incompatible schema); services do not register schemas, and `eventbus.Prepare` fails at start-up if a subject is missing (called by `identity-worker`, `course-worker`, `analytics-worker` and `notification-worker`).

Two requirements force this. First, **multiple independent consumers of the same event**: `StudentEnrolled` is read by analytics, notifications, and audit. Without registry enforcement, a producer-side field rename breaks three consumers silently at runtime, discovered later as wrong dashboard numbers. The registry rejects the incompatible schema at publish time.

Second, **the archive is permanent**. Events are retained in MongoDB indefinitely for audit (A10). In several years those documents must still be interpretable, which requires the schema they were written against to be recorded and resolvable. A hand-rolled JSON envelope with a version integer gives a number and no way to resolve it.

`BACKWARD` compatibility means new consumers can read old events — exactly what replay and archive reading require. Adding optional fields is permitted; removing or renaming required fields is not.

Protobuf over Avro: better Go code generation ergonomics, smaller payloads, and native registry support. Generated code is committed to the repository so a contributor can build without running the toolchain.

**Not verified:** the bytes the publish step produces have not been read by an independent Confluent client (Java or Go); only this repository's own decoder round-trips every event (`libs/events/README.md`). Do that before relying on the format outside this repository.

### 6.9 Dead letter handling

A Kafka consumer that fails a record `KAFKA_CONSUMER_MAX_ATTEMPTS` times (default 8) parks it in `failed_events` in MongoDB, with one history entry per attempt, and advances its offset. Each worker parks its own exhausted events (`course-worker`, `analytics-worker`, `notification-worker` through their own sinks; the audit archiver through the audit service's; the orchestrator for an event it cannot publish); the audit service owns the collection (ADR-0034). With no MongoDB configured the event is logged in full and dropped (the documented gap).

**A poison message does not stall the stream, but a refused park does.** If the dead-letter sink refuses a record (MongoDB down, or the payload refused), `libs/eventbus` neither skips nor drops it: it holds the record, retries the sink with a doubling pause (200 ms up to 30 s), and the partition stalls behind it until the sink accepts or the consumer stops. The owner decided this on 2026-11-26: skipping would lose the event, and a stall is visible and recoverable (ADR-0031 amendment 2026-11-27). The stall is made visible, not prevented: `dead_letter_held_records{consumer}`, `dead_letter_park_failures_total{consumer}` and the alert `DeadLetterRecordHeld` (held for 5 minutes, severity page; the threshold is a placeholder). Unit tests cover the counters; a real MongoDB outage has not been exercised against a live Prometheus. The end-to-end scenarios did stop MongoDB (E13 and the adversarial set, per the acceptance matrix): enrollment kept answering 201, analytics and mail proceeded, only the audit archiver's lag grew, and the archive caught up when MongoDB returned.

The publish step's own give-up path (§6.3) parks through the same kind of sink in the orchestrator (only when `MONGO_URI` is set; without it the activity fails without retry and is counted as `event_publish_total{outcome="failed"}`).

Asynq jobs that exhaust their retries are archived by Asynq, logged at ERROR by the worker (`asynq task exhausted its retries and is archived`) and, when MongoDB is configured, parked in `failed_events` (consumer `job:<task type>`, event type `asynq.job_failed`, the task id as aggregate id, the task payload and the error; `asynqx.ExhaustedHandler`, `mongostore.JobParkInput`; ADR-0031 amendment of 2026-12-01). `audit-api` lists and shows such a record, but a replay refuses it with 422 `replay_refused`: it is a job, not an event, there is no retry topic, and the job runs again on its next schedule. Without `MONGO_URI` the job is only logged and archived, as before. A notification that cannot be sent ends as a `failed` row in `notification.deliveries`.

The parked events (and parked job records) feed the "Failed Events / Workflow Issues" metric (`analytics-api` reads the failed-event counts from the same MongoDB collection through `libs/mongostore`, a documented read-only exception to service independence, ADR-0034) and support replay by `event_id` through `audit-api` (admin role only, fail-closed token freshness, audit-logged with the admin's id). **Replay is republish, not re-invoke:** `audit-api` encodes the stored record and produces it to `retry.<consumer>`, and the consuming service's own consumer group handles it through its normal idempotent path; it is produce first, mark replayed second, so a failure in between leaves the record parked and a second replay is absorbed by `processed_events`. A record that cannot be decoded, has an unknown event type or names an unknown consumer is refused and stays parked. Alerting is on the *rate* of dead-lettering (`DeadLetterRateHigh`), not its existence — an occasional poison message is expected; a sustained rate is an incident.

---

## 7. Course lifecycle and the publishing workflow

### 7.1 State machine

States live on `course_versions`, not on `courses`:

```
draft ──publish──> publishing ──success──> ready ──(new version published)──> superseded
                        │
                        └──failure──> publish_failed ──retry──> publishing
```

All transitions pass through one guarded function that validates the source state. There is no bare `UPDATE course_versions SET state = ?` anywhere in the codebase. Illegal transitions must be unrepresentable, not merely unlikely.

### 7.2 Versioning: blue-green for content

The problem: an instructor updates an already-published course. Naively moving the course to `publishing` takes it offline while validation runs, breaking enrolled students mid-lesson.

The resolution:

- `courses.published_version_id` — what students see. Never changed except by an atomic swap.
- `courses.draft_version_id` — the version being edited.

Publishing operates entirely on the draft version. Only on full success does a single transaction swap `published_version_id`, mark the old version `superseded`, and clear `draft_version_id`. A failed publish leaves the live version untouched — the instructor sees an error; students see nothing.

This is blue-green deployment applied to content, and it is the mechanism that satisfies *"partial failures must not corrupt the publishing workflow"* (FR-2). Progress survives because it is keyed on `lesson_key` (§5.3.3).

**Built (2026-12-01):** `POST /courses/{id}/draft` creates the next draft of a published course (owner only, under the course row lock): it copies the live version's metadata, modules and lessons with the same `module_key` and `lesson_key`, leaves the live version untouched, and answers `201`; `409 draft_exists`, `409 course_archived` and `409 not_published` refuse the other states (`Service.CreateDraft`, DR-029). `PATCH /courses/{id}` and the module and lesson routes still answer `409 no_draft` while a course has no draft, which is why this call comes first. The end-to-end scenario E12 still creates its second draft through SQL; the route is proven by integration tests (`core/course/services/course/new_draft_integration_test.go`).

### 7.3 Why Temporal, and what it is used for

Publishing is a multi-step process with external side effects that must reach a terminal state, survive process death mid-sequence, retry individual steps independently, and fail without touching the live version. That is durable execution, and building it on a task queue means hand-rolling step state, retry bookkeeping and crash recovery.

Enrollment and the other event-producing writes are different: one short transaction, no external calls, atomic by construction. They use Temporal for a different reason, not for orchestration: to make *publishing their event* reliable without an outbox. The write is the first step of a workflow and the publish is its last (§6.2); Temporal's retries replace the relay, and the workflow id plus the `flow_results` table make the first step safe to repeat. The price is that Temporal is in the write path (§6.2 states the costs), and the earlier argument that wrapping a short transaction in a workflow "adds latency and machinery for no guarantee gained" is now a trade-off, not a verdict: the guarantee gained is an event that cannot be lost without the outbox table and relay.

Flows that have no workflow of their own are unchanged: reads, login, refresh and password reset, course authoring (create, modules, lessons, drafts, upload URLs), consumer effects, Asynq jobs and the admin replay. They write to one database and emit no event, so there is nothing for a workflow to make reliable.

### 7.4 Activity graph

```
                    ┌─> VerifyAssets ───┐
ValidateMetadata ───┤                   ├──> BuildOutline ──┬─> IndexSearch ──┐
                    └─> ComputeMetadata ┘                   └─> WarmCache ────┴─> PromoteAndPublish

                 any unrecoverable failure ──> (cancel and wait for the sibling) ──> MarkPublishFailed ──> CleanupFailedPublish
```

The activity names are the wire contract in `libs/contracts/publishflow/contract.go` (ADR-0035, moved by ADR-0036 and again, with the other flow packages, to `libs/contracts` by ADR-0039). The retry column is Temporal's `MaximumAttempts` (total tries, not retries) as set in `core/orchestrator/workflows/publish/workflow.go`; every activity has a 30 s `StartToCloseTimeout` and Temporal's default backoff. The values are provisional (§20 D1).

| Activity | Concurrent with | Attempts | Notes |
|---|---|---|---|
| `ValidateMetadata` | — | 1 | Deterministic; failure is the instructor's error, not transient |
| `VerifyAssets` | `ComputeMetadata` | 3 | Object-store `HeadObject` per asset, bounded to 8 concurrent |
| `ComputeMetadata` | `VerifyAssets` | 3 | Lesson count, total duration |
| `BuildOutline` | — | 3 | Constructs the cache document |
| `IndexSearch` | `WarmCache` | 5 | Upsert `course_search_index` |
| `WarmCache` | `IndexSearch` | 3 | Write the version-scoped Redis key |
| `PromoteAndPublish` | — | 5 | Transactional swap, search-index refresh and the description of `course.course_published` (returned to the workflow, which publishes it). **Must be last** |
| `MarkPublishFailed` | — | 5 | Failure path: version to `publish_failed`, bounded reason recorded and `course.publish_failed` described and returned for the workflow to publish, in one transaction and only if the version was not already failed |
| `CleanupFailedPublish` | — | 5 | Failure path, after `MarkPublishFailed` (and after the stale-claim release): removes the failed version's search-index row and its cache key; only while the version is `publish_failed`; idempotent and best-effort |

When one activity of a parallel pair fails, the other is cancelled and the workflow waits for it to end before the failure is recorded, so a cancelled `IndexSearch` or `WarmCache` can never write after the cleanup has run (§10.1). `PromoteAndPublish` being last and atomic is what makes the whole workflow safe. Every preceding activity operates on the draft version or on derived stores; nothing a student can observe changes until that final transaction commits. Its idempotency guard runs inside the transaction after taking the course row lock, so two overlapping executions promote and emit once.

Activities must be idempotent, because Temporal guarantees at-least-once activity execution. Each is written as an upsert or guarded transition.

On unrecoverable failure: mark the version `publish_failed`, record the error, emit `CoursePublishFailed` (the notification service mails the instructor). No compensation of the live version is needed, because none of the earlier activities touched it. What a failed attempt did write, the version's search-index row and its cache key, was invisible (search joins on the promoted version and nothing reads a version's cache key before it is promoted); a final best-effort `CleanupFailedPublish` activity removes both, so a failed publish leaves nothing behind. It acts only on a version that is still `publish_failed`, never on the promoted one, and never changes the publish outcome. A publish whose process died between claiming the version and starting (or finishing) the workflow is released to `publish_failed` by a scheduled reconciliation job in `course-worker` that asks Temporal about stale claims (grace one minute; the 15 minute claim lease is the backstop).

### 7.5 API contract

`POST /courses/{id}/publish` starts the workflow and returns `202 Accepted` with the workflow ID. The client polls `GET /courses/{id}/publish-status`. Publishing takes seconds; holding an HTTP connection open for it would be a poor contract and a resource leak under load.

The workflow ID is deterministic — `publish-{course_id}-{version_number}`. The draft version is **claimed before the workflow starts**: one conditional `UPDATE` moves it to `publishing` (ADR-0028), so a duplicate publish request while one is running gets `409 publish_in_progress` rather than attaching to the running workflow, and the workflow's own `publish_failed`/`ready` writes can never be overwritten by a late `publishing` write. If the workflow cannot be started the claim is released; a claim older than 15 minutes is treated as abandoned and may be reclaimed. This complements the database constraint in §5.3.2.

### 7.6 Where the workflows and the activities run (ADR-0036, ADR-0039)

The workflows run in the orchestrator (`orchestrator-worker`, ADR-0039); its activities are HTTP calls to steps the owning service exposes, so the orchestrator holds no database access and each service stays the only writer of its data:

- **`orchestrator-worker`** (`core/orchestrator`) runs four Temporal workers and has no database access. The identity-flow worker (`TEMPORAL_IDENTITY_TASK_QUEUE`, default `identity-flows`) and the course-flow worker (`TEMPORAL_COURSE_TASK_QUEUE`, default `course-flows`) run the flows of `libs/contracts/identityflow` and `libs/contracts/courseflow`; the publish-flow worker (`TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, default `publish-flows`) runs `PublishCourseWorkflow` and `ReleaseStalePublishWorkflow` (`libs/contracts/publishflow`); the publish worker (`TEMPORAL_PUBLISH_TASK_QUEUE`, default `publish-events`, its own concurrency cap) runs only the `PublishEvent` activity, so a Kafka outage cannot take the slots of the database steps. Every flow queue also registers the detached `PublishEventWorkflow`. The workflows call every activity **by name**; each activity calls the matching step on the internal listener of `course-api` (`:8191`, `core/course/handlers/internalapi/internal_api.go`) or `identity-api` (`:8190`, `core/identity/internalapi/internal_api.go`) over HTTP/JSON with a signed service token (`libs/internalapi`, `INTERNAL_API_SIGNING_KEY`) and the activity's identity in headers; the listeners are never published to the host. The step runs the service method in one transaction (the service owns the data, the object store, the search index and the cache).
- **`course-api`** starts the workflow by name on its queue and serves the internal API on a separate listener. Failure handling (`publish_failed` with a bounded generic reason, stale-publish reconciliation) stays in the course service.
- **`publishflow/contract.go`** (and `courseflow/contract.go` for the other course workflows) holds the workflow names, the task queue name, the activity names and the DTOs. It is wire format (Temporal history stores the names and JSON field names), pinned by tests; a test requires the activities the workflow schedules to equal the contract's list.
- The workflow packages import no database or service code, only the Temporal SDK, `uuid`, the standard library and `libs/eventflow`. Since ADR-0036 this is a package boundary inside one process, not a deployment boundary, and `imports_test.go` in `publishflow` and `courseflow` fails if their direct imports grow a service or data-access package.
- A Temporal outage degrades `course-worker`'s, `identity-worker`'s and the orchestrator's readiness (the `temporal` check, non-fatal) instead of crashing them; the consumers and jobs keep running. The `workflow_*` metrics come from `orchestrator-worker`. `course-api`, `identity-api`, the certificate-issuer consumer, the reconciler and the pending-user sweeper start the flows by name; with Temporal unreachable those routes answer 503. The combined workflow-and-activities path is proven by the container end-to-end tests (E01, E12).
---

## 8. Enrollment, progress, and certificates

### 8.1 Enrollment path

Asynchronous from the caller's point of view (ADR-0038): `course-api` does the cheap checks from its own schema, starts `EnrollWorkflow` without waiting and answers `202` with the enrollment id; the workflow's first step is one transaction. The client reads the outcome from `GET /enrollments/{id}`: `pending`, then `active`, or `rejected` with the refusal's code (`course_full`, `prerequisite_not_met`), or `failed`. Before the row exists the status comes from Temporal (the run `enroll-<id>`, whose memo names the student, so an id is never confirmed to anyone else).

```
In the API (course-api):
1. Authenticate; extract user; the role must be student (instructors and admins: 403 forbidden)
2. Idempotency-Key present? → check; replay the stored 202 (same enrollment id) if completed
3. Cheap checks from the API's own schema, without a lock: course exists (404), the caller is
   not its instructor (403 instructor_cannot_enroll), published and not archived (409
   course_not_published), not already actively enrolled (409 already_enrolled)
4. Generate the enrollment id; start EnrollWorkflow enroll-<enrollmentID> (memo: student, course);
   the start is bounded at 5 s and answers 503 when Temporal cannot be reached
5. Return 202 {id, course_id, status: pending} with Location: /api/v1/enrollments/{id}

In the workflow's first activity (a call to the course service's internal step), inside eventflow.Run (the result is stored in
flow_results with the change); these are authoritative:
6. BEGIN
7.   SELECT * FROM courses WHERE id = ? FOR UPDATE
7b.  Assert: the caller is not the course's instructor (403 instructor_cannot_enroll)
8.   Assert: published, not archived
9.   Assert: enrollment_count < enrollment_limit (if set)
10.  Assert: prerequisites satisfied
11.  INSERT enrollment (with the id the API chose)
12.  INSERT lesson_progress rows for the published version
13.  UPDATE courses SET enrollment_count = enrollment_count + 1
14.  take event_seq; INSERT flow_results (the enrollment and the StudentEnrolled event)
15. COMMIT; the workflow then hands StudentEnrolled to a detached publish
```

**Step 7 is the correctness linchpin.** Without the row lock, two students racing for the final seat both read `count = 49`, both pass step 9, and both insert. The limit is silently violated with no error anywhere. Alternatives considered: a `CHECK` constraint with atomic increment (works, but produces an opaque constraint violation rather than a meaningful error) and `SERIALIZABLE` isolation with retry (correct, but imposes retry handling on every transaction in the system). Row-level locking is the narrowest correct mechanism, and the lock is held for microseconds.

This behaviour is verified by an explicit concurrency test (§18.3), not by inspection.

Step 12 pre-creating progress rows is a deliberate trade: a few extra inserts at enrollment in exchange for progress reads that never need to handle a missing row, and a completion calculation that is a simple count rather than a comparison against the content tree.

Duplicate enrollment is caught by the partial unique index (§5.3.4) and mapped to `409 Conflict`.

### 8.2 Withdrawal

Status change to `withdrawn`, never a delete. Enrollment history is required (FR-1), and deletion would destroy the analytics and audit record. Seat count decrements; the partial unique index permits later re-enrollment.

`DELETE /enrollments/{id}` answers `202 Accepted` (ADR-0038): `course-api` checks from its own schema that the enrollment exists and is the caller's (404, 403) and starts `WithdrawWorkflow` without waiting; the client reads `GET /enrollments/{id}` until the status is `withdrawn`. An enrollment that is already withdrawn or completed has nothing to withdraw, and the call is accepted without starting anything. The transaction below runs in the workflow's first step, which re-checks ownership and status under the course row lock.

Withdrawal locks the course row first, exactly like enrollment (§8.1 step 7), even though a single `UPDATE courses SET enrollment_count = enrollment_count - 1` would be safe on its own from a lost-update standpoint — a bare `UPDATE` still takes a row-level lock implicitly, just later and less visibly than an explicit `SELECT … FOR UPDATE`. The explicit lock is taken anyway, for the reason in §8.5: the safety of "which lock, in which order" has to be a rule every transaction visibly follows, not a fact that happens to be true today because of how each transaction is currently written.

```
1. BEGIN
2.   SELECT * FROM courses WHERE id = ? FOR UPDATE
3.   UPDATE enrollments SET status='withdrawn', withdrawn_at=now() WHERE id = ? AND student_id = ?
4.   UPDATE courses SET enrollment_count = enrollment_count - 1 WHERE id = ?
5.   take event_seq; INSERT flow_results (StudentWithdrawn, only if a row changed)
6. COMMIT   (inside WithdrawWorkflow; the event is published afterwards)
```

### 8.3 Progress and completion

`PUT /enrollments/{id}/lessons/{lesson_key}/complete` is idempotent by construction — setting `completed_at` on an already-completed lesson is a no-op returning the same state. It answers `202 Accepted` (ADR-0038): `course-api` checks from its own schema that the enrollment exists, is the caller's and can still progress, and that the lesson belongs to the published version (404, 403, 409 `enrollment_not_active`, 404 `lesson_not_found`), starts `CompleteLessonWorkflow` without waiting, and the client reads `GET /enrollments/{id}/progress` (the `Location`) for the lesson's `completed_at`, and the enrollment for `completed`. A repeat for a completed enrollment is accepted and starts nothing.

Completion is evaluated in the same transaction: if every lesson in the current published version is complete, the enrollment transitions to `completed`, `completed_at` is set, and `CourseCompleted` is returned with `LessonCompleted` for the workflow to publish (`CompleteLessonWorkflow`).

Because students track the latest published version (A5), a republication adding lessons can move a completed student back to incomplete. This is correct behaviour for a learning platform — the course genuinely has new material — but it is a visible consequence worth stating. An already-issued certificate is never revoked (§8.4).

### 8.4 Certificates

Issued asynchronously by the `certificate-issuer` consumer in `course-worker`, triggered by `CourseCompleted`; `IssueCertificateWorkflow`, started by the consumer with an id taken from the incoming event, inserts the certificate and returns `progress.certificate_issued` for the workflow to publish (before ADR-0037 it was written in the same transaction). The `UNIQUE` constraint on `enrollment_id` makes duplicate issuance impossible even under event replay. A certificate issued before `CertificateIssued` existed has no event (DR-026).

A certificate is a record with a verification code, not a rendered document (A3). `GET /certificates/verify/{code}` is public and unauthenticated so third parties can verify — returning course title, student name, and issue date, and nothing else.

Certificates are immutable and never revoked, including when the course is later updated or archived. They attest that a student completed the course as it existed at that time, which is why the title and name are snapshotted.

### 8.5 Lock ordering discipline

ADR-0012 states the row lock on `courses` is "always locked first" without enumerating every transaction that must honour that. Made explicit here, because an ordering rule that isn't checked against every transaction that touches the same rows is an assumption wearing the clothes of a rule.

**The rule:** any transaction that takes a lock on a `courses` row and also writes `enrollments` or `lesson_progress` rows in the same transaction must acquire the `courses` lock first, before touching either of the other two tables.

**Every transaction audited against it:**

| Transaction | Touches `courses`? | Touches `enrollments`/`lesson_progress`? | Order |
|---|---|---|---|
| Enroll (§8.1 steps 6 to 15; the database step of `EnrollWorkflow`) | Yes — `FOR UPDATE` | Yes | `courses` first (by construction) |
| Withdraw (§8.2) | Yes — `FOR UPDATE` | Yes | `courses` first (by construction, as of this revision) |
| Mark lesson complete / course completion (§8.3) | No | Yes only | No conflict — never locks `courses` |
| Publish / `PromoteAndPublish` (§7.4) | Yes — `FOR UPDATE`, swaps `published_version_id` | No | No conflict — never touches `enrollments` |
| Archive-driven withdrawal, `enrollment-course-archival` consumer (§6.5) | Yes — `FOR UPDATE` | Yes | `courses` first (by construction, `lockCourseForEnrollment`) |
| Enrollment-counter reconciliation, `course-worker` job (§9.2) | Yes — `FOR UPDATE`, one course per transaction | Reads `enrollments` | `courses` first |
| Admin enrollment override (deferred, not yet designed) | Would touch both | Would touch both | **Must** follow this rule when designed; flagged here so it isn't missed |

Two transactions that never lock the same *pair* of tables cannot deadlock on this axis regardless of order (completion and publish, above). The rule only binds transactions that touch both, which today is enroll, withdraw, archive-driven withdrawal and the counter reconciliation — all locking in the same order. This table is the thing to update, not just the prose rule, whenever a new transaction is added that touches `courses` alongside `enrollments` or `lesson_progress`.

---

## 9. Analytics

### 9.1 Metric implementation

Served by `analytics-api` (`GET /analytics/platform`, `/analytics/courses/{id}`, `/analytics/courses/{id}/daily-enrollments`, `/analytics/popular-courses`, `/analytics/issues`). The nine metrics of FR-5 all have a source (DR-021, DR-024, DR-026).

| Metric (FR-5) | Source | Freshness |
|---|---|---|
| Total students | `platform_snapshot` | Per event; the reconciler repairs drift every 60 s |
| Total instructors | `platform_snapshot` | As above |
| Total courses published | `platform_snapshot` | As above |
| New enrollments over time | `daily_enrollments` | Per event (incremented); rebuilt by the reconciler |
| Course completion rate | `course_stats` | Per event |
| Average time to complete | `course_stats.avg_completion_s` | Per event |
| Most popular courses | Redis sorted set `analytics:popular_courses`, rebuilt from Postgres by the reconciler; Postgres fallback | Up to one reconciler interval (about 60 s) when Redis answers |
| Average courses per student | `platform_snapshot` | Per event; reconciled every 60 s |
| Failed events / workflow issues | MongoDB `failed_events` (failed events) and `workflow_issue_stats` (publish failures, fed by `course.publish_failed`) | Near-real-time; the route answers 503 while MongoDB is unreachable, never zeros. Publish failures before the event existed are not counted |

Per-course routes are authorised by ownership: admins any course, an instructor only a course whose recorded owner they are (`course_mirror.instructor_id`, filled by `course.course_published`), a student only a course they are enrolled in. The reads of an instructor's own course analytics do not check token freshness (accepted limitation, §11.2).

### 9.2 Two update paths

**Event-driven** — the `analytics-aggregator` consumer updates the mirrors as events arrive and **recomputes** the affected aggregate (`platform_snapshot`, a course's `course_stats`) from them on every relevant event, taking the aggregate's row lock first; only `daily_enrollments` is incremented, because "an enrollment happened on this day" is an immutable fact. The idempotency marker is written in the same transaction, so replay does not double-count. Recomputing from source rather than keeping running counters means a bug cannot leave a counter permanently wrong.

**Scheduled reconciliation** — an Asynq periodic job (`analytics-worker`, `JOBS_ANALYTICS_RECONCILE_INTERVAL`, default 60 s) recomputes `platform_snapshot`, every `course_stats` row and the `daily_enrollments` buckets from the mirrors and rebuilds the popularity sorted set. It exists because even a recompute-on-event path can be left wrong by a missed event, a manual correction or a bug in a handler, and the reconciler makes that drift self-healing. It is the practical expression of the rebuildability rule in §3.2. A transaction-scoped advisory lock makes two overlapping runs serialise, and the lock order against the handlers is fixed (`course_stats` row, then `platform_snapshot` row). The reconciler repairs from the mirrors; a mirror that lacks an event (for example a course published before `instructor_id` existed in the event) is not repaired by it.

The enrollment counter on `courses` has its own hourly reconciliation in `course-worker` (§8.5, `JOBS_ENROLLMENT_COUNT_INTERVAL`).

### 9.3 Analytics stay in PostgreSQL

MongoDB owns the archive, not the aggregates. The metrics are small, structured, relational, and queried by fixed dashboards. PostgreSQL serves them with ordinary indexed queries and — critically — can recompute them from source tables in the same database, which is what makes reconciliation possible. Aggregates in MongoDB would make every reconciliation a cross-store operation for no gain.

"Source tables" means `core/analytics/analytics`'s own mirror tables (§5.3.6), not `course.courses`/`course.enrollments`/`identity.users` directly — schema-per-service (ADR-0024) means analytics' recompute reads only ever leave the `analytics` schema. The mirrors are themselves kept current by the event-driven path above; this doesn't change what reconciliation recomputes from, only where that data now lives.

---

## 10. Concurrency model

Go's concurrency primitives are applied where the workload demands them. Concurrency introduced to demonstrate a primitive is a defect: it adds failure modes without adding value, and it is more visible to a reviewer than its absence.

### 10.1 Parallel publishing activities

The fan-out stages of the publish graph run concurrently as Temporal activity futures inside `PublishCourseWorkflow` (`VerifyAssets` with `ComputeMetadata`, then `IndexSearch` with `WarmCache`): the workflow starts both futures, and the first failure of either fails the publish: the other is cancelled and the workflow waits for it to end before it records the failure and runs the cleanup (`WaitForCancellation`), so a cancelled step can never write after the cleanup. Activities are cancelled at their next heartbeat and these do not heartbeat, so a sibling already running ends when it finishes (at most its 30 s `StartToCloseTimeout`); one that has not started is cancelled at once. Temporal's workflow code must be deterministic, so goroutines and `errgroup` are not used there.

Within the `VerifyAssets` activity, per-asset object-store checks run through `errgroup.WithContext`, which propagates the first error and cancels siblings, bounded by `g.SetLimit(8)` (`core/course/services/course/assets.go`):

```go
g, gctx := errgroup.WithContext(ctx)
g.SetLimit(verifyAssetConcurrency) // 8
for key, lesson := range refs {
    g.Go(func() error { return s.verifyAsset(gctx, key, lesson) })
}
if err := g.Wait(); err != nil { return err }
```

Unbounded fan-out over an unbounded asset list is the failure mode the limit prevents. `errgroup` is preferred to raw `sync.WaitGroup` because a `WaitGroup` alone loses errors and does not cancel siblings, which is the whole point here.

### 10.2 Worker pools

Fixed-size pools. Each worker process sizes its own pools (`ASYNQ_*`, `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, `KAFKA_CONSUMER_MAX_IN_FLIGHT`) against its own service's connection pool:

| Pool | Default size | Where | Bounded by |
|---|---|---|---|
| Asynq `critical` | 10 (`ASYNQ_CRITICAL_CONCURRENCY`) | `identity-worker`, `analytics-worker`, `notification-worker` (notification delivery runs here) | Provider rate limits |
| Asynq `default` | 5 (`ASYNQ_DEFAULT_CONCURRENCY`) | the same three workers | — |
| Asynq `low` | 3 (`ASYNQ_LOW_CONCURRENCY`) | the same three workers, and `course-worker`, which runs only this pool (scheduled jobs) | Database connection budget |
| Kafka consumers | One goroutine per assigned partition, in order; at most `KAFKA_CONSUMER_MAX_IN_FLIGHT` (default 4 in the binaries; `libs/kafka`'s own library default is 10, see its README) handlers at once per consumer group | every worker with a consumer | Partition count, in-flight cap |
| Temporal activities | `TEMPORAL_MAX_CONCURRENT_ACTIVITIES` (default 16), one activity slot each: a database step holds a connection of the owning service (a call to its internal API), a publish step a Kafka produce on its own queue and pool (`TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES`) | `identity-worker`, `orchestrator-worker` | Postgres connections and the Kafka producer. The default stays below `POSTGRES_MAX_OPEN_CONNS` (default 20) by convention; it is **not** checked at startup. It also bounds the burst when a backlog of publishes retries at once after an outage |

Pool sizes are bounded by the **database connection pool**, not by CPU. Total concurrent workers across all pools must stay below `MaxOpenConns`, or workers block waiting for connections and queue depth grows while CPU sits idle — a failure that looks like a Postgres problem and is not. No pool's share of that rule is checked at startup; the pools are sized by convention (§20 D4).

Every pool drains on `SIGTERM`: stop accepting new jobs, wait for in-flight work with a timeout (`ASYNQ_SHUTDOWN_TIMEOUT`, `KAFKA_CONSUMER_SHUTDOWN_TIMEOUT`, 30 s by default), then exit. A killed in-flight job is safe (at-least-once plus idempotency) but wasteful, and abrupt exit during a rolling restart produces a burst of avoidable retries.

### 10.3 Shared state

| State | Primitive | Rationale |
|---|---|---|
| Enrollment seat count | PostgreSQL row lock (`SELECT … FOR UPDATE`, §8.1) | Shared across replicas — a process-local mutex would be wrong, not merely slower |
| Read-heavy, write-rare process state (the Kafka producer handle in `libs/kafka`, the observability settings in `libs/temporal`, the connected-client state in `course-worker`) | `sync.RWMutex` | Many readers, rare writes (DR-016) |
| Consumer and pool counters | `sync/atomic` | Single machine word, no critical section |
| Rate limiter state, token-version cache | Redis | Must be shared across replicas |

**The most common error available here is guarding shared state with a `sync.Mutex` in a horizontally scaled service.** It compiles, passes the race detector, and is wrong: each replica guards its own copy. Anything shared *between replicas* lives in Redis or PostgreSQL. `sync` primitives guard *process-local* state only. This distinction is worth stating explicitly because the brief lists the primitives without saying where they apply.

### 10.4 Channels and pipelines

Channels are used where bounded capacity or a one-shot signal is the point, not as a substitute for a function call.

| Use | Pattern | Why a channel |
|---|---|---|
| Kafka handler concurrency | Buffered channel as a semaphore (`libs/kafka`, `MaxInFlight`) | Bounded capacity *is* the limit on concurrent handlers |
| argon2 concurrency | Buffered channel as a semaphore (`libs/auth` `ArgonGate`) | Peak memory is slots x `ARGON2_MEMORY_KIB`, however many logins arrive; a caller that cannot get a slot in time gets a 503 |
| Shutdown coordination | `done` / `stop` channels closed once, observed by all workers | Broadcast cancellation with no shared mutable state |
| Server error reporting | One-slot error channel per HTTP server (`libs/runtime`, the API `wire.go` files) | Hand the serve error to the supervising goroutine |

Temporal activity workers have no job channel of ours: the worker's concurrency cap (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`) bounds what runs at once and Temporal holds everything else in its task queue, so nothing queues in this process's memory. **Not built:** a multi-stage channel pipeline with fan-out and fan-in at independent rates; asset verification uses an `errgroup` (§10.1), and the analytics path recomputes under row locks rather than fanning partition workers into a single writer.

Two rules that prevent the common defects: **the sender closes the channel, never the receiver** (closing from the receive side panics a concurrent sender), and **every receive is paired with a `select` on `ctx.Done()`** so a stalled consumer cannot block a worker forever. The second is what turns a potential deadlock into a timeout.

### 10.5 Context propagation

Every request creates a context with a server timeout. It flows into every service call, repository call, and HTTP client. Every `SELECT`, every job, every consumer handler takes a context.

Without this, a slow query holds a database connection after the client has disconnected. Under load, that exhausts the pool and converts a slow endpoint into total unavailability — the most common cascading failure in Go services.

Contexts carry `trace_id`, `request_id`, and authenticated user via typed keys. They carry nothing else; a context is not a parameter bag.

### 10.6 Leak prevention

- `go test -race` on every CI run
- `goleak` in the tests of the packages that start goroutines (`libs/kafka`, `libs/eventing`, `libs/asynqx`, `libs/auth`'s argon gate, `libs/mongostore`, `libs/telemetry`, course resource tests)
- Every goroutine has a defined exit path — a closed channel, a cancelled context, or a bounded loop
- No goroutine outlives the request or job that created it, unless it is a named long-lived worker started at boot

---

## 11. Security

### 11.1 Threat model

In scope: credential theft, token replay, privilege escalation, horizontal access (student reading another student's data), mass assignment, injection, enumeration, unauthorised asset access, credential-stuffing.

Out of scope: DDoS, physical and network security, insider threat, supply-chain attacks.

CSRF is addressed by construction rather than by a dedicated control — see §11.9 for why, and for the condition that would change that.

### 11.2 Authentication

| Option | Assessment |
|---|---|
| **JWT access (15 min) + rotating refresh (7 d)** | **Chosen.** Access verified by signature — no datastore round trip per request. Refresh stored hashed and revocable |
| Redis sessions | Simpler revocation, but a Redis round trip on every authenticated request, making read availability dependent on Redis |
| External IdP | Correct in production; an additional container and identity is not the problem being solved here |

Passwords: **argon2id** (`golang.org/x/crypto/argon2`), 64 MB memory, 3 iterations, parallelism 2. Chosen over bcrypt, which truncates input at 72 bytes and is no longer the OWASP first recommendation. Parameters are configurable, because appropriate cost changes over time.

Refresh rotation with reuse detection: each refresh issues a new token and marks the old `replaced_by`. Presenting an already-replaced token indicates theft, and the entire `family_id` is revoked immediately.

JWT validation explicitly asserts the signing method. Accepting the `alg` header without checking permits the `alg: none` attack; the library's default must not be trusted to reject it.

Access tokens are not revocable within their 15-minute lifetime in general. This is the accepted cost of statelessness for ordinary traffic, documented rather than hidden. Reversal trigger: a requirement for immediate global revocation.

**Exception — privilege-sensitive routes.** The general acceptance above does not extend to routes where a stale token is actively dangerous: admin actions, role changes, account suspension. Those routes carry an additional, narrow check — the token's `tv` (token version) claim against `users.token_version`, cached in Redis and incremented on every role/status change — so a demoted or suspended user cannot continue exercising elevated access for the remainder of their token's lifetime. This is a single Redis lookup on a small, named set of routes, not a general per-request check; it does not reintroduce the Redis round trip Option A was chosen to avoid everywhere else. Full design: ADR-0015 addendum.

**Token-version cache misses (`libs/auth/README.md`).** The `user:tv:<id>` key lives in Redis, which can be flushed, so what a missing key means depends on who is protected and on whether the service has a durable source: on course-api's instructor writes a miss reads as version 1 (a flush must not lock every instructor out of authoring); on identity's own `/me` and admin routes the version is read from `users.token_version` and written back; on the admin routes of `audit-api` and on `GET /analytics/issues` a miss is refused with `401 token_stale`, because those services cannot read identity's tables (ADR-0033: the Postgres roles enforce it) and an admin token wrongly accepted exposes operator data. Redis being unreachable (not a miss) answers 503 for all three. `identity-worker`'s re-seeder (15 s tick) rewrites every version above 1 after a flush, so an admin at version 1 stays refused on the strict routes until the key is written by a login, a refresh or an identity `/me` or admin call.

**Accepted limitation (owner decision 2026-11-26; findings S-07, S-09).** Two consequences of that narrow scope are accepted and documented rather than fixed. (1) A suspended instructor's already-issued access token cannot write (course-api's instructor writes check freshness), except in a window of up to about 15 s after a Redis flush, before identity's token-version re-seeder rewrites the versions: a missing key reads as version 1. (2) The same token can still read the analytics of the instructor's own courses until it expires (at most 15 minutes), because analytics-api checks freshness only on its admin route. See `libs/auth/README.md` and `docs/plans/week-3-findings-security.md`.

### 11.3 Login hardening

Rate limiting per IP and per account, via GCRA (ADR-0020) rather than a fixed-window counter — a fixed window allows roughly double the intended rate for traffic straddling a window boundary, which matters specifically here because this limiter is the credential-stuffing mitigation. Failed-login responses are identical for unknown email and wrong password, and the argon2id comparison runs against a dummy hash for unknown accounts so response timing does not reveal account existence.

### 11.4 Authorisation

Three layers. Conflating the first two is the common failure; the third is a narrow addition, not a fallback for the other two:

**Role checks in middleware** — `RequireRole("instructor")` on `POST /courses`. Coarse, route-level.

**Ownership checks in services** — this instructor owns *this* course; this student owns *this* enrollment. Middleware cannot perform these: at middleware time the resource has not been loaded.

**Freshness checks on privilege-sensitive routes** — `RequireFreshPrivilege` and its two variants (`WithSource` on identity, `Strict` on `audit-api` and the analytics issues route), applied only to admin routes and routes that mutate another user's role or access, plus course-api's instructor writes. Verifies the token's `tv` claim against the current `users.token_version` (Redis-cached) so a just-demoted or just-suspended user's still-valid access token stops working on these specific routes immediately, rather than at its natural 15-minute expiry (§11.2 addendum, ADR-0015). It answers a different question from the two layers above — not "is this role allowed" or "does this user own this resource," but "is this token's claim of privilege still current" — and is skipped entirely on the large majority of routes that don't need it.

Ownership is verified in the service layer, never inferred from a client-supplied ID. `GET /enrollments/{id}` loads the enrollment and compares `student_id` against the authenticated user; it does not trust that the client would only request their own. A missing check here is the classic IDOR vulnerability, and every resource-scoped handler is reviewed for it.

Admin actions on other users' resources are permitted and written to `audit_log` with the actor recorded.

### 11.5 Input handling

Request DTOs are explicit structs with validation tags. **ORM models are never bound to requests and never returned in responses.** Binding to a model permits mass assignment — a student setting `role: admin` in a profile update. Returning a model leaks whatever field is added next, `password_hash` included. Separate types in, separate types out, mapped explicitly.

All queries are parameterised. Raw SQL (§5.9) uses bound parameters exclusively; string-concatenated SQL is prohibited and greppable in review.

JSONB lesson content is size-capped at the API boundary and again by check constraint.

Pagination limits are capped server-side. An uncapped `limit` parameter is a trivial denial-of-service.

### 11.6 Data exposure

Error responses carry a stable code and a safe message. Database errors, stack traces, and internal identifiers are logged with the trace ID and never returned.

UUIDv7 primary keys prevent enumeration of users, courses, and enrollments.

### 11.7 Asset security

Uploads use pre-signed S3 `PUT` URLs (`POST /assets/upload-url`, course-api), expiring in 15 minutes, constrained by content type and size and scoped to the course. The backend never proxies asset bytes, which keeps large uploads off the API's memory and connection budget entirely. `VerifyAssets` checks at publish time that each referenced object exists with an acceptable type and size.

**Not built:** downloads. The design called for pre-signed `GET` URLs issued only after verifying the requester has an active enrollment; no route issues them today. Assets are not publicly readable, and a student-facing download path remains to be added.

### 11.8 Secrets and transport

Configuration from environment variables, validated at startup with fail-fast. No secret has a default value — a missing JWT signing key must prevent boot, not silently fall back to a development constant. Secrets never enter logs, traces, or error messages. `env.example` documents required variables with placeholder values only; each service connects with its own Postgres DSN and role (§4.2).

**Temporal payloads are encrypted.** Everything Temporal stores about a flow (workflow and activity inputs and results, failure messages and stack traces) is encrypted with AES-256-GCM by a payload codec in `libs/temporal`, on every client and worker, so access to the Temporal database or UI shows ciphertext, not an email address or a name (ADR-0038). The key is `TEMPORAL_PAYLOAD_KEY` (base64 of 32 random bytes, `openssl rand -base64 32`), required by every binary that connects to Temporal; `TEMPORAL_PAYLOAD_KEY_ID` names it and is written into each payload so keys can rotate (the old key moves to `TEMPORAL_PAYLOAD_PREVIOUS_KEYS` and keeps decrypting). The published development placeholder is refused outside `APP_ENV=development`, like the JWT key. A payload written before the codec existed still decodes. Not protected: workflow ids, search attributes, memos, workflow and activity type names, and the call headers (the actor id). There is no codec server, so the Temporal UI shows ciphertext on purpose; a lost key makes the history of running workflows unreadable.

**Service-to-service calls are authenticated.** The orchestrator calls a service's internal API with a signed service token (`libs/internalapi`; key `INTERNAL_API_SIGNING_KEY`, a key id and previous keys for rotation, a short expiry and an audience). The internal listener is a separate port of `course-api` and `identity-api` that compose never publishes to the host, and every call has a timeout and a body limit. Only the orchestrator holds the key to call them, and no service calls another service's API (ADR-0039).

TLS terminates at the load balancer, outside this system's boundary. The API assumes it is not directly internet-facing and validates `X-Forwarded-For` only from trusted proxies.

### 11.9 CSRF and CORS

Stated explicitly, rather than left implicit: access and refresh tokens are transmitted **only** via the `Authorization: Bearer` header and the request body (login/refresh responses), never set as cookies. CSRF depends on a browser automatically attaching credentials (cookies) to a cross-site request; with no cookie in play, there is nothing for a forged cross-site request to ride on, so CSRF tokens are not required. **This is a property of the current client contract, not a general exemption** — if a future browser client moves to cookie-based token storage for XSS-mitigation reasons, CSRF protection (double-submit token or `SameSite=Strict`) becomes mandatory at that point, not optional.

CORS is deny-by-default: allowed origins are an explicit configured allowlist (empty in production until a real client origin is known), not `*`, and preflight responses only permit the methods and headers the API actually uses. An unconfigured origin is refused rather than silently allowed.

---

## 12. Observability

### 12.1 Principle

A request or background task must be diagnosable without reading application logs line by line. Given flows that cross HTTP, Temporal, Kafka, Asynq and the consumers, correlation is not a convenience — it is the only practical way to answer "what happened to this enrollment".

### 12.2 Distributed tracing

OpenTelemetry in every binary, exported over OTLP/HTTP to Jaeger (`OTEL_EXPORTER_OTLP_ENDPOINT`). Instrumented: HTTP handlers (route templates, probes excluded), database and Redis calls (hand-written spans, only under a request span, with no SQL values or Redis keys recorded), Kafka produce and consume, Asynq enqueue and process, and Temporal workflows and activities (the SDK's OpenTelemetry interceptor). **Not instrumented:** outbound HTTP and object-store calls, and the SMTP send has no span of its own (the delivery job's span covers it).

**Trace context propagates through the workflow and the event envelope.** The Temporal client and worker carry the request's trace through the SDK's OpenTelemetry interceptor, so the workflow and each activity are spans in the request's trace. The publish activity stamps the current W3C trace id and span id on the event envelope, produces under a child span and puts a `traceparent` in the Kafka record header; each consumer group starts a consume span from that header (falling back to the envelope's ids); the notification dispatcher stores the traceparent on the delivery row (`notification.deliveries.traceparent`) so the sweeper, which runs seconds later in a loop that is in no trace, enqueues the Asynq task under it, and the job continues it through the task header.

The result: a single Jaeger trace should span `POST /enrollments` → Temporal workflow and activities → publish → Kafka consume → analytics update → notification delivery row → enqueue → job. This is the highest-value observability decision in the document. Without it, an asynchronous pipeline is a set of disconnected fragments and every incident becomes archaeology. Scenario E02 of the end-to-end suite passed on 2026-12-10 on one development machine and encodes the workflow chain (HTTP, StartWorkflow, RunWorkflow, the Enroll activity and its INSERT, the detached publish workflow, Kafka produce, then the consumers); a trace of a publish request across the publish workflow was not checked separately.

Sampling is head-based and ratio-configurable (`OTEL_TRACES_SAMPLER_ARG`, default 1, that is 100%). **Errors are only partly always sampled:** the SDK cannot keep a whole trace because of a later error, so a failing span in an unsampled trace is exported alone, as a fragment without its siblings. Whole-trace capture would need tail sampling in a collector, which is not built (ADR-0032). Whether a request the HTTP side sampled out is still exported from the publish step onward, without its root, was not re-checked for the workflow path.

### 12.3 Metrics

Prometheus, scraped from `/metrics` on every binary's internal listener (`METRICS_HTTP_ADDR`, `:9100` in the containers; never the public API port; unauthenticated by design, so it relies on network placement). One scrape job per binary, with `service` and `binary` labels added by the scrape configuration. Dashboards and alert rules are provisioned as code in `observability/` (one Grafana dashboard of 13 panels, ten alert rules; every alert threshold is a placeholder). No Alertmanager is wired. The 15 metric families are defined once in `libs/telemetry`; a binary exports only the ones it feeds.

**RED on every endpoint** — `http_requests_total{route,method,status}` and `http_request_duration_seconds{route,method}`, labelled by route template (a test fails on unbounded label cardinality).

**Asynchronous health:**

| Metric | Why it matters |
|---|---|
| `event_publish_total{event_type,outcome}` | One count per attempt of the workflow step that publishes an event: `sent`, `retry` (Kafka unreachable; Temporal retries with no limit), `parked` (permanent failure stored for replay) or `failed` (permanent and not parked). A steady `retry` rate is the earliest signal that events are being delayed; unlimited retries hide an outage unless this is watched. Reported by `identity-worker` and `course-worker` |
| `kafka_consumer_lag{group,topic}` | Rising means a consumer cannot keep up |
| `event_processed_total{consumer,outcome}` | Outcomes `processed`, `duplicate`, `failed`, `dead_lettered` per consumer |
| `asynq_queue_depth{queue}`, `asynq_retry_count{queue}` | Provider trouble surfaces here first |
| `dead_letter_total{consumer}` | Alert on rate of change, not existence |
| `dead_letter_held_records{consumer}`, `dead_letter_park_failures_total{consumer}` | Non-zero held records mean a partition is stalled because the dead-letter store refused a record (§6.9) |
| `workflow_started_total`, `workflow_completed_total`, `workflow_rejected_total`, `workflow_failed_total` | Workflow health, fed by the Temporal workers of `orchestrator-worker`; a request the flow rejected (a 4xx) is `rejected`, only real failures are `failed` |
| `db_connections_in_use`, `db_connections_max` | Pool exhaustion precedes most cascading failures |

The ten alert rules are `DeadLetterRateHigh`, `DeadLetterRecordHeld`, `EventPublishRetrying` (retries for 10 minutes), `EventPublishFailed` (a permanent failure that could not be parked), `KafkaConsumerLagGrowing`, `AsynqRetryGrowth`, `WorkflowFailures`, `High5xxRatio`, `DBConnectionPoolNearlyExhausted` and `ScrapeTargetDown` (`observability/README.md` still says nine; it predates `DeadLetterRecordHeld`). **Not verified:** any alert firing (none was triggered), panels rendered in a browser, behaviour under load, and a real MongoDB outage against a live Prometheus (only unit tests and the end-to-end scenarios cover the held-record path). `dead_letter_total` has no series until an event is parked.

**Business metrics** (enrollments per minute, publishes per hour, completions per day) are **not built** as Prometheus series; the analytics endpoints (§9) serve the business numbers.

### 12.4 Logging

Structured JSON via `slog`. Every line carries `trace_id`, `request_id`, and where applicable `user_id`, `event_id`, `job_id`. Levels: `ERROR` requires action; `WARN` is degraded but handled; `INFO` marks state transitions; `DEBUG` is development only.

Logs are for detail after a trace has localised the problem — they are not the primary diagnostic tool and are not structured as though they were.

### 12.5 Health endpoints

Every binary serves `/health/live` and `/health/ready` on its internal listener (`libs/runtime`); the API binaries serve them on the public port too.

`/health/live` — process is running. No dependency checks. A dependency failure must not cause a restart loop.

`/health/ready` — runs its checks concurrently within 2 s. The fatal checks are the dependencies the binary cannot work without (Postgres and Redis for the binaries that have them; `audit-api` checks Redis; `audit-worker` also treats Kafka as fatal). A failing fatal check returns `503`, so a load balancer stops routing without killing the process. Kafka (`course-worker`, `orchestrator-worker`, `analytics-worker`, `notification-worker`, `audit-api`), MongoDB, Temporal (`course-worker`, `identity-worker`, `orchestrator-worker`), the orchestrator's reachability checks of the two internal APIs and SMTP are **non-fatal**: a failure returns `200` with status `degraded`, because the publish workflows retry through a Kafka outage (§6.2) and the other dependencies degrade a feature, not the process. Temporal is non-fatal for readiness in `course-worker`, `identity-worker` and the orchestrator, although routes that start workflows answer 503 while it is down (§13.4). A component that stops running is also shown as `degraded`. Before the components are launched it answers `503 starting`. The body names each check `ok` or `failed` and never the error text.

The distinction matters: conflating liveness and readiness means a brief Redis outage restarts every replica simultaneously, converting a degradation into an outage.

---

## 13. Non-functional requirements

### 13.1 Latency targets

Design targets for a single-instance Compose environment under moderate load. Not measured SLOs (A-load, §2.2).

| Operation | p95 | p99 |
|---|---|---|
| Authentication | 100 ms | 250 ms |
| Catalogue list (20 items) | 150 ms | 300 ms |
| Course detail (cached outline) | 150 ms | 300 ms |
| Search query | 200 ms | 400 ms |
| Enroll | 200 ms | 500 ms |
| Mark lesson complete | 100 ms | 250 ms |
| Publish (accept) | 100 ms | 200 ms |
| Publish (end to end) | 30 s | 60 s |

### 13.2 Rules that follow from the scale target

These are hard rules, each cheap now and expensive to retrofit.

**Keyset pagination, never offset.** `OFFSET 10000` makes Postgres scan and discard 10,000 rows. Keyset (`WHERE (created_at, id) < (?, ?) ORDER BY created_at DESC, id DESC LIMIT 20`) uses the index at constant cost regardless of depth. Offset pagination on the catalogue is the single most likely cause of a scale failure in a system of this shape.

**No N+1.** Listing 20 courses with instructor names is one query, not 21. Verified by a query-counting assertion in integration tests, not by inspection.

**Every filter and foreign key column indexed,** with composite indexes matching real query shapes: `enrollments(student_id, status)` for "my courses"; `enrollments(course_id)` for per-course enrollment queries.

**Connection pool sized against Postgres capacity.** The sum of `POSTGRES_MAX_OPEN_CONNS × replicas` over every binary must stay below `max_connections`, with headroom for migrations and operators; each service role also has a `CONNECTION LIMIT` set by `scripts/db-roles.sh`. Two replicas at 100 each against a default `max_connections` of 100 is an outage on the second deploy.

**Context deadline on every external call.** No unbounded wait, anywhere.

**Bounded concurrency everywhere.** Every goroutine is inside a worker pool or an `errgroup` with a limit.

**`TIMESTAMPTZ`, stored UTC.** "Average time to complete" is wrong forever if timestamps are naive.

**Response size bounded.** Pagination limits capped; no endpoint returns an unbounded collection.

### 13.3 Scalability

Stateless API replicas scale horizontally, per service. Workers scale independently, bounded by Kafka partition count (three per topic today) for consumers and unbounded for Asynq. Scale-out of a worker running the Temporal workflows is safe at the workflow level (Temporal hands each task to one worker; `eventflow.Run` makes a repeated database step harmless); multi-replica behaviour of the whole stack, and Temporal's own capacity under load, have not been measured.

Known ceiling: a single Postgres primary. Read replicas are the documented next step, deferred because replica lag introduces a consistency concern that is not worth taking on without measurement (A8).

### 13.4 Availability and degradation

| Dependency down | Effect |
|---|---|
| Redis | Course detail reads fall through to Postgres; the popularity route falls back to Postgres; rate limiting fails open, logged. `/health/ready` fails (503) on the binaries that treat Redis as fatal, and the freshness-checked routes answer 503 (identity admin routes, `audit-api`, `GET /analytics/issues`, course-api instructor writes) because the token-version check cannot be made. Queued Asynq work waits; notifications are delayed, not lost (§5.7) |
| Kafka | Writes continue: each event's publish workflow keeps retrying (no attempt limit, up to 30 s between tries) and the backlog is held in Temporal, then drains within about 30 s of recovery. Read models go stale, mail stops, the archive stops. Workers report `degraded`, not unready (`audit-worker` reports unready). `audit-api` replay answers 503. **No data loss** by design; `event_publish_total{outcome="retry"}` and the `EventPublishRetrying` alert show it. End-to-end scenario E05 (Kafka stopped and restarted), rewritten for the workflow design, passed on 2026-12-10 on one development machine (not CI). How much backlog Temporal's database can hold has not been measured |
| Temporal | **Every write that produces an event is unavailable** (ADR-0037): profile and role changes, enrollment, withdrawal, lesson completion, archive and publish answer 503 within about 5 s and commit nothing (starting the workflow is bounded, and the database change is the workflow's first step); registration answers 503 with its pending user saved, and the sweeper activates it after recovery. Workflows already running resume when Temporal returns. The stale-publish reconciliation cannot ask Temporal while it is down, so a version already claimed waits for the 15 minute claim lease; `course-worker`, `identity-worker` and the orchestrator report `degraded`. Reads, login and refresh, authoring and the consumers are unaffected. This is the largest availability cost of the design: before ADR-0037 only publishing needed Temporal |
| Orchestrator (`orchestrator-worker`) or an internal API | Starting a workflow still succeeds, so the 202 flows keep answering 202 and the work waits in Temporal's queues until the orchestrator is back; the flows that wait (role and profile changes, archive) answer 503 after 20 s with the workflow still queued; a retry with the same key collects its first answer. If a service's internal listener is down, the orchestrator's activity retries and nothing is committed by that step. Reads, login, authoring and the consumers are unaffected. This is one more process whose outage stops event-producing writes from completing (ADR-0039) |
| MongoDB | The audit archiver cannot archive and its partition stalls once a record exhausts its retries and cannot be parked (§6.9); its lag grows and it catches up on recovery. Any consumer that must park a poison record holds its partition until MongoDB accepts the record, with `DeadLetterRecordHeld` as the alert. `audit-api` failed-event routes and `GET /analytics/issues` answer 503. Enrollment, analytics reads, mail and publishing are unaffected (E13 stopped MongoDB and observed that). **No data loss**, but a stalled partition delays every event behind the held record |
| Schema Registry | Not exercised. The producer needs the schema ids loaded at start-up; behaviour of a running worker when the registry goes away is not verified |
| Object store (MinIO/S3) | Storage errors in `VerifyAssets` are treated as transient and retried; if they persist the publish ends `publish_failed`. Not exercised in the end-to-end scenarios |
| Postgres | Full outage. This is the single point of failure and is accepted for this phase |

Retrying publish workflows are what make the Kafka row read "no data loss" rather than "events lost", and what move the dependency from Kafka to Temporal.

---

## 14. Failure analysis

### 14.1 Pre-mortem — how this design would fail

| # | Failure | Cause | Detection | Mitigation |
|---|---|---|---|---|
| F1 | Enrollment limit exceeded | Missing row lock; two readers see the same count | Concurrency test; count exceeds limit | `SELECT … FOR UPDATE` (§8.1); test in §18.3 |
| F2 | Events lost on crash | Dual write (between the commit and the Kafka send, or between the commit and starting a workflow) | A committed change with no event on the topic; `event_publish_total{outcome="retry"}` rising | Workflow-first publication: the database change is the workflow's first step, the publish its last, retried with no limit; `flow_results` makes the first step safe to repeat (§6.2) |
| F3 | Analytics double-counted | Replay without idempotency | Counts exceed reconciled values | `processed_events` in the effect transaction (§6.6); reconciliation (§9.2) |
| F4 | Orphaned progress after republish | Progress keyed on `lesson.id` | Students report lost progress | `lesson_key` stable across versions (§5.3.3) |
| F5 | Course offline during republish | State machine on the course, not the version | Students see 404 mid-publish | Blue-green versioning (§7.2) |
| F6 | Partition stalled by poison message | Retrying externally-failing work in a consumer | Consumer lag rises on one partition | Bounded retry then dead-letter (§6.9); notifications offloaded to Asynq (§6.7) |
| F7 | Connection pool exhaustion | Missing context deadlines; oversized worker pools | `db_connections_in_use` at max; latency spike | Deadlines (§10.5); pools sized against pool budget (§10.2) |
| F8 | Goroutine leak | Blocked send, ignored cancellation | Memory growth; `goleak` failure | `-race` and `goleak` in CI (§10.6) |
| F9 | Catalogue degrades with growth | Offset pagination or N+1 | Latency grows with page depth | Keyset pagination; query-count assertions (§13.2) |
| F10 | Mutex used for cross-replica state | Treating `sync.Mutex` as distributed | Counter drift between replicas | Redis for shared state (§10.3) |
| F11 | Silent consumer breakage | Producer field rename | Consumers error or silently misparse | Registry `BACKWARD` enforcement (§6.8) |
| F12 | Stuck workflow | A process dies between claiming a version and finishing its workflow | A version stays `publishing`; Temporal UI shows the workflow | Activity timeouts and bounded attempts (§7.4); the stale-publish reconciliation job in `course-worker` releases the claim to `publish_failed`; the 15 minute claim lease is the backstop (ADR-0028) |
| F13 | Duplicate certificates | Replayed `CourseCompleted` | Two rows for one enrollment | `UNIQUE (enrollment_id)` (§5.3.4) |
| F14 | Local environment unusable | Container count grows with scope | Setup takes minutes; contributors blocked | Compose profiles (§17.1) |
| F15 | Privilege escalation | Binding requests to ORM models | Role changes via profile update | Explicit DTOs (§11.5) |
| F16 | Horizontal data access | Trusting client-supplied IDs | Student reads another's enrollment | Ownership checks in services (§11.4) |
| F17 | Partition stalled by a refused dead-letter write | MongoDB down while a record exhausts its retries | `dead_letter_held_records` above zero; consumer lag rises on one partition | Hold rather than drop (§6.9); alert `DeadLetterRecordHeld`; recover MongoDB. Accepted trade-off: a stall is visible and recoverable, a skipped event is lost |
| F18 | Event arrives before the event it depends on | No ordering across services | Consumer errors on a missing mirror row | Retry budget of about a minute, or a pending state (§6.5); per-aggregate order only within one service |

### 14.2 Recovery procedures

**Kafka outage:** none needed. The publish workflows keep retrying and drain on recovery. Monitor `event_publish_total{outcome="retry"}` (alert `EventPublishRetrying`) and the Temporal UI for running `PublishEventWorkflow` executions. **Temporal outage:** writes that produce events answer 503 until it returns; nothing partial is committed.

**Corrupted read model:** analytics aggregates are rebuilt by the reconciler (§9.2) or by recomputing from the mirrors; the course detail cache by eviction (read-through refills it); the search index and the cache are repaired by the scheduled `RepairDerivedData` job (§5.6).

**Poison message:** inspect `failed_events` (`GET /admin/failed-events`), fix the consumer, replay by `event_id` (`POST /admin/failed-events/{event_id}/replay`), which republishes to `retry.<consumer>` (§6.9).

**Stuck workflow:** Temporal UI shows the failing activity. Terminate it; the stale-publish reconciliation moves the version to `publish_failed` within a few minutes, after which the instructor can publish again (`publish_failed` is a valid source state for a new claim).

**Counter drift:** the analytics reconciler corrects analytics aggregates within about 60 seconds; the `courses.enrollment_count` reconciliation runs hourly. Persistent drift indicates a bug in the incremental path.

---

## 15. API surface

### 15.1 Conventions

REST over JSON. Plural nouns, nested only one level. `snake_case` fields. `TIMESTAMPTZ` as RFC 3339 UTC. Keyset pagination via `?limit=&cursor=`, with `next_cursor` in the response. `Idempotency-Key` honoured on the `POST` routes of `course-api` (create course, add module, add lesson, publish, archive, upload URL, enroll) — `PATCH`, `PUT` and `DELETE` are idempotent by construction, and the identity routes are not wrapped (DR-023). Errors as `{ "code", "message", "details" }` with stable machine-readable codes. Versioned under `/api/v1`.

Full specification in `api/openapi.yaml`, which is the contract (one spec, four backing processes: `identity-api` 8090, `course-api` 8091, `analytics-api` 8092, `audit-api` 8093 on the host); the summary below is orientation only.

### 15.2–15.8 Endpoint groups

| Group | Served by | Endpoints |
|---|---|---|
| Identity | `identity-api` | `POST /auth/register`, `/auth/login`, `/auth/refresh`, `/auth/logout`; `GET|PATCH /me`; `POST /auth/password-reset/request`, `/auth/password-reset/confirm`; `POST /auth/verify-email/resend`, `GET /auth/verify-email/confirm` |
| Courses (instructor) | `course-api` | `POST /courses`; `PATCH /courses/{id}`; `POST /courses/{id}/modules`; `PATCH|DELETE /modules/{id}`; `POST /modules/{id}/lessons`; `PATCH|DELETE /lessons/{id}`; `POST /courses/{id}/draft` (new draft of a published course); `POST /courses/{id}/publish`; `GET /courses/{id}/publish-status`; `POST /courses/{id}/archive`; `POST /assets/upload-url` |
| Discovery | `course-api` | `GET /courses` (filter, sort, keyset); `GET /courses/{slug}`; `GET /courses/search` |
| Enrollment | `course-api` | `POST /enrollments`; `GET /enrollments` (mine); `GET /enrollments/{id}`; `DELETE /enrollments/{id}` (withdraw) |
| Progress | `course-api` | `GET /enrollments/{id}/progress`; `PUT /enrollments/{id}/lessons/{key}/complete`; `GET /certificates`; `GET /certificates/{id}`; `GET /certificates/verify/{code}` (public) |
| Analytics | `analytics-api` | `GET /analytics/platform`; `/analytics/courses/{id}`; `/analytics/courses/{id}/daily-enrollments`; `/analytics/popular-courses`; `/analytics/issues` (admin) |
| Admin | `identity-api`, `audit-api` | `PATCH /admin/users/{id}/role` (`identity-api`); `GET /admin/failed-events`; `GET /admin/failed-events/{event_id}`; `POST /admin/failed-events/{event_id}/replay` (`audit-api`) |

---

## 16. Data lifecycle

| Data | Retention | Deletion |
|---|---|---|
| Users | Life of account | Soft delete (`status = 'deleted'`, settable by an admin through `PATCH /admin/users/{id}/role`); **PII anonymisation is not built** (§16.1) |
| Courses | Indefinite | Archived, never deleted — enrollment history references them |
| Course versions | Last 10 per course (design) | **Not built:** no pruning job; the depth is deferred (§20 D10) |
| Enrollments | Indefinite | Never deleted; withdrawal is a status change |
| Progress | Life of enrollment | Cascades with enrollment |
| Certificates | Permanent | Never deleted — third parties may verify them |
| `flow_results` | 7 days (`FLOW_RESULTS_RETENTION`, 168 h; intended to exceed Temporal's workflow retention, not checked against its configuration) | Pruned hourly by each producing worker's scheduled job (`JOBS_PRUNE_INTERVAL`) |
| `processed_events` | 14 days (`PROCESSED_EVENTS_RETENTION`, 336 h) | Pruned hourly by each consuming worker; must exceed Kafka retention (broker default, 7 days) |
| Idempotency keys | 24 hours | Pruned hourly by `course-worker` |
| Kafka | Broker default (7 days; the repository sets no retention) | Broker retention |
| MongoDB `events` | Indefinite | Archival policy deferred (§20) |
| `audit_log` | Indefinite | Never deleted |

### 16.1 User deletion and the immutable audit trail

These conflict, and the conflict is resolved rather than ignored.

**Design:** a deletion request anonymises the user record — email replaced with a non-reversible tombstone, name cleared, credentials destroyed. The row remains, so identifiers held by other services (enrollments, audit entries; there are no cross-schema foreign keys, §5.3) stay meaningful.

**Built:** an admin can set a user's status to `deleted`, which refuses new logins; already-issued access tokens stay valid until they expire, except on the freshness-checked routes (§11.2). **Not built:** the anonymisation itself, and propagation of a deletion to the other services' mirrors (`course.instructor_mirror`, `analytics.user_role_mirror`, `notification.recipients`, which hold names and emails fed by events) or to the MongoDB archive, which holds event payloads indefinitely.

The audit log retains the actor's **user ID**, which, once anonymised, is an opaque identifier with no PII attached to it. This preserves the integrity of the audit trail (A10) while removing personal data.

Certificates are the exception: they retain the student's name because a certificate with an anonymised name cannot be verified and would be worthless to the holder. The trade-off is stated here rather than discovered later. Any real deployment must confirm this against applicable data-protection obligations with the relevant control owner; this RFC does not assert compliance.

---

## 17. Local development and operations

### 17.1 Compose profiles

The full stack is roughly two dozen containers. Starting all of them to work on an API handler wastes minutes and makes the project hostile to new contributors (G5). Because Kafka is the only event transport, the default profile now includes it.

| Profile | Services | Use |
|---|---|---|
| `core` | Postgres, Redis, MinIO (and its bucket init), Mailpit, Kafka (and topic init), Schema Registry (and schema init), MongoDB, Temporal, Swagger UI, and every service binary: `identity-api`, `identity-worker`, `course-api`, `course-worker`, `analytics-api`, `analytics-worker`, `notification-worker`, `audit-api`, `audit-worker`, `orchestrator-worker` | API, CRUD, enrollment, asset upload, events, analytics, audit, browsing the API from a browser (`api/openapi.yaml`, live) |
| `workflow` | `core` + Temporal UI | Inspecting and debugging workflows (Temporal itself is in `core`: every write that produces an event is a workflow, ADR-0037) |
| `observability` | `workflow` + Prometheus, Grafana, Jaeger, Kafka UI, pgAdmin, Redis Commander, Mongo Express | Tracing, dashboards, a read-only view of the Kafka topics and local browsers for Postgres, Redis and MongoDB |
| `full` | Everything | Integration |

`make dev-events` remains only as an alias of `make dev-core`. Host ports (all bound to `127.0.0.1`): `identity-api` 8090, `course-api` 8091, `analytics-api` 8092, `audit-api` 8093; the internal metrics and health listeners are published on 9101 to 9104 (APIs) and 9111 to 9114, 9116 and 9117 (workers, 9117 the orchestrator); the internal API listeners (`:8190` `identity-api`, `:8191` `course-api`) are never published and are reachable only on the compose network (`scripts/check-dev-defaults.sh` fails if compose publishes them). Every long-running binary has its own Dockerfile in `<module>/cmd/<binary>/`; the `identity-admin` CLI is built into the `identity-api` image. The other host ports are Swagger UI 8089, Temporal UI 8088, Mailpit 8025 (SMTP 1025), Schema Registry 8081, Kafka UI 8094, pgAdmin 8095, Redis Commander 8096, Mongo Express 8097, Prometheus 9090, Grafana 3001 and Jaeger 16686 (`docs/guides/local-stack.md` has the full table). Migrations never run on container start (§5.8): `make stack-up` runs the first-run sequence (Postgres and the registry, `migrate-up` with the per-service roles, schema registration, every service, then the first admin when `IDENTITY_ADMIN_EMAIL` and `IDENTITY_ADMIN_PASSWORD` are set). The Redis container has no persistence volume, so Redis is disposable in this environment (`docs/guides/local-stack.md`, "Redis persistence").

MinIO sits in `core` rather than a later tier because asset upload is exercised as part of course authoring (Week 1 scope, RFC §21 M1), not deferred to publishing or events. The MinIO and `mc` images are the pinned `pgsty` fork (ADR-0019 amendment).

`make dev-core`, `make dev-workflow`, `make dev-observability`, `make dev-full`. A contributor working on identity alone can still start only the databases and the one service they need, by naming those services in `docker compose --profile core up`.

### 17.2 Repository layout

```
services/                 One Go module per service (ADR-0026, ADR-0033); each has its own go.mod and imports only libs/*
  identity/               identity/ internalapi/ (the steps the orchestrator calls) + cmd/identity-api, cmd/identity-worker, cmd/identity-admin
  course/                 course/ enrollment/ progress/ certificate/ internalapi/ (the steps the orchestrator calls) + cmd/course-api, cmd/course-worker
  analytics/              analytics/ failedevents/ + cmd/analytics-api, cmd/analytics-worker
  notification/           notification/ + cmd/notification-worker
  orchestrator/           activities/ (HTTP clients of the internal steps) + cmd/orchestrator-worker; no database access
  audit/                  archive/ deadletter/ replay/ admin/ store/ + cmd/audit-api, cmd/audit-worker
libs/                     Shared kernel, one Go module per package: asynqx auth cache config
                          db errors eventbus eventflow eventing events httpx idempotency infra jobs kafka logging
                          mongostore ratelimit router runtime telemetry temporal; testenv; contracts (the flow workflows and contracts: courseflow, publishflow, identityflow); internalapi (service token, client, server helpers)
tools/seed/               make seed (drives the HTTP APIs)
tools/guardcheck/         Guard-check tool
test/e2e/                 End-to-end tests over the ten long-running binaries (build tag e2e)
go.work                   Lists every module for local development (CI and Docker use GOWORK=off)
migrations/               golang-migrate SQL, one directory per schema (+ cutover)
api/openapi.yaml          Contract
proto/                    Event schemas
docker-compose.yml        Compose profiles; each binary's Dockerfile is in <module>/cmd/<binary>/ (build context: the repo root)
observability/            Grafana, Prometheus config
docs/rfc|prd|adr|guides|plans/
scripts/                  check-*.sh guards (link graph, module graph, module hygiene, Dockerfile module lists, dev defaults, HTTP hardening, E2E map), db-roles.sh, for-each-module.sh, release-module.sh, verify-deliverables.sh
Makefile
```

### 17.3 Tooling

`make` targets: `dev-*`, `stack-up`, `migrate-up|down|down-all|create`, `register-schemas`, `test`, `test-race`, `test-integration`, `test-e2e`, `test-e2e-adversarial`, `lint`, `check-*` (the guards), `seed`, `build-<binary>` and `run-<binary>`.

CI (`.github/workflows/ci.yml`): a selection step decides which modules and whether the end-to-end tier run; the guards job runs the link-graph, module-graph, module-hygiene, Dockerfile-module, dev-defaults, HTTP-hardening and pending-E2E checks and proves the guards fail on injected violations; every Go module is built, vetted, linted (`golangci-lint`, with `depguard` for the boundary inside `core/course`), scanned with `govulncheck` and tested with `go test -race` (with integration tests against real Postgres, Redis, Kafka and MongoDB through `testcontainers-go`) standalone (`GOWORK=off`, because `go test ./...` does not cross module boundaries), with a coverage report; the migrations job applies all six migration sets and the per-service roles; each service image builds; `docker compose config` is checked for every profile; the end-to-end scenarios run in containers, and the adversarial set runs on pushes to `main`. Release tagging is a separate manual workflow (`docs/guides/versioning.md`).

`make seed` creates the first admin through the `identity-admin` CLI and then populates a dataset through the public HTTP APIs — instructors, courses at each lifecycle state, students with partial progress. A contributor gets a working system with data in one command after `make stack-up`, which is a prerequisite for the onboarding path in §22.

---

## 18. Testing strategy

**18.1 Unit tests** — domain logic against interfaces. State machine transitions, prerequisite evaluation, completion calculation, JWT validation, password hashing. No database.

**18.2 Integration tests** — real Postgres (and Redis, Kafka, MongoDB where a module uses them) via `testcontainers-go` (`libs/testenv`), run with `-tags=integration`. Mocks are not used for the database: constraint violations, transaction semantics, and partial index behaviour are precisely what needs verifying, and a mock asserts only that the code called the method it was written to call.

**18.3 Concurrency tests** — the most valuable tests in the suite:

- N goroutines enrolling simultaneously in a course with a seat limit; assert the count never exceeds the limit
- Duplicate enrollment attempts; assert exactly one succeeds
- Concurrent publish attempts on one course; assert exactly one workflow starts
- Consumer replay; assert counters are unchanged

**18.4 Query-shape tests** — assert query counts on list endpoints, catching N+1 regressions mechanically.

**18.5 Contract tests** — `libs/events` pins, for every event, a framed envelope, the decoded payload and each field's name, number and type in golden files; `go test` fails if a field is renamed, removed, renumbered or retyped, or if old bytes stop decoding. That is the CI guard for `BACKWARD` compatibility. The registry's own compatibility check runs when schemas are registered at deploy (`schema-init`, §6.8) and in the `live`-tagged tests of `register-schemas`, which normal CI does not run. `libs/contracts/publishflow` (`contract_test.go`) pins the workflow and activity names the same way.

**18.6 Workflow tests** — Temporal's test framework with mocked activities: success, per-activity failure, retry exhaustion, assertion that the live version is untouched on failure, cancellation of a parallel sibling and the cleanup after a failed publish. Replay tests run workflow histories (hand-built, not recorded from a live server) against the current code, so a change that would break a running workflow fails the build. The orchestrator's activities are tested as HTTP clients against a fake internal API, and each internal step is tested over HTTP through the real token middleware against Postgres.

**18.7 Always on** — `-race` on every CI run; `goleak` where goroutines are started (§10.6).

**18.8 Test documentation.** Every test file states — in a header comment or an accompanying doc — what it verifies and why that verification matters, not merely what it calls. A future contributor deciding whether a change is safe needs to know what failure a passing suite rules out. `docs/guides/testing.md` indexes every test category (unit, integration, concurrency, security, contract, query-shape): what each checks, how to run it in isolation and in CI, and what a failure means. This exists because of G5/A9: tests are how a solo project's knowledge survives its author leaving the room.

**18.9 Service-boundary and end-to-end tests** — per-service schema-isolation tests prove every service role is refused on every other service's schema (`libs/testenv/isolation_integration_test.go`, `core/{identity,course,analytics}/schemaisolation`); the module-graph and link-graph guards are themselves tested by injecting violations (`scripts/test-guards.sh`). `test/e2e` starts containers and the real service binaries (build tag `e2e`) and drives scenarios E01 to E14 (event flow, one trace across the pipeline, duplicate and restart handling, Kafka down and up, concurrent withdraw, publish under fault, archive and replay) plus an adversarial set. The acceptance matrix records a full run of E01 to E14 on 2026-11-26 with 14 passes; the rows are marked not mutation-checked, and the matrix is the place to read what remains unproven.

Coverage is reported, not gated. A threshold incentivises tests of trivial getters; the concurrency and integration tests above are where the value is.

---

## 19. Rejected alternatives

Each rejection states what was rejected, why, and what would reverse it. A rejection with a trigger is an architectural position; a silent omission is a gap.

**19.1 Fine-grained microservices with a database per service** — No independent-scaling or team-autonomy requirement; enrollment benefits from a local transaction, so `course`, `enrollment`, `progress` and `certificate` stay one service, and one Postgres database with a schema and role per service was kept (ADR-0033; the supervisor confirmed one database). *The system is five services (ADR-0033, ADR-0036); what is rejected is splitting the enrollment path or the database. Reverse when:* multiple teams need independent deploys of the course data, or one service's load diverges sharply; ADR-0033 argues a database split would not change the per-schema guarantees (not exercised).

**19.2 Dedicated search engine (Elasticsearch, OpenSearch, Meilisearch)** — Not in the specified stack, and Postgres `tsvector` with `pg_trgm` satisfies title, description, tag, and instructor search with faceting at this scale. The index lives in a separate table updated asynchronously, so substitution is a consumer change. *Reverse when:* relevance ranking across many weighted fields is needed, or the catalogue exceeds roughly 100,000 courses.

**19.3 RabbitMQ instead of Asynq** — RabbitMQ's strength is routing topologies, which Kafka already provides here; it would add a broker to operate for capability already present. Asynq is Go-native, backed by Redis which is already deployed, and supplies exactly Kafka's gaps: delayed and periodic jobs, per-job backoff, priority queues. *Honest counter-argument:* RabbitMQ is more common in polyglot enterprises and has a richer dead-letter model. *Reverse when:* non-Go consumers need the same queue, or routing requirements exceed Asynq's model.

**19.4 Kafka only, no task queue** — Kafka has no delayed delivery, no per-message retry without head-of-line blocking, and no scheduling. Retrying third-party notification delivery in a consumer stalls the partition (F6).

**19.5 Asynq only, no Kafka** — Loses replay and multi-consumer fan-out. Rebuilding analytics would require re-deriving from Postgres, and events would be consumed once and discarded, making the permanent audit archive impossible. Replay is the single capability that justifies Kafka here.

**LEGACY 19.6 Temporal for enrollment** — One short transaction with no external calls. A workflow adds latency and machinery for no guarantee gained. *Reverse when:* enrollment acquires external steps — payment, approval, external roster sync.

Why it is legacy: enrollment is now `EnrollWorkflow`; Temporal runs every event-producing write so that its event cannot be lost without an outbox (ADR-0037, §7.3).

**19.7 MongoDB for course content** — See §5.5. The course detail page joins content against progress; splitting stores makes the hottest authenticated page a cross-store join with no referential integrity.

**19.8 MongoDB for analytics aggregates** — The metrics are small, structured, and relational. Keeping them in Postgres makes reconciliation a local query rather than a cross-store operation.

**19.9 Removing MongoDB entirely** — Considered seriously. Audit and event history are a confirmed requirement (A10), the documents are append-only and structurally heterogeneous, and volume is the highest in the system. Keeping them in Postgres would put unbounded analytical and archival load on the OLTP primary. *Reverse when:* audit ceases to be a requirement, or volume proves low enough that a partitioned Postgres table suffices.

**19.10 Redis sessions instead of JWT** — A Redis round trip on every authenticated request makes read availability dependent on Redis. *Reverse when:* immediate global token revocation is required.

**19.11 External IdP (Keycloak)** — Correct in production; here it is an extra container and identity is not the problem being solved. *Reverse when:* SSO, SAML, or federation is required.

**19.12 Database triggers for the search index** — Would make index maintenance invisible and synchronous, coupling it to the write transaction and eliminating a required publishing step. Application-level async indexing is observable, traceable, and replayable.

**LEGACY 19.13 CDC (Debezium) instead of outbox polling** — Lower latency and no polling, at the cost of a connector, a replication slot, and the operational hazard of a slot that stops being consumed. Polling at 200 ms meets the staleness targets. *Reverse when:* outbox backlog metrics show polling cannot keep up.

Why it is legacy: the outbox that CDC was compared with was removed; events are published by Temporal workflows (ADR-0037), and the reversal trigger is now Temporal capacity (§6.3).

**19.14 `SERIALIZABLE` isolation for enrollment** — Correct, but imposes serialization-failure retry handling on every transaction system-wide to solve one contended row. `FOR UPDATE` is the narrower instrument.

**19.15 GORM `AutoMigrate`** — Cannot express partial unique indexes, check constraints, or enums, all of which enforce invariants here; and schema inference against a shared database is unsafe.

**19.16 Storing enrollment counts only in Redis** — Fast, but a Redis flush would lose the data enforcing seat limits. Postgres is authoritative (`courses.enrollment_count`, under the row lock of §8.1); no Redis counter was built.

**LEGACY 19.17 One shared worker and one shared `platform` schema (the Week 1 to 2 design, ADR-0021, ADR-0024, ADR-0026)** — A single worker process ran every module's handlers in-process and a shared `platform.outbox`, `platform.processed_events` and `platform.idempotency_keys` served every producer and consumer. It was a stopgap ahead of Kafka and was rejected by the Week 2 review as the last coupling between services. *Reverse when:* never expected; a shared outbox would reintroduce a cross-service dual-write surface.

Why it is legacy: the shared worker and the shared `platform` schema were removed when the system was split into independent services (ADR-0033).

**LEGACY 19.18 An in-process event transport next to Kafka (`EVENT_TRANSPORT=inprocess`, ADR-0029)** — Kept the development stack small, but it ran other services' handlers inside the relay's transaction, which cannot exist across independent services. The cost of removing it is that Kafka and the Schema Registry are required for any cross-service effect in development.

Why it is legacy: the in-process transport was removed by ADR-0033; Kafka is the only transport between services.

**LEGACY 19.19 Mirroring each service's outbox into one unified table** — Would give a single view of events. Rejected (ADR-0033): copying outbox or `processed_events` state asynchronously is itself a dual write, needs constant sync jobs, and nothing needs the unified view because each table is read only by its owner.

Why it is legacy: the per-service outbox tables no longer exist (ADR-0037), so there is nothing to mirror.

**19.20 Each service owning its dead letters and replay endpoint** — Purer, but an operator would have to query every service and there would be no unified audit trail (ADR-0034). Replay is republish through the audit service.

**19.21 The outbox with a relay, or the database first and then a workflow with a `pending` row and a reconcile job (ADR-0037)** — The outbox solved the dual write with one transaction and a relay; the alternative sketch (commit, then start a workflow, with a reconciler for `pending` rows) keeps a dual write between PostgreSQL and Temporal and needs a reconcile job per flow, an outbox in other clothes. Workflow-first publication (§6.2) removes the gap at the cost of putting Temporal in the write path. *Reverse when:* Temporal capacity or availability becomes the limit for the write path; the hottest flows would return to an outbox.

---

## 20. Deferred decisions

Deferred deliberately, with what would settle each. A documented deferral is a stronger position than a fabricated number.

| # | Decision | Settled by |
|---|---|---|
| D1 | Retry counts and backoff curves (Temporal attempts, `KAFKA_CONSUMER_MAX_ATTEMPTS`, Asynq retries; the publish step's retry policy is a starting point, ADR-0037) | Observed failure patterns per activity, consumer and job type |
| D2 | Per-operation timeouts | p99 measurements once endpoints exist |
| D3 | Cache TTLs | Observed hit rates and staleness complaints |
| D4 | Worker pool sizes | Queue depth against connection pool utilisation |
| D5 | Kafka partition counts | Consumer lag under representative load |
| D6 | Notification provider | Product decision; the job interface is provider-agnostic. Today delivery goes to a local SMTP sink (Mailpit), by decision |
| D7 | MongoDB archive retention | Legal or policy input on audit retention |
| D8 | Read replicas | Read/write ratio measurement |
| D9 | Rate limit thresholds | Observed legitimate traffic patterns |
| D10 | Course version pruning depth | Storage growth observation |
| D11 | Search relevance weighting | User feedback on result quality |
| D12 | MinIO/S3 bucket lifecycle, versioning, and orphaned-asset cleanup policy | Observed upload patterns (ADR-0019) |
| D13 | Alert thresholds and the Kafka partition-versus-consumer sizing they imply | Observed traffic; every threshold in `observability/prometheus/rules/smartcourse.yml` is a placeholder |

---

## 21. Delivery plan

The design is one system. The milestones below are review checkpoints, not architectural boundaries — every schema object, event, and boundary in this document is created in Milestone 0 or 1, so nothing later requires restructuring.

### 21.0 Status (2026-11-29)

**Current state in one paragraph.** The system is five data-owning services plus the orchestrator and eleven binaries (ten long-running plus the `identity-admin` CLI, §4.2): Kafka with the Schema Registry is the only event transport, each producing service publishes its events from Temporal workflows (ADR-0037; there is no outbox and no relay), each consuming service runs its own consumers with its own `processed_events`, the `platform` schema is removed, each service connects with its own Postgres role, the workflows and their activities run in the orchestrator, which calls each service's internal API (ADR-0039, ADR-0038; see the revision note at the top: built on the open pull-request stack, not merged, not yet run end to end), and the audit service (`audit-api`, `audit-worker`) owns the MongoDB archive, the failed-event store and replay-by-republish (ADR-0033, ADR-0034, ADR-0036; `docs/plans/microservices-split.md`). The repository is 34 Go modules (`libs/outbox` is gone, `libs/eventflow` is new, `libs/relay` is now `libs/eventing`, and `libs/contracts`, `libs/internalapi` and `core/orchestrator` are new). *Status of the ADR-0037 move (2026-12-10): ADR-0037 is Accepted; every event-producing flow runs as a workflow and the outbox tables are dropped by migration. The end-to-end suite was rewritten for it and passed on one development machine on 2026-12-10 (all 22 `TestE2E_` scenarios: E01 to E14, the flow scenarios F1 to F5, data independence, the Redis-restart and surface scenarios; and the 4 adversarial scenarios); it has not been run on CI or against Docker Compose, and the E01 to E14 results cited elsewhere in this document are the earlier outbox-design runs.* Test results are recorded in `docs/plans/week-3-acceptance-matrix.md`, which on 2026-11-26 records a full run of end-to-end scenarios E01 to E14 with 14 passes; several matrix rows are still `partial` or `attested`, and this document does not restate them as proven. The history of how each part was built follows; where a statement names the old shared worker, the in-process relay, the outbox relay or the `platform` schema it is history and is marked as superseded in place.

**M0 and M1 are implemented, tested against real infrastructure, and running.** Full repository skeleton and Compose profiles (ADR-0018/0019); the complete schema as versioned migrations, verified with a real up/down round-trip against Postgres; the shared kernel (config, logging, db/cache clients, errors, httpx, auth including the ADR-0015 addendum's privilege-revocation check, GCRA rate limiting wired into live routes per ADR-0020); and the domain modules `identity`, `course`, `enrollment`, `progress` and `certificate`, each with a working HTTP surface, integration tests against real Postgres/Redis via `testcontainers-go`, and a module README.

**Pulled forward from M2/M3, deliberately, after an audit against `docs/baseline/SmartCourse.md` found §7's concurrency requirements demonstrated almost nowhere in production code** (ADR-0021 has the reasoning and the two bugs found while building it):

- **`core/analytics/analytics`**, the first consumer (now the `analytics-aggregator` Kafka consumer in `analytics-worker`) — recomputes `platform_snapshot` and `course_stats` from its mirrors on every relevant event and `daily_enrollments` incrementally. All nine FR-5 metrics have a source (§9.1; DR-017, DR-021, DR-024, DR-026): the platform totals and average courses per student, per-course completion rate and average time to complete, new enrollments over time, most popular courses, and failed events / workflow issues. The failed-events half needs MongoDB and answers 503 without it.

*(Superseded in part by ADR-0033: the handlers described above are Kafka consumers in the owning service's worker, not relay handlers.)* The `enrollment-course-archival` consumer was added when supervisor review of course archival (`POST /courses/{id}/archive`) surfaced that an archived course was leaving its already-enrolled students with an active status and no working access path. See `core/course/services/enrollment/README.md`.

**M2 is implemented: course publishing runs as a real Temporal workflow.** `PublishCourseWorkflow` (`libs/contracts/publishflow`; originally `core/course/workflows`, then `services/publishing/publish` under ADR-0035, back in the course service under ADR-0036) implements §7.4's graph — `ValidateMetadata` → `{VerifyAssets, ComputeMetadata}` → `BuildOutline` → `{IndexSearch, WarmCache}` → `PromoteAndPublish`, with `MarkPublishFailed` on the failure path — with per-activity attempts, failure handling that records a bounded error message without compensation (nothing before `PromoteAndPublish` touches the live version), and `POST /courses/{id}/publish` returning `202` with a workflow ID that `GET /courses/{id}/publish-status` polls. It was exercised against a live Temporal server by the end-to-end scenarios (E01, E12 in the matrix). See ADR-0025 for the implementation record, including a deliberate departure from a literal reading of this section: `IndexSearch` and `WarmCache`, nominally M3-scoped, were pulled forward as real working pieces (a real `course_search_index` upsert and `GET /courses/search`; a real version-scoped Redis cache read through by `GET /courses/{slug}`). `InitAnalytics` is not a separate step (§7.4).

**Concurrency primitives in running production code** (not test harnesses), against SmartCourse.md §7 / Tech Stack: `context.Context`; goroutines (one per consumed partition, plus the Temporal worker's activity slots); channels (semaphores for Kafka handler concurrency and the argon2 gate, shutdown signals; **not** a multi-stage fan-out/fan-in pipeline); `sync.WaitGroup` (consumer drain); `sync/atomic` (counters); `sync.RWMutex` (the Kafka producer handle, Temporal observability settings and the connected-client state of `course-worker` and `identity-worker`, added 2026-11-26, DR-016); `errgroup` (`VerifyAssets`); bounded worker pools; backpressure; retry with attempt tracking; graceful shutdown.

**Built since, by area:**

- **Kafka and the consumers** — the Kafka library (`libs/kafka`), the Protobuf contracts and registry codec (`libs/events`), the publisher and consumer runner (`libs/eventbus`) and the MongoDB store (`libs/mongostore`) are used by every service; six consumers run (§6.5). The audit archiver runs in `audit-worker` (ADR-0034).
- **Notification** — `notification-worker`: the dispatcher's handlers write delivery rows, a sweeper is the single enqueue path, delivery goes to a local SMTP sink (Mailpit) with no real mail provider by decision, and per-service Asynq pools run it.
- **Certificates** — `core/course/services/certificate` issues one certificate per completed enrollment from `progress.course_completed` (the `certificate-issuer` consumer, `UNIQUE(enrollment_id)`), with `GET /certificates`, `GET /certificates/{id}` (owner only) and the public `GET /certificates/verify/{code}`; it writes `progress.certificate_issued` in the same transaction. An issued certificate is never revoked (§8.3, §8.4).
- **Event catalogue** — 11 events are published by workflows and have messages in `libs/events` (§6.5). The audit archiver writes `audit_log` entries for the five audited types, including `course.publish_failed` and `progress.certificate_issued`.
- **Scheduled reconciliation** — `analytics-worker` recomputes the analytics aggregates and rebuilds the popularity ranking every 60 s (`JOBS_ANALYTICS_RECONCILE_INTERVAL`); `course-worker` runs enrollment-counter and stale-publish reconciliation (the latter starts a release workflow per stale claim).
- **Dead letters** — an event whose consumer retries are spent is parked in MongoDB `failed_events` by the worker that ran it and replayed through `audit-api` by republish to `retry.<consumer>` (ADR-0031, ADR-0034); a refused park holds the partition and raises an alert (§6.9). Without `MONGO_URI` the event is logged in full and dropped, which is the remaining gap.
- **Observability (ADR-0032)** — trace context through the workflow and the event envelope, 15 metric families, 10 alert rules and one dashboard (§12; `observability/README.md`).
- **Idempotency-Key** — implemented on the course-api `POST` routes by `libs/idempotency` (DR-023); stored responses replay byte for byte (`course/000009`); expired keys are pruned hourly by `course-worker`. Identity routes are not covered.
- **Asset upload** — `POST /assets/upload-url` issues pre-signed PUT URLs scoped to the course, and `VerifyAssets` checks every lesson asset against object storage.

**Not built / not verified, each with its reason:**

- Search-index and course-detail-cache reconciliation is built (2026-11-29, ADR-0025 amendment): not verified against the Compose stack, with two worker replicas or at scale; a drifted `enrollment_count` in the index row is deliberately not repaired, and with more than 200 published courses a wrong cache entry can survive several intervals.
- **Not built (API):** asset download URLs (§11.7); delivery of password-reset and email-verification mail, which is only logged (§5.3.1). A new draft of an already-published course is created by `POST /courses/{id}/draft` (2026-12-01, DR-029); the end-to-end scenario for the blue-green swap of §7.2 (E12) still creates its second draft through SQL, and the route itself is proven by integration tests.
- **Not built (data lifecycle):** user anonymisation and version pruning (§16, §20 D10).
- **Not built (observability):** tail sampling (errors are exported as fragments, §12.2), Alertmanager, Prometheus business metrics, spans for outbound HTTP and object-store calls.
- **Not verified:** any alert firing; a real MongoDB outage against a live Prometheus (the end-to-end scenarios stopped MongoDB and observed the behaviour, §13.4); a Redis wipe against a live stack with the workers watching the recovery (ADR-0013 amendment); behaviour on a multi-broker Kafka cluster or under load; a Confluent client reading the produced bytes (§6.8); a Temporal workflow span inside the publish request's trace.
- **Accepted limitations (owner decision 2026-11-26, S-07 and S-09):** a suspended instructor's token reads their own course analytics until it expires and can write in a window of up to about 15 s after a Redis flush (§11.2).
- **Supervisor confirmation of DR-020** (one Go module per library package instead of a single `libs/common`): the acceptance matrix records the owner's statement that it is addressed (row SR-3, `attested`); no written reply is recorded in the repository.
- **Documentation:** final as of 2026-11-30 (owner decision); any further change is an enhancement. The onboarding guide is `docs/for-the-devs/GETTING_STARTED.md` (§22 describes the onboarding path), and the final assessment that `docs/plans/week-3.md` says replaces `module-split-assessment.md` is `docs/plans/week-3-final-assessment.md`, which the project owner confirms.
- **Where the PRD claims more than is built:** `differences-from-requirements.md` records two cases: DR-027 (the analytics consumer, not the publish workflow, creates the `course_stats` row) and DR-029 (a second draft of a published course; the route was built on 2026-12-01).

Bugs found and fixed *during* this build, kept here because they're the kind of thing worth knowing happened rather than quietly erasing from history: `EnrolledAt` was being sent as Go's zero-value time instead of deferring to the database's `DEFAULT now()` (GORM includes every non-pointer field in an INSERT regardless of whether the naming convention auto-populates it); `pq.StringArray`, not `[]string`, is required for GORM to serialize a Postgres `text[]` correctly; course creation's three-table transaction has a specific required order because of a two-way foreign key; and the course detail API was missing `lesson_key` entirely, which would have made the progress-completion endpoint uncallable by any real client. All four were caught by this project's own integration tests or an end-to-end smoke test, not by code review — which is itself a small piece of evidence for RFC §18.2's argument against mocking the database.

*(Milestones M0 and M1 below describe what was built at the time, including the outbox table and outbox write; ADR-0037 replaced the outbox with workflow-first publication, §6.2.)* **M0 — Foundations.** Repository layout, Compose profiles, config with fail-fast validation, structured logging, health endpoints, migration tooling, CI with lint and race detection. The complete schema, including outbox, `processed_events`, idempotency, and read-model tables. RFC, PRD, and initial ADRs. *(Status 2026-11-29: built. The outbox, `processed_events` and idempotency tables were created in a shared `platform` schema and have since moved into each service's own schema, ADR-0033, §5.3.5.)*

**M1 — Core services.** Identity with argon2id and refresh rotation. Course, module, and lesson CRUD with versioning. Enrollment with row locking, partial unique index, and outbox write. Progress. Catalogue with keyset pagination. Integration and concurrency tests. Publish endpoint exists and transitions state synchronously, with the Temporal seam marked. *(Status 2026-11-29: built; the synchronous publish was replaced by the M2 workflow, and `certificate` was added in M3.)*

**M2 — Workflows.** *(Status 2026-11-29: built, with the workflow in `publishing-worker` and the activities in `course-worker`, ADR-0035; since 2026-12-09 both run in `course-worker`, ADR-0036, and since ADR-0037 the enrollment, progress, archive, certificate and identity flows are workflows too; `POST /courses/{id}/draft` creates a second draft of a published course since 2026-12-01, §7.)* Temporal publishing workflow, activities running concurrently where the graph allows, blue-green version promotion, failure handling, workflow tests, publish-status endpoint.

**M3 — Events.** *(Status 2026-11-29: built in Week 3 and then split per service, except that the search indexer and cache invalidator stay inside the publish workflow, DR-018, and search and cache reconciliation was added on 2026-11-29; §21.0 lists what is built.)* Protobuf schemas and registry. Event publication (originally an outbox relay, one publish-only relay per producing service; replaced by workflow-first publication in ADR-0037). Kafka topics and consumers: search indexer, analytics aggregator, notification dispatcher, audit archiver, cache invalidator. Asynq pools, scheduled reconciliation, dead-letter handling. Certificates.

**M4 — Observability and hardening.** *(Status 2026-11-29: tracing, metrics, dashboards, alert rules, rate limiting and the failed-event admin endpoints are built; the audit-log and event-archive listing endpoints, tail sampling and Alertmanager are not built; the onboarding guide and final documentation are finished, see §21.0; §21.0 lists what is built and what is not verified.)* OpenTelemetry with trace context through the event envelope. Prometheus metrics, Grafana dashboards as code, Jaeger. Rate limiting. Admin and audit endpoints. Onboarding guide and final documentation.

### 21.1 Mapping to the assignment's weekly checkpoints

The Execution Guidelines define three weekly review milestones. They are mapped below, with the caveat that the milestones above are the real delivery units — the weeks are when work is shown and challenged.

| Week | Guidelines scope | Milestones | Additionally delivered here |
|---|---|---|---|
| 1 | System design, user and course CRUD, roles | M0 + M1 | Full schema including outbox, idempotency and read models; RFC, PRD, ADRs; concurrency tests |
| 2 | Enrollment, publishing workflow, content structure | M2 (M1 enrollment already complete) | Blue-green versioning; `lesson_key` progress durability |
| 3 | Kafka events, background workers, analytics, observability | M3 + M4 | Audit and event archive; dead-letter handling and replay; trace context through the event envelope; the Week 2 review's split into independent services (ADR-0033 to ADR-0035; five services after ADR-0036) |

Two deliberate departures from the weekly scope. **The complete schema is created in Week 1**, not grown weekly — the outbox, `processed_events`, idempotency keys and `lesson_key` are not features to add later, and retrofitting them means touching every write path already built. **Enrollment is implemented in Week 1** alongside course CRUD, because it is the path where the transactional and idempotency decisions are proven; deferring it would defer the evidence that the design works.

The rationale for creating the full schema at M0: the outbox, idempotency tables, and `lesson_key` are not features to be added later. Retrofitting them means touching every write path already built, which is how the inconsistency this project exists to fix gets reintroduced.

---

## 22. Onboarding path

Written for an engineer competent in another language and new to Go, or new to this domain. This section is a deliverable, not a courtesy: G5 makes contributor accessibility an architectural requirement, and the uniform module structure (§4.3) exists partly to serve it.

### 22.1 Day one — run it

`make stack-up` (it migrates before it starts the services; set `IDENTITY_ADMIN_EMAIL` and `IDENTITY_ADMIN_PASSWORD` first if it should create the first admin), then `make seed`, then open **http://localhost:8089** (Swagger UI, reading `api/openapi.yaml` live) and make a request against `identity-api` (8090), `course-api` (8091), `analytics-api` (8092) or `audit-api` (8093). Course publishing and every other write need Temporal, which is in the `core` profile; the `workflow` profile only adds the Temporal UI (`make dev-workflow`, §17.1). The `core` profile is about twenty containers and was measured on an 8 GB Docker VM (`docs/guides/local-stack.md`); a single service can be run natively with `make run-<binary>` against the infrastructure containers. Nothing is understood before something runs.

### 22.2 Go for experienced engineers

What actually differs from Java, C#, Python, or TypeScript:

- **Errors are values.** Every call returns `(T, error)` and it is checked immediately. There is no exception propagation; a function that can fail says so in its signature.
- **Interfaces are satisfied implicitly and declared by the consumer.** This is the idiom that makes §4.4 work, and it inverts the usual instinct to declare an interface next to its implementation.
- **`context.Context` is the cancellation tree,** passed as the first parameter everywhere. It is not a dependency-injection container.
- **Goroutines are cheap; leaks are not.** Every goroutine needs a defined exit path.
- **Composition over inheritance.** There is none of the latter.
- **Package-level visibility** by capitalisation, not keywords.

Recommended: A Tour of Go, then Effective Go's sections on errors and concurrency. Roughly a day.

### 22.3 Reading order

1. `docs/rfc/` §3 (consistency model) and §4 (architecture) — the two sections everything else derives from
2. `migrations/` in order, one directory per service schema — the schema is the domain model, and the constraints encode the rules
3. `api/openapi.yaml` — the contract
4. enrollment end to end (`core/course/services/enrollment/` and its repository, handler and controller) — the clearest illustration of the transaction (the workflow's database step), the workflow that publishes its event, and the sync/async boundary in one small module
5. `libs/eventflow/`, `libs/eventing/` and `libs/eventbus/` — why events cannot be lost, and how they travel; then `core/orchestrator/` and `core/course/handlers/internalapi/` — where the workflows run and the steps they call
6. `docs/plans/microservices-split.md` — how the services divide, and the one rule that keeps dual writes out
7. `docs/adr/` — why things are as they are, in chronological order

### 22.4 Concepts worth understanding before changing anything

- **Why events are published by workflows** — the dual-write problem, §6.1, and §6.2
- **Why consumers must be idempotent** — at-least-once delivery, §6.6
- **Which data is strongly consistent and which is eventual** — §3
- **Why Temporal runs publishing (orchestration) and every event-producing write (reliable publication)** — §7.3
- **Why `sync.Mutex` does not work across replicas** — §10.3

These five are the ones that, misunderstood, produce changes that look correct and are not.

### 22.5 First contributions

Ordered by how much of the system they require understanding: add a filter to the catalogue (repository plus handler) → add a field to an event and its consumers (schema evolution in practice) → add a scheduled reconciliation job (Asynq and the analytics model) → add a publishing activity (Temporal, idempotency, the activity graph; an activity is an HTTP call to a step in the owning service's `internalapi`).

### 22.6 Working agreements

Every non-trivial decision gets an ADR. Every schema change is a migration with a down path. Every new event schema passes the compatibility check. Every concurrent path has a concurrency test. Boundaries are enforced by the module graph, the link-graph guard and `depguard` inside `core/course` — if one fails, the dependency is wrong, not the guard.

---

## 23. Glossary

| Term | Meaning |
|---|---|
| Aggregate | An entity that is a consistency boundary — course, enrollment |
| At-least-once | Delivery that may duplicate but will not lose. Requires idempotent consumers |
| Backpressure | Bounding intake so a fast producer cannot overwhelm a slow consumer |
| Blue-green (content) | Building a new version alongside the live one and swapping atomically |
| CQRS | Separating the write model from read models optimised for querying |
| Dead letter | Where a message goes after exhausting retries, for inspection and replay |
| Dual write | Writing to two systems without a shared transaction. The defect workflow-first publication prevents |
| Durable execution | Workflow state persisted so it survives process death mid-sequence (Temporal) |
| Eventual consistency | A derived view that converges on the source of truth after a delay |
| Head-of-line blocking | One stuck item preventing progress on everything behind it |
| Idempotency | An operation that can be applied repeatedly with the same result |
| Keyset pagination | Paging by a sort-key cursor rather than an offset. Constant cost at any depth |
| Mirror table | A service's own event-fed copy of the few fields it needs from another service's data, so it never queries across a schema boundary (for example `course.instructor_mirror`) |
| Workflow-first publication | Starting a Temporal workflow before anything is committed; its first step changes the database, and its last step hands the event to a detached publish workflow that retries without an attempt limit (§6.2) |
| Orchestrator | `orchestrator-worker`: the process that hosts every workflow and activity, calls the services' internal APIs and publishes the events; it has no database access (ADR-0039) |
| Internal API | The unpublished listener of `course-api` and `identity-api` that serves the steps the orchestrator calls, behind a signed service token (ADR-0039) |
| Payload codec | The AES-256-GCM encryption of every Temporal payload, so the Temporal UI shows ciphertext (ADR-0038, §11.8) |
| Pending user | A user saved at signup before the registration workflow has activated it; it cannot log in, and a sweeper activates stragglers (ADR-0038) |
| `flow_results` | A table holding the committed result of a workflow database step, so a retried step changes nothing twice (§5.3.5) |
| Park | To record an event a consumer has given up on in MongoDB `failed_events`, so it can be inspected and replayed (the dead-letter store) |
| Read model | A denormalised projection built for a specific query |
| Replay | Reprocessing historical events to rebuild a read model |
| Retry topic | `retry.<consumer>`: the Kafka topic a consumer group also reads, where a replayed event is republished |
| Saga | A multi-step process with compensating actions instead of a distributed transaction |
| System of record | The authoritative store. Here, PostgreSQL |

---

## 24. ADR index

ADRs record decisions as point-in-time events with their context intact. This RFC describes the system as it currently stands; the ADRs describe how it got there. A superseded ADR is kept and marked, never deleted: in the ADR file it moves to the section LEGACY OR NOT ACCEPTED, with its number.

| ADR | Title | Section |
|---|---|---|
| 0001 | Modular monolith inside each service (the system is five independently deployable services, 0033, 0036) | §4.1, §19.1 |
| 0002 | PostgreSQL as the single system of record | §5.1 |
| 0003 | Course content in PostgreSQL with JSONB, not MongoDB | §5.5 |
| 0004 | MongoDB for event archive and audit only (read-path amendment 2026-11-27) | §3.4, §5.1, §5.4, §19.9 |
| 0005 | UUIDv7 for primary keys | §5.2 |
| 0007 | Topic per aggregate; partition by aggregate ID | §6.5 |
| 0008 | Protobuf with Schema Registry, BACKWARD compatibility | §6.8 |
| 0010 | Immutable course versions with blue-green promotion | §7.2 |
| 0011 | `lesson_key` stable across versions | §5.3.3 |
| 0012 | Row-level locking for enrollment limits | §8.1 |
| 0013 | Asynq over RabbitMQ (Redis-wipe amendment 2026-11-27) | §5.7, §6.7, §19.3 |
| 0014 | Kafka to Asynq handoff for notifications only | §6.7 |
| 0015 | JWT with rotating refresh tokens | §11.2 |
| 0016 | PostgreSQL full-text search over a dedicated engine | §19.2 |
| 0017 | Analytics aggregates in PostgreSQL with scheduled reconciliation | §9.3 |
| 0018 | Compose profiles for tiered local development | §17.1 |
| 0019 | MinIO for learning-asset object storage | §2.3 (A1), §4.7 |
| 0020 | GCRA rate limiting over fixed-window counters | §5.7, §11.3 |
| 0022 | Separate API and worker binaries, per service (extended by 0026 and 0033) | §4.2 |
| 0023 | Split cmd/api into identity-api, course-api, analytics-api | §4.2 |
| 0024 | Schema-per-service within one shared database (the `platform` schema superseded by 0033) | §5.3 |
| 0025 | Course publishing as a Temporal workflow (M2) | §5.6, §7.4 |
| 0026 | One Go module per service and per shared library | §4.1, §4.2, §4.4 |
| 0028 | Publish claims the version before starting the workflow | §7.5 |
| 0029 | The Kafka consumer contract: the same handlers run through `Deliver` (0033, 0037) | §6.2, §6.3 |
| 0030 | Event contracts: Protobuf, generated code, and client library selection | §6.4, §6.8 |
| 0031 | MongoDB archive, dead-letter parking, and replay (held-park amendment 2026-11-27) | §5.4, §6.9 |
| 0032 | Observability in Week 3: trace context through the event envelope | §12 |
| 0033 | Independent services: per-service idempotency tables, Kafka-only integration, per-service roles (the outbox points amended by 0037) | §4.1, §4.2, §4.4, §5.3.5, §6 |
| 0034 | The audit service: archive, dead-letter store, and replay as republish | §6.9 |
| 0036 | Publish workflow runs in course-worker; one task queue (queue renamed by 0037) | §7.4, §7.6 |
| 0037 | Events are published by Temporal workflows; the outbox and relay are removed (Accepted, implemented 2026-12-10) | §6, §7.3, §13.4 |
| 0038 | API-level changes from the supervisor's review: 202 for the slow flows, a pending user at signup, an encrypted payload codec (Accepted 2026-12-11, not yet implemented) | §3.4, §6.2, §8, §11.8 |
| 0039 | Workflow activities call each service's internal API; one thin orchestrator worker (Accepted 2026-12-11, not yet implemented) | §4.2, §4.5, §7.6 |

### LEGACY OR NOT ACCEPTED

Superseded or removed decisions, kept with their numbers in the ADR file. `(legacy part)` means the decision still holds in part and the part that holds is in the table above.

| ADR | Title | Section |
|---|---|---|
| 0001 | Modular monolith as one binary with two run modes (legacy part; superseded by 0026, 0033) | §4.1 |
| 0006 | Transactional outbox for event publication (superseded by 0037) | §6.2 |
| 0009 | Temporal for publishing only (superseded by 0037) | §7.3 |
| 0021 | In-process outbox relay with a worker pool, ahead of Kafka (superseded by 0037 and 0033) | §6.3, §21.0 |
| 0022 | Separate API and worker binaries over one shared codebase and database (legacy part; superseded by 0033) | §4.2 |
| 0027 | The relay holds each row's claim through handling (superseded by 0037) | §6.3 |
| 0029 | Two event transports behind one seam: in-process and Kafka (legacy part; superseded by 0033, 0037) | §6.2, §6.3 |
| 0035 | The publishing service: workflows and activities on separate task queues (superseded by 0036) | §7.4, §7.6 |

---

## Appendix A — Requirements traceability

Maps each requirement in the commissioning brief to the section addressing it. The PRD carries the full matrix down to test cases.

| Requirement | Section |
|---|---|
| FR-1 Course & user management | §5.3.1–5.3.4, §8 |
| — Duplicate enrollments | §5.3.4, §8.1 |
| — Enrollment limits | §8.1 |
| — Prerequisites | §5.3.4, §8.1 |
| — Enrollment history | §8.2, §16 |
| FR-2 Publishing workflow | §7 |
| — Metadata validation | §7.4 |
| — Asset verification | §7.4, §11.7 |
| — Search index update | §5.3.6, §7.4 |
| — Cache refresh | §5.6, §7.4 |
| — Analytics initialisation | §7.4, §9.2 (the analytics consumer creates the row from `course.course_published`) |
| — Mark Ready on completion | §7.2, §7.4 |
| — Partial failures do not corrupt | §7.2, §7.4 |
| FR-3 Enrollment workflow | §8.1 |
| — High volume | §13.2 |
| — Idempotency | §5.3.5, §6.6, §8.1 |
| — Backpressure | §10.2, §10.4, §6.7 |
| — Failure recovery | §6.9, §14.2 |
| — Concurrency without inconsistency | §8.1, §10 |
| FR-4 Distributed & event-driven | §6 |
| — Independent of user requests | §3.4 |
| — Traceable and recoverable | §12.2, §14.2 |
| — Graceful failure | §6.9, §13.4 |
| — No duplicate processing | §6.6 |
| — Workload spikes | §10.2 |
| FR-5 Analytics metrics (all nine) | §9.1 |
| FR-6 Observability & reliability | §12, §14 |
| — Separation of responsibilities | §4.3, §4.4 |
| — Monitoring and logging | §12.3, §12.4 |
| — Diagnose publishing failures | §7.4, §12.2 |
| — Diagnose enrollment failures | §12.2 |
| — Diagnose background tasks | §6.9, §12.3 |
| FR-7 Concurrency & performance | §10 |
| — Concurrent publishing | §10.1, §7.4 |
| — Goroutines, WaitGroups, channels, context | §10.1, §10.4, §10.5 |
| — Worker pools | §10.2 |
| — Graceful shutdown | §10.2 |
| — Retry and backpressure | §6.7, §6.9, §10.2 |
| — Shared resource synchronisation | §10.3 |
| — Mutex / RWMutex / atomic | §10.3 |
| — No races, deadlocks, leaks | §10.6, §18.7 |
| — Channel pipelines | §10.4 |
| — Context propagation | §10.5 |
| Tech stack — every listed technology | §4.7, §19 |
| PRD deliverable | `docs/prd/smartcourse-prd.md` |
| README, architecture diagram, setup, API overview | §17, repository root |
| Technical documentation | This document, §4–§12 |
| Design decisions, assumptions, trade-offs | §2.3, §19, §20, `docs/adr/` |

---

*End of RFC-001.*
