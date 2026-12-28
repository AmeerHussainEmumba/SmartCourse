# SmartCourse — Architecture Decision Records

| Field | Value |
|---|---|
| Status | Living document |
| Last updated | 2026-12-28 |
| Related | `smartcourse-rfc.md` |
| Audience | Engineers and reviewers who want to know why a design choice was made, what was rejected, and what would reverse it. Each record is meant to be read on its own; the RFC gives the surrounding design |

## Review status (2026-09-24)

> **Historical (pointer added 2026-11-30).** This section describes the state of ADR-0001 to ADR-0018 on 2026-09-24 and is kept as written. The current status of every record is in the index below and in each record's `Status` line; later changes are dated notes and amendments inside the records.

ADR-0001 through ADR-0018 were drafted and marked `Accepted` the same day, with no review cycle, and were reset to `Proposed` pending a joint technical review. That review is now complete. Six concrete issues were raised and resolved: MongoDB's role (ADR-0004, confirmed as designed — see note below), JWT revocation on privilege changes (ADR-0015 addendum), a missing password-reset/email-verification surface (RFC §5.3.1, §15.2; `differences-from-requirements.md` DR-008), an unstated CSRF/CORS posture (RFC §11.9), fixed-window rate limiting's boundary-burst flaw (ADR-0020, new), and an unaudited lock-ordering claim in ADR-0012 (addendum + RFC §8.5). The remaining ADRs were reviewed with no issues found. All are now `Accepted`. Ratification isn't permanent, though — any ADR can still be reopened and superseded as implementation surfaces new information; `Accepted` here means "reviewed and current," not "closed to discussion."

**On ADR-0001 and team size:** its context section mentions solo delivery as a feasibility factor, but the decision's actual determining factor is stated as enrollment's need for a local transaction — independent of headcount. Per direction from the product owner, team size is deliberately not a load-bearing input to architecture decisions here; the modular monolith stands on transactional integrity and avoiding unnecessary distributed-system complexity, which holds regardless of whether this is built by one engineer or ten.

## How to use this document

An ADR records a decision **as a point-in-time event, with its context intact**. The RFC describes the system as it currently stands; this document describes how it came to stand that way.

The distinction matters when something changes. Six months from now, a contributor looking at an unexpected design choice needs to know whether it was reasoned or accidental, and what was already tried. An RFC edited in place loses that; an ADR preserves it.

**Rules for this document:**

- A decision is never edited to reflect a reversal. It is marked `Superseded by ADR-NNNN`, a new record is appended, and the old record moves to LEGACY OR NOT ACCEPTED with its number and text intact.
- `Reversal trigger` states the observable condition that should prompt revisiting. A decision without one is an assertion; a decision with one is a position.
- Options that were considered and rejected stay in the record. The rejected option is often the more useful half.
- New decisions during implementation get a new ADR. The register is expected to grow.
- Paths in records dated before ADR-0026 (`internal/...`, `cmd/...`, `internal/platform/...`) describe the layout at the time of the decision. Since ADR-0026 they live under `services/`, `libs/` and `tools/`; see `core/README.md`.
- Records dated before ADR-0033 (2026-11-25) that mention `services/worker`, `cmd/worker`, `platform.outbox` or a shared worker describe the layout at the time; since ADR-0033 there is no `services/worker` and each service has its own outbox. See `docs/plans/microservices-split.md`.
- Records that mention the outbox, the relay, `libs/outbox` or `libs/relay` (in the live list or in LEGACY OR NOT ACCEPTED) describe the design before ADR-0037 (2026-12-09): there is no outbox or relay now (events are published by Temporal workflows) and `libs/relay` is `libs/eventing`.

- Records superseded by ADR-0040 to ADR-0047 (schema redesign, 2026-12-18) are marked in their `Status` line and in the index but have not been moved to LEGACY OR NOT ACCEPTED yet.

**Statuses:** `Accepted` · `Superseded by ADR-NNNN` · `Deprecated` · `Proposed`

**Live and legacy (2026-12-10).** The index and the records below are the live decisions: everything still in force. A decision that was superseded or deprecated, or was never accepted, is moved with its number and its text to the section **LEGACY OR NOT ACCEPTED** at the end of the register (before the template), and ends with one line, `Why it is legacy:`. When only part of a decision still holds, that part stays in the live list, rewritten to say only what holds, and the dead part moves as `ADR-NNNN (legacy part)`. Read the legacy section only to learn why a solution was dropped. The qualified status forms below describe the records as they were before the move; a record with a `Superseded` status is now in the legacy section.

Values actually used in the index and in the `Status` lines (note added 2026-11-30; the four above remain the formal set, the rest are qualified forms of them):

- `Accepted (project owner, <date>)`: accepted, with who and when.
- `Accepted — amended by ADR-NNNN` or `Accepted — <what> amended <date>`: still in force; a later record or a dated amendment changed one mechanism. The original text is kept.
- `Accepted — extended by ADR-NNNN`: still in force; a later record builds on it.
- `Accepted for <scope> only` (for example `Accepted for the relay pool only`): the decision stands for the named part only; the rest is closed by a later record.
- `Superseded in part by ADR-NNNN`: some of the decision is replaced; the rest stands.
- `Superseded in substance by ADR-NNNN`: the decision's main effect is replaced, while a smaller part survives (for example ADR-0001: each service stays a modular monolith).
- `Superseded by ADR-NNNN`: fully replaced.

The status text in the index is a summary; the record's `Status` line and its dated notes are authoritative.

### Index

| ADR | Title | Status | RFC |
|---|---|---|---|
| [0001](#adr-0001--modular-monolith-over-microservices) | Modular monolith over microservices | Accepted: the structure inside each service (the system is six services, ADR-0033) | §4.1, §19.1 |
| [0002](#adr-0002--postgresql-as-the-single-system-of-record) | PostgreSQL as the single system of record | Accepted | §5.1 |
| [0003](#adr-0003--course-content-in-postgresql-with-jsonb) | Course content in PostgreSQL with JSONB | Accepted | §5.5 |
| [0004](#adr-0004--mongodb-for-event-archive-and-audit-only) | MongoDB for event archive and audit only | Accepted | §3.4, §5.1, §5.4, §19.9 |
| [0005](#adr-0005--uuidv7-for-primary-keys) | UUIDv7 for primary keys | Accepted | §5.2 |
| [0007](#adr-0007--topic-per-aggregate-partition-by-aggregate-id) | Topic per aggregate, partition by aggregate ID | Accepted; the `course_id` key of `enrollment.events` superseded by the redesign (keyed by `enrollment_id`) | §6.5 |
| [0008](#adr-0008--protobuf-with-schema-registry-backward-compatibility) | Protobuf with Schema Registry, BACKWARD compatibility | Accepted | §6.8 |
| [0010](#adr-0010--immutable-course-versions-with-blue-green-promotion) | Immutable course versions with blue-green promotion | Accepted; superseded in part by ADR-0040 (two slots, no pointers) | §7.2 |
| [0011](#adr-0011--lesson_key-stable-across-versions) | `lesson_key` stable across versions | Accepted | §5.3.3 |
| [0012](#adr-0012--row-level-locking-for-enrollment-limits) | Row-level locking for enrollment limits | Accepted — amended by ADR-0040 | §8.1 |
| [0013](#adr-0013--asynq-over-rabbitmq) | Asynq over RabbitMQ | Accepted — amended by ADR-0045 | §5.7, §6.7, §19.3 |
| [0014](#adr-0014--kafka-to-asynq-handoff-for-notifications-only) | Kafka to Asynq handoff for notifications only | Accepted | §6.7 |
| [0015](#adr-0015--jwt-access-tokens-with-rotating-refresh-tokens) | JWT access tokens with rotating refresh tokens | Superseded in part by ADR-0042 (the `token_version` addendum and statelessness) | §11.2 |
| [0016](#adr-0016--postgresql-full-text-search-over-a-dedicated-engine) | PostgreSQL full-text search over a dedicated engine | Accepted; superseded in part by ADR-0040 (no separate index table) | §19.2 |
| [0017](#adr-0017--analytics-aggregates-in-postgresql-with-scheduled-reconciliation) | Analytics aggregates in PostgreSQL with scheduled reconciliation | Superseded by ADR-0043 and ADR-0044 | §9.3 |
| [0018](#adr-0018--docker-compose-profiles-for-tiered-local-development) | Docker Compose profiles for tiered local development | Accepted | §17.1 |
| [0019](#adr-0019--minio-for-learning-asset-object-storage) | MinIO for learning-asset object storage | Accepted — image source amended 2026-11-25 (`pgsty/minio` fork) | §2.3 (A1), §4.7 |
| [0020](#adr-0020--gcra-rate-limiting-over-fixed-window-counters) | GCRA rate limiting over fixed-window counters | Accepted | §5.7, §11.3 |
| [0022](#adr-0022--separate-api-and-worker-binaries-one-shared-codebase-and-database) | Separate API and worker binaries, one shared codebase and database | Accepted: separate API and worker binaries, per service (ADR-0033) | §4.2 |
| [0023](#adr-0023--split-cmdapi-into-identity-api-course-api-and-analytics-api) | Split cmd/api into identity-api, course-api, and analytics-api | Accepted — extended by ADR-0026 | §4.2 |
| [0024](#adr-0024--schema-per-service-within-one-shared-database) | Schema-per-service within one shared database | Accepted — deferred `go.mod` item resolved by ADR-0026; superseded in part by ADR-0033 (`platform` schema removed), ADR-0040 and ADR-0041 | §5.3 |
| [0025](#adr-0025--course-publishing-as-a-temporal-workflow-m2) | Course publishing as a Temporal workflow (M2) | Accepted — amended by ADR-0028; its 2026-11-29 repair-job amendment superseded by ADR-0040 | §5.6, §7.4 |
| [0026](#adr-0026--one-go-module-per-service-and-per-shared-library) | One Go module per service and per shared library | Accepted — superseded in part by ADR-0033 (the worker's coupling) | §4.1, §4.2, §4.4 |
| [0028](#adr-0028--publish-claims-the-version-before-starting-the-workflow) | Publish claims the version before starting the workflow | Accepted | §7.5 |
| [0029](#adr-0029--two-event-transports-behind-one-seam-in-process-and-kafka) | Two event transports behind one seam: in-process and Kafka | Accepted: the Kafka consumer contract (ADR-0033, ADR-0037); `processed_events` superseded in part by ADR-0041 | §6.2, §6.3 |
| [0030](#adr-0030--event-contracts-protobuf-generated-code-and-client-library-selection) | Event contracts: Protobuf, generated code, and client library selection | Accepted (project owner, 2026-11-26) | §6.4, §6.8 |
| [0031](#adr-0031--mongodb-archive-dead-letter-parking-and-replay) | MongoDB archive, dead-letter parking, and replay | Accepted (project owner, 2026-11-26); the identity relay's give-up path was wired to the sink on 2026-11-29, see the amendment of that date; retention amended by ADR-0047 | §5.4, §6.9 |
| [0032](#adr-0032--observability-in-week-3-trace-context-through-the-event-envelope) | Observability in Week 3: trace context through the event envelope | Accepted (project owner, 2026-11-26) | §12 |
| [0033](#adr-0033--independent-services-per-service-outbox-and-idempotency-tables-kafka-only-integration-per-service-roles) | Independent services: per-service outbox and idempotency tables, Kafka-only integration, per-service roles | Accepted; the outbox points amended by ADR-0037; `processed_events` superseded in part by ADR-0041 | §4.1, §4.2, §4.4, §5.3.5, §6 |
| [0034](#adr-0034--the-audit-service-archive-dead-letter-store-and-replay-as-republish) | The audit service: archive, dead-letter store, and replay as republish | Accepted — amended by ADR-0041 and ADR-0047 | §6.9 |
| [0036](#adr-0036--publish-workflow-runs-in-course-worker-one-task-queue) | Publish workflow runs in course-worker; one task queue | Accepted; where the workflows run superseded by ADR-0039 (legacy part below) | §7.4, §7.6 |
| [0037](#adr-0037--events-are-published-by-temporal-workflows-the-outbox-and-relay-are-removed) | Events are published by Temporal workflows; the outbox and relay are removed | Accepted; queues, activity caps and the producer moved to the orchestrator by ADR-0039 (legacy part below); the bounded wait superseded by ADR-0048 | §6, §7 |
| [0038](#adr-0038--api-level-changes-from-the-supervisors-review-202-for-the-slow-flows-a-pending-user-at-signup-an-encrypted-payload-codec) | API-level changes from the supervisor's review: 202 for the slow flows, a pending user at signup, an encrypted payload codec | Accepted, implemented (2026-12-12); superseded in part by ADR-0040 (enroll answer, signup); its status read through Temporal is extended to every 202 flow by ADR-0048 | §7, §8, §11 |
| [0039](#adr-0039--workflow-activities-call-each-services-internal-api-one-thin-orchestrator-worker) | Workflow activities call each service's internal API; one thin orchestrator worker | Accepted, implemented (2026-12-12); amended 2026-12-18 (per-service keys, request-bound tokens) | §4, §7 |
| [0040](#adr-0040--schema-redesign-fresh-migrations-a-roles-table-sessions-without-stored-expiry) | Schema redesign: fresh migrations, a roles table, sessions without stored expiry | Accepted, implemented (redesign PRs 1 to 11); the enroll answer and the waits superseded by ADR-0048 | §5.3, §8, §11.2 |
| [0041](#adr-0041--no-processed_events-consumers-are-idempotent-by-their-own-keys) | No `processed_events`: consumers are idempotent by their own keys | Accepted, implemented | §6.6 |
| [0042](#adr-0042--authorization-entries-in-redis-instead-of-token_version) | Authorization entries in Redis instead of `token_version` | Accepted, implemented | §11.2, §11.4 |
| [0043](#adr-0043--a-twice-daily-stats-check-replaces-the-per-minute-reconcilers) | A twice-daily stats check replaces the per-minute reconcilers | Accepted, implemented | §9 |
| [0044](#adr-0044--analytics-figures-counted-on-read-cached-for-10-seconds) | Analytics figures counted on read, cached for 10 seconds | Accepted, implemented | §9 |
| [0045](#adr-0045--three-redis-instances-auth-queues-and-rate-limits-cache) | Three Redis instances: auth, queues and rate limits, cache | Accepted, implemented | §5.7 |
| [0046](#adr-0046--pgbouncer-in-transaction-pooling-mode) | PgBouncer in transaction pooling mode | Accepted, implemented | §13.3 |
| [0047](#adr-0047--audit-retention-archive-90-days-audit_log-120-days-replay-limit-89-days) | Audit retention: archive 90 days, `audit_log` 120 days, replay limit 89 days | Accepted, implemented | §5.4, §16 |
| [0048](#adr-0048--every-call-that-starts-a-workflow-answers-202-with-a-location-status-reads-answer-200) | Every call that starts a workflow answers 202 with a Location; status reads answer 200 | Accepted (project owner, 2026-12-28) | §3.4, §6.2, §8 |

### Index: LEGACY OR NOT ACCEPTED

Entries keep their numbers and are at the end of the register. `(legacy part)` means the decision still holds in part: the part that holds is in the table above.

| ADR | Title | Status | RFC |
|---|---|---|---|
| [0001](#adr-0001-legacy-part--modular-monolith-as-one-binary-with-two-run-modes) | Modular monolith as one binary with two run modes (legacy part) | Superseded in substance by ADR-0033 and ADR-0026 | §4.1 |
| [0006](#adr-0006--transactional-outbox-for-event-publication) | Transactional outbox for event publication | Superseded by ADR-0037 | §6.2 |
| [0009](#adr-0009--temporal-for-publishing-only) | Temporal for publishing only | Superseded by ADR-0037 | §7.3 |
| [0021](#adr-0021--in-process-outbox-relay-with-a-worker-pool-ahead-of-kafka) | In-process outbox relay with a worker pool, ahead of Kafka | Superseded by ADR-0037 (the in-process path by ADR-0033) | §6.3, §21.0 |
| [0022](#adr-0022-legacy-part--separate-api-and-worker-binaries-over-one-shared-codebase-and-database) | Separate API and worker binaries over one shared codebase and database (legacy part) | Superseded in part by ADR-0033 | §4.2 |
| [0027](#adr-0027--the-relay-holds-each-rows-claim-through-handling) | The relay holds each row's claim through handling | Superseded by ADR-0037 | §6.3 |
| [0029](#adr-0029-legacy-part--two-event-transports-behind-one-seam-in-process-and-kafka) | Two event transports behind one seam, in-process and Kafka (legacy part) | Superseded in substance by ADR-0033 and ADR-0037 | §6.2, §6.3 |
| [0035](#adr-0035--the-publishing-service-workflows-and-activities-on-separate-task-queues) | The publishing service: workflows and activities on separate task queues | Superseded by ADR-0036 | §7.4, §7.6 |
| [0036](#adr-0036-legacy-part--publish-workflow-runs-in-course-worker-one-task-queue) | Publish workflow runs in course-worker; one task queue (legacy part) | Superseded in part by ADR-0039 | §7.4, §7.6 |
| [0037](#adr-0037-legacy-part--events-are-published-by-temporal-workflows-the-outbox-and-relay-are-removed) | Events are published by Temporal workflows (legacy part: queues, caps, producer in the service workers) | Superseded in part by ADR-0039 | §6, §7 |

---
## ADR-0001 — Modular monolith over microservices

**Status:** Accepted (the structure inside each service; the system itself is six independently deployable services, ADR-0033) · **Date:** 2026-09-24 · **RFC:** §4.1

### Context

SmartCourse must support course management, publishing, enrollment, progress, analytics, notifications, search, and audit. The brief emphasises scalable architecture and clear separation of responsibilities, which is often read as a mandate for microservices. Enrollment is the case that decides it: it writes an enrollment, initialises progress and updates a counter, atomically.

### Options

**A. Modular monolith.** Enforced internal boundaries inside a service, horizontally scalable as stateless replicas.

**B. Microservices.** One deployable per domain module, communicating over the network.

**C. Monolith with no internal boundaries.** Fastest to write, and the thing both other options exist to avoid.

### Decision

**Option A, applied inside each service.** Code in a service is a modular monolith: domain modules with enforced boundaries, deployed as that service's binaries. `course`, `enrollment` and `progress` stay together in one service and one database transaction, because splitting them would turn enrollment into a distributed saga with compensation, and neither independent scaling nor team autonomy pays for that (ADR-0012, ADR-0023). Services are split along transactional coupling, not one per module (ADR-0023, ADR-0033). The boundaries inside `core/course` are enforced by `depguard`; between services they are enforced by the module graph and per-service database roles (ADR-0026, ADR-0033).

Option B is rejected for the enrollment case above. Option C is rejected because "clear separation of responsibilities" is an explicit evaluation criterion, and because a monolith without boundaries cannot be extracted later at any reasonable cost.

### Consequences

**Positive.** Transactional integrity where it matters. Extraction later means swapping an in-process implementation for an RPC client behind an interface that already exists.

**Negative.** No failure isolation inside a service: a runaway goroutine degrades the whole process. Mitigated by bounded concurrency (RFC §10.2), not eliminated. `course`, `enrollment` and `progress` scale together. Boundary discipline inside `core/course` depends on the lint rule holding; if it is disabled, erosion is silent.

### Reversal trigger

Multiple teams requiring independent deploy cadence, or one module's resource profile diverging sharply enough that co-scaling becomes wasteful.

The original record, written when the system was one binary with two run modes, is kept as [ADR-0001 (legacy part)](#adr-0001-legacy-part--modular-monolith-as-one-binary-with-two-run-modes).

---

## ADR-0002 — PostgreSQL as the single system of record

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §5.1

### Context

The stack offers PostgreSQL, MongoDB, and Redis. The brief demands high consistency and accuracy across all data models while also requiring an event-driven architecture. Without a designated authority, "which store is right?" becomes unanswerable during an incident — which is precisely the condition the brief describes as its existing problem.

### Options

**A. PostgreSQL authoritative; other stores derived.**

**B. Polyglot persistence by domain** — each store owns different entities outright.

**C. Event log as the source of truth**, all stores as projections (full event sourcing).

### Decision

**Option A.** PostgreSQL holds all transactional state. Redis and MongoDB hold derived or append-only data and are never consulted to answer "what is true".

Option B is what produces the inconsistency the project exists to fix: with no single authority, two stores disagreeing has no resolution procedure. Option C is intellectually attractive and disproportionate here — event sourcing imposes projection rebuilds, snapshotting, and versioned event replay on a team of one, to solve problems a relational database with an outbox already solves.

### Consequences

**Positive.** An unambiguous answer to "what is true". Every derived store is rebuildable from Postgres. Constraints enforce invariants at the storage layer rather than in application code that races.

**Negative.** Single point of failure — Postgres down is a full outage, accepted for this phase. Single primary is the scaling ceiling; read replicas are the documented next step (RFC §13.3).

### Reversal trigger

Write throughput exceeding a single primary, at which point sharding or a different topology is required — a much larger change than this record anticipates.

---

## ADR-0003 — Course content in PostgreSQL with JSONB

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §5.5

### Context

A course is a nested tree: course → modules → lessons, with lesson payloads that vary by type (video, text, PDF, link). This is the canonical shape for a document store, and MongoDB is in the stack. The question is whether the content tree should live there.

### Options

**A. PostgreSQL relational tables with a JSONB column** for type-specific lesson payloads.

**B. MongoDB** for the content tree; PostgreSQL for everything else.

**C. PostgreSQL, one JSONB blob per course version** holding the whole tree.

### Decision

**Option A.** Modules and lessons as relational rows; `lessons.content` as JSONB with a 64 KB check constraint.

The decision is made on access patterns rather than data shape. The course detail page — the most-requested authenticated page in a learning product — renders the outline **joined against this student's per-lesson completion and enrollment status**. Under Option B that becomes a cross-store join stitched in application code: two round trips, no referential integrity between lesson and progress, and a partial-failure mode on the hottest page in the product.

Option C loses per-lesson addressability, which progress tracking and the lesson player both need.

JSONB supplies the flexibility that motivated MongoDB — differing payloads per lesson type — while `lesson_key` stays joinable to `lesson_progress` and enforceable by constraints.

### Consequences

**Positive.** Content and progress join in one indexed query. Referential integrity across the tree. One store to back up and reason about. Flexible payloads retained.

**Negative.** Deeply nested or structurally queried content would be awkward. Copy-on-write versioning duplicates the tree per version — acceptable at tens of lessons per course, and bounded by version pruning (RFC §16).

### Reversal trigger

Lesson payloads becoming deeply nested and queried by internal structure, or content volume where version duplication becomes a storage problem.

---

## ADR-0004 — MongoDB for event archive and audit only

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §5.4, §19.9

### Context

MongoDB appears in the specified stack with no stated purpose. The governing principle for this project is that a technology is included only if some requirement is best served by it — presence in the stack is permission, not obligation. Audit and event-history querying were subsequently confirmed as genuine product requirements (RFC assumption A10).

### Options

**A. MongoDB for event archive, audit log, and failure forensics.**

**B. MongoDB for analytics read models** (the initial proposal in design discussion).

**C. Omit MongoDB**; keep events in a partitioned PostgreSQL table.

### Decision

**Option A**, with the constraint that MongoDB is write-only from the application's perspective and read-only from the operator's. No synchronous user-facing request path reads from it.

Option B was proposed and then withdrawn on examination. The ten required metrics are small, structured, and relational; PostgreSQL serves them with ordinary indexed queries and can recompute them from source tables in the same database, which is what makes reconciliation possible (ADR-0017). Putting them in MongoDB would have been reaching for a tool because it was available — the reasoning this project's constraints explicitly rule out.

Option C is defensible and was seriously considered. It loses on two counts: events across all topics have structurally different payloads, so in PostgreSQL they become JSONB blobs in one wide table, which is MongoDB's model with extra steps; and lesson-completion events are the highest-volume stream in the system, so archiving them plus running audit and forensic queries against the OLTP primary puts analytical and archival load on the database serving enrollment transactions.

### Consequences

**Positive.** Archival and audit load isolated from the transactional primary. Heterogeneous documents stored naturally. Unbounded growth confined to a store where it costs nothing operationally. `failed_events` holds the payload and failure history, making the "Failed Events" metric actionable rather than a bare count.

**Negative.** A fourth datastore to run, back up, and understand. Cross-store consistency between the archive and Postgres is eventual. A contributor must learn where each kind of data lives.

### Reversal trigger

Audit ceasing to be a requirement, or observed event volume low enough that a partitioned PostgreSQL table demonstrably suffices.

### Amendment 2026-11-27 — the read path

"Write-only from the application's perspective, no synchronous user-facing request path reads from it" is not literally true of the built system. `audit-api` (admin role only) reads `failed_events` and the archive for the failed-events list, inspect and replay (ADR-0034), and `analytics-api` reads `failed_events` to serve the Failed Events metric. Both are admin or metrics paths, not paths a student or instructor request takes, and the decision stands in that sense: no learner-facing request depends on MongoDB, and an outage degrades the archiver, the failed-events view and that one metric. The constraint should be read as "no learner-facing path", not "no reads".

---

## ADR-0005 — UUIDv7 for primary keys

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §5.2

### Context

Every table needs a primary key strategy. The system must not leak business information through identifiers, must support IDs generated before insert (an event references an entity created in the same transaction), and must not degrade index performance as tables grow.

### Options

**A. `bigserial`.** **B. UUIDv4.** **C. UUIDv7.**

### Decision

**Option C**, stored as native `uuid` (16 bytes) rather than `varchar` (36 bytes with incorrect ordering semantics).

`bigserial` leaks record counts, is trivially enumerable, and requires a database round trip before the application knows the ID. UUIDv4 solves both but is randomly distributed, so inserts scatter across the B-tree causing page splits and index bloat at volume. UUIDv7 embeds a timestamp prefix, so inserts append and index locality is preserved, while remaining non-enumerable and application-generated.

The exception is the per-service `event_seq` sequence (`<schema>.event_seq`): it numbers events in the order their changes committed, and consumers use it to ignore a stale update (ADR-0037). It is a number, not a key.

### Consequences

**Positive.** No enumeration. No round trip before ID is known. Index locality comparable to a sequence. Natural rough time-ordering aids debugging.

**Negative.** 16 bytes against 8, which compounds across foreign keys and indexes. UUIDv7 requires a library (`google/uuid` v1.6+) rather than being native. Creation time is inferable from the ID — irrelevant for these entities.

### Reversal trigger

None anticipated. Changing this after data exists is a migration of every table and foreign key.

---

## ADR-0007 — Topic per aggregate, partition by aggregate ID

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §6.5

### Context

Kafka topic and partition design determines ordering guarantees and consumer scalability. It is difficult to change after consumers exist and offsets are committed.

### Options

**A. Topic per event type** — `student-enrolled`, `course-published`, and so on.

**B. Topic per aggregate** — `enrollment.events`, `course.events`.

**C. One topic for everything.**

### Decision

**Option B.** Four topics — `identity.events`, `course.events`, `enrollment.events`, `progress.events` — partitioned by aggregate ID.

Option A destroys ordering between related facts: `CourseCompleted` could be processed before the `LessonCompleted` that caused it, because they are on different topics with independent consumer progress. It also multiplies partitions and consumer group management. Option C creates a single scaling bottleneck and forces every consumer to filter events it does not care about.

Partitioning by aggregate ID guarantees ordering **per aggregate** — all events for one course arrive in order. No global ordering is assumed anywhere in the design, and consumers must tolerate seeing events for different aggregates out of relative order.

`enrollment.events` is keyed on `course_id` rather than `student_id`, so all enrollment activity for one course lands on one partition and per-course counter updates stay ordered.

> **Note (2026-12-18, schema redesign).** Superseded in this point: every event is now keyed by its aggregate id (`libs/eventbus`), and the enrollment events' aggregate is the enrollment, so `enrollment.events` is keyed by `enrollment_id`. Per-course counters no longer exist (figures are counted on read, ADR-0044) and mirrors guard by `event_seq` (ADR-0041), so nothing relies on one partition per course. The rest of this record stands.

### Consequences

**Positive.** Per-aggregate ordering where it matters. Consumers subscribe only to relevant topics. Partition count scales consumer parallelism. Replay of one aggregate type is possible independently.

**Negative.** A hot aggregate (a popular course during launch) concentrates on one partition. Cross-aggregate ordering must never be assumed — a constraint contributors need to know. Changing partition count later rehashes keys and breaks ordering during the transition.

### Reversal trigger

A single course generating enough enrollment volume to saturate one partition, which would require a composite key and the loss of strict per-course ordering.

---

## ADR-0008 — Protobuf with Schema Registry, BACKWARD compatibility

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §6.8

### Context

Confluent Schema Registry is in the stack. It is the heaviest optional component, and a versioned JSON envelope would function at this scale. Under the governing principle, it must be justified by a requirement or omitted.

### Options

**A. Protobuf + Schema Registry, `BACKWARD` compatibility.**

**B. Avro + Schema Registry.**

**C. JSON with a hand-rolled version field.**

### Decision

**Option A.**

Two requirements force it. First, **multiple independent consumers of the same event**: `StudentEnrolled` is read by analytics, notifications, and audit. Without registry enforcement, a producer-side field rename breaks three consumers silently at runtime, discovered later as wrong dashboard numbers — exactly the class of inconsistency this project exists to eliminate. The registry rejects an incompatible schema at publish time, in CI.

Second, **the archive is permanent** (ADR-0004). Events are retained in MongoDB indefinitely for audit. In several years those documents must still be interpretable, which requires the schema they were written against to be recorded and resolvable. Option C provides a version integer and no way to resolve it to a schema.

`BACKWARD` compatibility means new consumers can read old events — precisely what replay and archive reading require. Adding optional fields is permitted; removing or renaming required fields is not.

Protobuf over Avro for better Go code generation ergonomics, smaller payloads, and native registry support without Avro's tooling overhead. Generated code is committed so a contributor can build without running the toolchain.

### Consequences

**Positive.** Breaking changes fail in CI rather than in production. Compact payloads. Generated Go types give compile-time safety at both ends. The permanent archive stays interpretable. Schema evolution becomes an explicit, reviewed act.

**Negative.** An additional container. A code generation step in the build. Events are not human-readable in transit, so debugging needs a decoder. Contributors must learn the compatibility rules.

### Reversal trigger

None anticipated. Removing the registry after events are archived would make the archive progressively uninterpretable.

---

## ADR-0010 — Immutable course versions with blue-green promotion

**Status:** Accepted; superseded in part by ADR-0040 (2026-12-15: a course has at most two versions, `slot` live or draft, and promote swaps them; there are no version pointers or `superseded` versions) · **Date:** 2026-09-24 · **RFC:** §7.2

### Context

When an instructor updates an already-published course, the publishing workflow must run again. The naive model — a `status` column on `courses` moving to `publishing` — takes the course offline while validation runs, breaking students mid-lesson. The brief requires that partial failures must not corrupt the publishing workflow.

### Options

**A. Status on the course**, mutated in place during publish.

**B. Immutable versions** with an atomic pointer swap on success.

**C. Draft and published as two rows** with a boolean flag.

### Decision

**Option B.** `course_versions` holds immutable snapshots. `courses.published_version_id` is what students see; `courses.draft_version_id` is what is being edited. Publishing operates entirely on the draft. Only on full success does a single transaction swap the published pointer, mark the previous version `superseded`, and clear the draft pointer.

This is blue-green deployment applied to content. A failed publish leaves the live version untouched — the instructor sees an error, students see nothing. `PromoteVersion` is the final activity and the only one whose effect students can observe.

A partial unique index (`idx_one_draft_per_course`) makes concurrent publish attempts on the same course impossible at the storage layer rather than relying on an application check that races.

### Consequences

**Positive.** Zero-downtime updates. Partial failure is structurally harmless rather than handled. Version history for audit. Rollback is a pointer swap. Concurrent publishes prevented by the database.

**Negative.** Content is duplicated per version (bounded by pruning, RFC §16). Two pointer columns to reason about. Progress must be keyed on something stable across versions, which is ADR-0011 — a consequence that is easy to miss and expensive to discover late.

### Reversal trigger

Courses large enough that per-version duplication becomes a storage problem, which would push toward shared content rows with version ranges.

---

## ADR-0011 — `lesson_key` stable across versions

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §5.3.3

### Context

A direct consequence of ADR-0010. Because versions are immutable, republishing a course creates new `modules` and `lessons` rows with new primary keys. If `lesson_progress` referenced `lessons.id`, every student's progress would be orphaned the moment an instructor republished.

This failure surfaces only on the second publish of a course that already has enrolled students — which is to say, in production rather than in testing.

### Options

**A. Progress references `lessons.id`.**

**B. Progress references a stable `lesson_key`** carried forward when a version is cloned.

**C. Migrate progress rows** to the new lesson IDs during promotion.

### Decision

**Option B.** Every lesson carries a `lesson_key` (UUID) that is stable across versions, unique within its module. Cloning a version copies the key. `lesson_progress` is keyed on `(enrollment_id, lesson_key)`.

New lessons get a new key. Deleted lessons leave orphaned progress rows, which are simply not displayed — cheaper and safer than deleting student data on a content edit.

Option C is a migration inside the promotion transaction, scaling with enrollment count. For a popular course that makes promotion slow and lock-heavy at exactly the wrong moment.

### Consequences

**Positive.** Progress survives republication. Promotion stays O(1) regardless of enrollment count. Renaming or reordering a lesson preserves its completion state.

**Negative.** Two identifiers per lesson, which needs explaining to contributors. Orphaned progress rows accumulate for deleted lessons. Completion percentage is computed against the current version's lesson set, so adding lessons can move a completed student back to incomplete — correct behaviour, but visible.

### Reversal trigger

None. This is a correctness requirement of ADR-0010, not a preference.

---

## ADR-0012 — Row-level locking for enrollment limits

**Status:** Accepted — amended by ADR-0040 (enroll takes the course's shared advisory lock; the course row is locked only when a seat limit is set) · **Date:** 2026-09-24 · **RFC:** §8.1

### Context

Courses may have an enrollment limit. Under PostgreSQL's default `READ COMMITTED` isolation, two concurrent transactions both reading `enrollment_count = 49` against a limit of 50 will both pass the check and both insert. The limit is silently violated, with no error raised anywhere.

This passes every manual test and fails under any real concurrency. The brief explicitly requires concurrent processing without data inconsistency.

### Options

**A. Application-level check** before insert.

**B. `SELECT … FOR UPDATE`** on the course row inside the transaction.

**C. `CHECK` constraint** with an atomic increment.

**D. `SERIALIZABLE` isolation** with retry.

### Decision

**Option B.** The enrollment transaction locks the course row before reading the count, so concurrent enrollments serialise on that row. The lock is held for microseconds.

Option A is the bug. Option C works and produces an opaque constraint violation rather than a meaningful "course is full" error, and cannot express prerequisite checks in the same breath. Option D is correct but imposes serialization-failure retry handling on every transaction in the system to solve one contended row — too broad an instrument.

Verified by an explicit concurrency test: N goroutines enrolling simultaneously, asserting the count never exceeds the limit. This is the single most valuable test in the suite, because the failure it catches is invisible to functional testing.

### Consequences

**Positive.** Correct under any concurrency level. Clear, mappable errors. The same lock covers the count check, prerequisite validation, and counter increment atomically.

**Negative.** Enrollments to the same course serialise, so a launch spike on one course is rate-limited by lock contention on one row. Acceptable — a few milliseconds per enrollment, and correctness is not negotiable here. Lock ordering must stay consistent across transactions to avoid deadlock; the course row is always locked first.

### Reversal trigger

Lock contention on a single course becoming a measured bottleneck, which would push toward a reservation pattern with a separate seat-allocation table.

### Addendum — lock ordering made explicit (2026-09-24)

"The course row is always locked first," above, was true in intent but hadn't been checked against every transaction that touches both `courses` and `enrollments`/`lesson_progress`. On audit, withdrawal (RFC §8.2) updated `enrollments` and then decremented `courses.enrollment_count` via a bare `UPDATE` — safe from a lost-update bug on its own (a single `UPDATE` statement takes its row lock atomically), but not visibly following the same explicit ordering as enrollment, which matters once a third transaction of this shape is added by someone who greps for the pattern to copy rather than rereads this ADR.

Fixed: withdrawal now opens with the same explicit `SELECT … FOR UPDATE` on `courses` as enrollment (RFC §8.2). RFC §8.5 adds a table auditing every current transaction against the rule, and is the place to extend — not just this paragraph — when a new transaction touches both tables (the flagged case being a future admin enrollment-override endpoint, not yet designed).

---

## ADR-0013 — Asynq over RabbitMQ

**Status:** Accepted — amended by ADR-0045 (Asynq runs on its own queues Redis) · **Date:** 2026-09-24 · **RFC:** §19.3

### Context

SmartCourse.md offers "Asynq (Redis-based) **or** RabbitMQ + native Go workers". The decision below stands on these options alone. The intended capability is queued background jobs with retry and scheduling.

### Options

**A. Asynq.** **B. RabbitMQ + native workers.** **C. Neither** — Kafka consumers only.

### Decision

**Option A.**

Redis is already deployed for caching, rate limiting, and counters, so Asynq adds no infrastructure. RabbitMQ's principal strength is flexible exchange and routing topologies — which is the one capability Kafka already provides here, so it would duplicate an existing capability while adding a broker to operate and monitor.

Asynq supplies precisely what Kafka lacks: delayed and periodic jobs, per-job exponential backoff, priority queues, and unique-task deduplication. It is Go-native, which fits the concurrency learning goals, and ships a monitoring UI that supports the observability deliverable.

Option C fails because Kafka has no delayed delivery, no scheduling, and no per-message retry without head-of-line blocking (ADR-0014).

**Honest counter-argument, recorded:** RabbitMQ is more common in polyglot enterprise environments and its dead-letter and routing model is richer. If the objective were breadth of exposure to message brokers rather than a lean design, RabbitMQ would be the stronger choice.

### Consequences

**Positive.** No new infrastructure. Go-native with typed handlers. Scheduling, retry, priorities, and deduplication out of the box. Monitoring UI included.

**Negative.** Redis becomes load-bearing for job durability as well as caching — a Redis loss now costs queued jobs, not just cache. Asynq is a smaller project than RabbitMQ with a narrower community. Non-Go consumers could not easily share the queue.

### Reversal trigger

Non-Go services needing to consume the same jobs, or routing requirements exceeding Asynq's model.

### Amendment 2026-11-27 — what a Redis wipe costs

Verified by reading the code and a local test of the container's persistence (see `docs/guides/local-stack.md`, "Redis persistence"); a Redis wipe has not been run against a live stack with the workers watching the recovery.

The Negative consequence above ("a Redis loss now costs queued jobs") is true for the queue but not for what the jobs protect. Notification deliveries are recorded in Postgres first, and `notification.EnqueuePending` re-enqueues any row still pending after five minutes, so a flush delays notifications and does not lose them. Periodic jobs (the reconciler, cleanups, the token-version re-seeder) are enqueued again by the next tick of the Asynq scheduler loop, so at most one run is lost. Asynq's uniqueness keys also live in Redis, so after a wipe a job can run twice; the jobs are meant to be idempotent, but I have not checked each one. Not audited: every other enqueue site.

---

## ADR-0014 — Kafka to Asynq handoff for notifications only

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §6.7

### Context

With both Kafka and Asynq present, a Kafka consumer that enqueues an Asynq job looks like a redundant hop. Applied everywhere it would be; the question is whether there is a case where it earns its place.

### Options

**A. Consumers always enqueue jobs.** **B. Consumers never enqueue** — always act directly. **C. Consumers act directly, except notification delivery.**

### Decision

**Option C.**

Notification delivery calls a third-party provider that can be slow, rate-limited, or down. Retrying that inside a Kafka consumer leaves two bad choices: block the partition — one stuck notification stalls every event behind it, including analytics and audit — or drop to a dead-letter topic and lose the retry entirely. A task queue provides per-job exponential backoff and rate limiting without stalling the stream.

So `notification-dispatcher` does one thing: translate the event into a queued job and commit its offset immediately. Delivery reliability moves to the queue, where per-item retry belongs.

Every other consumer writes to PostgreSQL or MongoDB — fast, local, reliable — and acts directly. Option A would add latency and a failure point to all of them for no benefit.

### Consequences

**Positive.** Provider outages never stall event processing. Per-notification retry with backoff. Rate limiting against provider quotas. Consumer lag stays a signal of consumer health rather than provider health.

**Negative.** Two hops for notifications, so end-to-end delivery is harder to trace — mitigated by trace context propagating through both (RFC §12.2). The exception needs explaining, or contributors will copy the pattern by default.

### Reversal trigger

Notification delivery becoming a local, reliable operation, at which point the hop collapses into the consumer.

---

## ADR-0015 — JWT access tokens with rotating refresh tokens

**Status:** Superseded in part by ADR-0042 (2026-12-15): the addendum (`token_version`, `RequireFreshPrivilege`) is superseded, and every authenticated request now reads the user's entry in the auth Redis; refresh tokens are sessions (ADR-0040). The 15-minute signed access token and argon2id stand · **Date:** 2026-09-24 · **RFC:** §11.2

### Context

Authentication is not specified anywhere in the brief, despite roles and an implied admin tier. The design target of tens of thousands of concurrent learners makes per-request authentication cost an architectural concern rather than an implementation detail.

### Options

**A. Stateless JWT access token + DB-stored rotating refresh token.**

**B. Redis-backed sessions.**

**C. External IdP (Keycloak).**

### Decision

**Option A.** 15-minute access tokens verified by signature; 7-day refresh tokens stored as SHA-256 hashes with rotation and reuse detection.

Option B requires a Redis round trip on every authenticated request, making read availability dependent on Redis at the stated concurrency. Option C is correct in production and here is an additional container to solve a problem that is not what this project is about.

Passwords use argon2id (64 MB, 3 iterations, parallelism 2) rather than bcrypt, which truncates input at 72 bytes and is no longer the OWASP first recommendation.

Refresh rotation: each refresh issues a new token and marks the old `replaced_by`. Presenting an already-replaced token indicates theft, and the entire token family is revoked. JWT validation explicitly asserts the signing method, since accepting the `alg` header unchecked permits the `alg: none` attack.

### Consequences

**Positive.** No datastore round trip on authenticated requests. Refresh tokens revocable. Stolen refresh tokens detected on reuse. A database disclosure yields no usable tokens.

**Negative.** Access tokens are not revocable within their 15-minute lifetime — the accepted cost of statelessness, documented rather than hidden. A compromised signing key compromises all tokens. Refresh rotation adds client-side complexity.

### Reversal trigger

A requirement for immediate global revocation, which would force Option B or a token denylist.

### Addendum — privilege-sensitive revocation check (2026-09-24)

**Problem.** Statelessness has one specific dangerous instance, not just a general one: an admin demotes a user, or suspends an account, and the demoted/suspended user's existing access token keeps working — for up to 15 minutes — on the exact class of endpoint where that matters (further admin actions, role-gated operations). The blanket answer ("accepted cost, 15 minutes") is fine for browsing a catalogue and wrong for that specific case.

**Decision.** `users` gains a `token_version SMALLINT NOT NULL DEFAULT 1`. It is embedded in the JWT as a `tv` claim at issuance. It is incremented, in the same transaction as the triggering change, whenever a user's role changes, their account is suspended, or an admin forces logout — and the new value is written to Redis (`user:tv:{user_id}`, no TTL, overwritten on next change) in the same request, so the check below never has to fall through to Postgres on the common path.

A new middleware, `RequireFreshPrivilege`, wraps only the routes where staleness is dangerous: `PATCH /admin/users/{id}/role`, every other `/admin/*` route, and any endpoint that mutates another user's access (suspension, enrollment overrides). It does one Redis `GET`, compares against the token's `tv` claim, and returns `401` with a "session outdated, please refresh" code on mismatch — cheap because it is a single in-memory lookup, and narrow because it runs on a small, named set of routes, not on every request. `RequireRole` (route-level, coarse) and ownership checks (service-level, §11.4) are unchanged; this is a third, deliberately minimal layer, not a replacement for either.

**Why this and not more.** A per-request Postgres or Redis check on *every* authenticated call is exactly what Option A was chosen to avoid (this ADR's own Option B). Scoping the check to the handful of routes where a stale token is actually dangerous keeps the original trade-off intact everywhere else. A Redis outage fails the check open or closed by explicit config (default: closed — `RequireFreshPrivilege` routes degrade to `503` rather than silently trusting a token that can't be checked; this is the one place in the system where failing closed is correct, because the whole point of the route is that trust must be current).

**Consequences.** Positive: privilege changes take effect within one Redis lookup, not 15 minutes, on exactly the routes where that matters. Negative: one more claim in the JWT, one more write path (role/status changes now touch Redis, not just Postgres), and `RequireFreshPrivilege` routes are no longer purely stateless — a deliberate, bounded exception to this ADR's core trade-off, not an erosion of it.

---

## ADR-0016 — PostgreSQL full-text search over a dedicated engine

**Status:** Accepted; superseded in part by ADR-0040 (2026-12-15): the separate `course_search_index` table is replaced by a generated `search_vector` column on `course_versions`, searched on the live version only · **Date:** 2026-09-24 · **RFC:** §19.2

### Context

The brief requires that search indexes be updated as part of publishing and names poor course discovery as a core problem. No search engine appears in the stack.

### Options

**A. PostgreSQL `tsvector` + `pg_trgm`** in a dedicated index table.

**B. Add OpenSearch or Meilisearch.**

**C. Naive `LIKE` queries** against `course_versions`.

### Decision

**Option A**, in a **separate `course_search_index` table** populated asynchronously — deliberately not a generated column or trigger on `course_versions`.

That structural detail is the important part. A trigger would make index maintenance invisible and synchronous, coupling it to the write transaction and effectively deleting a required publishing step (FR-2). A separate table keeps indexing asynchronous, replayable, and observable, and means substituting OpenSearch later replaces one consumer rather than restructuring the write path.

`tsvector` with a GIN index handles weighted full-text across title, description, tags, and instructor. `pg_trgm` handles fuzzy matching for typos. Faceting on category and level is an ordinary indexed filter. This is sufficient for a catalogue of this scale, and Option B adds a container for capability not yet needed.

### Consequences

**Positive.** No additional infrastructure. The index is transactionally consistent with itself and rebuildable from PostgreSQL. Faceting and sorting compose naturally with SQL. Denormalised, so search queries never touch the content tables.

**Negative.** Relevance ranking is cruder than a dedicated engine. No fuzzy matching across multiple fields simultaneously, no synonyms, no learning-to-rank. Index maintenance is application code rather than a managed service.

### Reversal trigger

Relevance ranking across many weighted fields becoming a requirement, or the catalogue exceeding roughly 100,000 courses.

---

## ADR-0017 — Analytics aggregates in PostgreSQL with scheduled reconciliation

**Status:** Superseded by ADR-0043 and ADR-0044 (2026-12-15 and 2026-12-17): figures are counted on read, and a twice-daily stats check replaces the 60-second reconciler · **Date:** 2026-09-24 · **RFC:** §9

### Context

Ten metrics are required. The brief names analytics inconsistency — dashboards disagreeing with platform state — as a core problem, so the reliability of these numbers matters more than their freshness.

### Options

**A. Event-driven increments only.**

**B. Query source tables on every dashboard read.**

**C. Event-driven increments plus scheduled reconciliation from source.**

### Decision

**Option C.** The aggregator consumer increments counters as events arrive, with the idempotency marker written in the same transaction so replay does not double-count. Separately, an Asynq periodic job recomputes aggregates from PostgreSQL every 60 seconds.

Option A drifts: a bug, a replay, or a manual correction leaves counters wrong with no self-correction — reproducing the exact problem the project exists to fix. Option B is always correct and does not scale; a completion-rate query scanning all enrollments on every dashboard load competes with transactional traffic.

Reconciliation makes drift self-healing and is the practical expression of the rebuildability rule. Averages (completion time, courses per student) are computed only by the scheduled path, since maintaining a running average incrementally is error-prone and nobody needs it current to the second.

Aggregates stay in PostgreSQL rather than MongoDB (ADR-0004) so reconciliation is a local query rather than a cross-store operation.

### Consequences

**Positive.** Low-latency counters with a self-healing correctness guarantee. Dashboard reads are single indexed queries. Drift is bounded by the reconciliation interval. Replay is safe.

**Negative.** Two code paths computing the same numbers, which must agree — a divergence between them is a bug class that only reconciliation reveals. Reconciliation load scales with data volume. Up to 60 seconds of staleness on aggregate metrics.

### Reversal trigger

Reconciliation queries becoming expensive enough to affect transactional performance, which would push toward incremental-only with periodic sampled verification.

### Implementation note (Week 3, 2026-11-19)

The reconciliation this ADR calls for is built. `analytics.NewReconciler(db, rdb).Run` recomputes the platform snapshot, every course's stats row and its daily buckets from the event-fed mirrors and rebuilds the Most Popular Courses sorted set; the worker runs it every 60 seconds through the Asynq scheduler. Safety against the Kafka consumers' handlers: the recompute functions take the `course_stats` / `platform_snapshot` row lock first and read the mirror afterwards, so a writer that waited for the lock sees what the other committed and cannot write back a stale total (lock order is always course stats, then platform snapshot); a second concurrent `Run` waits on a transaction-scoped advisory lock and redoes the same idempotent work. A deterministic test pins the lock-then-read order; a randomised concurrency test checks only that there is no deadlock or error. The earlier statement in the first implementation that reconciliation "does not exist yet" no longer holds. Search-index and cache reconciliation (ADR-0025's gap) was unbuilt when this note was written and is built since 2026-11-29: see ADR-0025, Amendment 2026-11-29.

---

## ADR-0018 — Docker Compose profiles for tiered local development

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §17.1

### Context

The full stack is roughly a dozen containers: Postgres, Redis, Kafka, Zookeeper or KRaft, Schema Registry, MongoDB, Temporal, Temporal UI, Prometheus, Grafana, Jaeger, and the OTel collector. Starting all of them to work on an HTTP handler wastes minutes per iteration and makes the project hostile to new contributors — which conflicts directly with the requirement that anyone should be able to contribute later.

### Options

**A. One Compose file, everything always.**

**B. Compose profiles** — `core`, `workflow`, `events`, `observability`, `full`.

**C. Separate Compose files per tier.**

### Decision

**Option B**, exposed through `make dev-core`, `make dev-events`, `make dev-full`.

A contributor working on enrollment logic starts two containers. Someone debugging a consumer starts six. Only integration testing needs all of them.

Option C duplicates service definitions across files, which drift. Profiles keep one definition per service with tier membership as metadata.

`make seed` populates a realistic dataset — instructors, courses at each lifecycle state, students with partial progress — so a contributor gets a working system with data in one command.

### Consequences

**Positive.** Fast iteration on the common path. Low barrier to first contribution. Resource usage matched to the task. One service definition, no drift.

**Negative.** A contributor may forget which profile a feature needs and see confusing failures — mitigated by readiness checks that name the missing dependency. Profile membership must be maintained as services are added.

### Reversal trigger

None. If container count shrinks enough that profiles stop earning their complexity, they can be collapsed.

---

## ADR-0019 — MinIO for learning-asset object storage

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §2.3 (A1), §4.7, §11.7, §17.1

### Context

SmartCourse.md requires instructors to "upload learning materials" and lists asset verification as a mandatory publishing step. Neither `SmartCourse.md` nor the Execution Guidelines names a storage technology for this. The listed tech stack covers relational data (PostgreSQL), documents (MongoDB), cache (Redis), and messaging — nothing suited to storing and serving binary files (video, PDF, slides) of arbitrary size.

**This is flagged explicitly: object storage is not part of the specified tech stack.** It is added because the functional requirement cannot be satisfied without it, not because a gap in the stack list is licence to add whatever is convenient. Every other ADR in this register justifies a choice *among* stack options; this one justifies adding a component the stack omitted. That distinction is the reason it is also logged in `docs/rfc/differences-from-requirements.md` rather than treated as an ordinary stack allocation.

### Options

**A. MinIO** — self-hosted, S3-compatible object storage, run as a Compose service.

**B. A real cloud provider's S3** (AWS S3, or equivalent) — even for local development.

**C. Store asset bytes in PostgreSQL** (`bytea` or large objects).

**D. Store assets on the local filesystem**, served by the API process.

### Decision

**Option A.** MinIO, exposed through Compose, with the application coded against the standard S3 API (`aws-sdk-go-v2`'s S3 client, pointed at MinIO's endpoint locally and swappable to real S3 in a later deployment without an application-code change).

Option B is rejected for this phase: it requires cloud credentials and network access for local development and CI, which contradicts the project's stated goal of low-friction contribution (G5) and the "build it ourselves, from scratch" working style. It remains the natural target for a real deployment later — MinIO's S3-API compatibility is what makes that swap free.

Option C is rejected on the same grounds ADR-0003 rejects oversized JSONB: large binary payloads in the OLTP primary degrade buffer cache efficiency for every other query and bloat backups with data that changes rarely and isn't relational.

Option D is rejected because it couples asset storage to a specific API replica's filesystem, which breaks the moment there is more than one API replica (§13.3 horizontal scaling) and gives the API process large binary transfers to proxy, which §11.7 and A1 specifically avoid via pre-signed URLs.

### Consequences

**Positive.** Satisfies a real functional requirement (asset upload) that the specified stack had no answer for. Pre-signed upload/download URLs keep asset bytes off the API's memory and connection budget entirely (§11.7). S3-API compatibility means production deployment later is a configuration change (endpoint, credentials, TLS), not a rewrite. Self-hosted, so no external dependency or cost during development, consistent with avoiding unnecessary SaaS.

**Negative.** One more container in the Compose stack, added to the `core` profile membership question addressed in ADR-0018 — asset upload is exercised early enough (course authoring, Week 1 scope) that it belongs in `core`, not a later tier. A component outside the commissioned stack, which must stay visible as a deliberate, justified addition rather than silently blending in — hence the differences-log entry. Bucket lifecycle, versioning, and retention policy are not yet decided (tracked as a new deferred decision).

### Reversal trigger

A real cloud deployment target being chosen, at which point MinIO is replaced by the provider's object storage — the S3-compatible client makes this a configuration change, which is the reason Option A was chosen over anything MinIO-specific.

### Amendment 2026-11-25 — image source changed to the `pgsty/minio` fork

**What changed.** The official `minio/minio` and `minio/mc` images can no longer be pulled from Docker Hub or quay.io on a fresh machine (`pull access denied` / 401, verified by the project lead), so `docker compose --profile core up` failed for any reviewer or CI runner without the images cached. `docker-compose.yml` (`minio`, `minio-init`) and the integration-test helper `core/course/test/miniotest` now use the community fork `pgsty/minio:RELEASE.2026-08-04T00-00-00Z@sha256:b6bfe7239bfc83fb90d31612d9704d86039dd714f7904b3f1ad68f211e602372` and `pgsty/mc:RELEASE.2026-11-12T00-00-00Z@sha256:b532278b7a3747dbab6fe45eebb40a653efa704e6758e24e9d9ec54fc96c1800` (multi-arch index digests). Nothing in the application changed: it speaks only the S3 API, and the ports, `MINIO_*` variables, credentials, bucket name and health endpoint are the same. The decision (Option A, S3-compatible store, coded against the S3 API) stands; only where the image comes from changed.

**Evidence it is compatible** (run 2026-11-25): the course integration tests (`assets`, `course`, `activities`, `-race -tags=integration`) pass against the fork; on a disposable compose project the bucket was created by `minio-init`, a pre-signed PUT succeeded, a lesson referenced the asset and the publish reached `ready`, while a wrong-length or wrong-type PUT (403), a never-uploaded key and a zero-byte object each failed the publish with `asset_invalid: asset not found`; E2E E01 passed (it does not start object storage).

**Risk.** The fork is third-party and community-maintained (maintainer label `pgsty`), not the MinIO vendor. Its own docs and the `mc` image are being rebranded ("Silo"), so image names, tags or the `minio` binary name may change; tags could be withdrawn. Mitigations: pin by tag and digest (never `latest`), review the tag before any bump, and keep the S3-only application code so the store stays replaceable (SeaweedFS and RustFS were identified as alternatives). Supply-chain trust in a community build is lower than in the vendor's; this is for local development and CI, not a production decision. Licence: the images' `minio --version` / `mc --version` output prints "License: GNU AGPLv3", and the minio image ships `/licenses/LICENSE` (AGPL v3 text); same licence family as upstream MinIO. This is what was observed in the images, not a legal review.

**Revert.** Put the previous references back (`minio/minio:RELEASE.2025-09-07T16-13-09Z`, `minio/mc:RELEASE.2025-08-13T08-35-41Z`) in `docker-compose.yml` and the `image` constant in `core/course/test/miniotest/miniotest.go`, if those images are pullable again or from a private mirror/self-built image, or switch to another S3-compatible store; no application change needed. Do not use `latest`.

---

## ADR-0020 — GCRA rate limiting over fixed-window counters

**Status:** Accepted · **Date:** 2026-09-24 · **RFC:** §5.7, §11.3

### Context

RFC §5.7 and §11.3 call for Redis-backed rate limiting (login attempts per IP/account, and general API throttling) without specifying an algorithm. The naive implementation — `INCR key; EXPIRE key window` — is a **fixed window counter**, and it has a well-known boundary flaw: a client can send the full limit in the last second of one window and the full limit again in the first second of the next, achieving roughly 2× the intended rate for traffic that happens to straddle a window edge. For login-attempt limiting specifically, that's a real gap, not a theoretical one — it directly weakens the credential-stuffing mitigation §11.3 exists to provide.

### Options

**A. Fixed window counter** (`INCR` + `EXPIRE`) — the naive default.

**B. Sliding window log** — a Redis sorted set of timestamps, trimmed on each check.

**C. Sliding window counter** — weighted average of the current and previous fixed windows.

**D. GCRA (Generic Cell Rate Algorithm) / leaky bucket**, via `go-redis/redis_rate`.

### Decision

**Option D.** `go-redis/redis_rate` implements GCRA as a single Lua script per check — one round trip, atomic, no separate counter-plus-expiry race to reason about.

Option A is the flawed status quo described above. Option B is exactly correct but stores one sorted-set entry per request and trims it on every check — precise, but the heaviest of the four options for a check that runs on every login attempt and potentially every API request. Option C is a good, cheap approximation (two integer keys, weighted math) and would have been a reasonable choice; Option D is preferred over it because the arithmetic and the race-safety are already solved and tested in a maintained library, rather than hand-rolled and then needing its own test suite to prove it doesn't have an off-by-one at the window boundary it was built to fix.

GCRA also naturally expresses burst allowance (a small burst above the steady rate, then smooth throttling) which is a better fit for legitimate API usage than a hard wall at exactly N requests.

### Consequences

**Positive.** No boundary-burst flaw. One atomic Redis call per check. Burst allowance is a configuration parameter, not extra code. Applies uniformly to login-attempt limiting (§11.3) and general per-route throttling (`ratelimit:{scope}:{identity}`, §5.7) with the same mechanism.

**Negative.** A new dependency (`go-redis/redis_rate`), narrow and single-purpose. GCRA's parameters (rate, burst) are slightly less intuitive to reason about at a glance than "N per minute," and need documenting wherever they're configured. Redis is already load-bearing for caching, counters, and Asynq (ADR-0013); this adds no new failure mode, only new keyspace on an existing dependency. Consistent with §13.4, a Redis outage fails rate limiting open (logged), not closed — throttling degrades before availability does.

### Reversal trigger

None anticipated. If Redis itself is ever removed from the stack, rate limiting moves with it regardless of algorithm.

---

## ADR-0022 — Separate API and worker binaries, one shared codebase and database

**Status:** Accepted (the separate binaries; applied per service since ADR-0033). Extended by ADR-0026 · **Date:** 2026-10-19 · **RFC:** §4.2

### Context

Supervisor review of PR #1 asked for an API service and a separate worker service, each with its own main, Dockerfile and compose entry. One binary with a mode flag does not give the independent build, deploy, restart and scaling that "separate services" implies.

### Options

**A. Leave it as one binary.** Reject the request.

**B. Separate API and worker binaries, each with its own Dockerfile and compose entry.** Split the deployment artifact, not the transactions.

**C. Full microservices.** Not decided here; ADR-0023, ADR-0024 and ADR-0033 took the later steps.

### Decision

**Option B.** The API and the worker are separate binaries, each with its own `package main`, `Dockerfile.*` and `docker-compose.yml` entry. Since ADR-0033 this holds per service: `identity-api` and `identity-worker`, `course-api` and `course-worker`, `analytics-api` and `analytics-worker`, `audit-api` and `audit-worker`, plus `notification-worker`. Every transaction boundary is unchanged: enrollment still locks `courses` in the same transaction it writes an enrollment row in (ADR-0012).

Option A does not hold up: the review's complaint is accurate on its own terms, since a flag does not give independent restart, scale or deploy.

### Consequences

**Positive.** An API replica and a worker can be deployed, restarted and scaled independently. `docker compose up` starts the application.

**Negative.** More images to build and push, and more processes to run and monitor; ADR-0033's reversal trigger covers the process count.

### Reversal trigger

ADR-0033's: if operating the long-running binaries proves too costly, merge API and worker per service behind a runtime role flag.

The original record, written when one codebase and one database sat behind `cmd/api` and `cmd/worker`, is kept as [ADR-0022 (legacy part)](#adr-0022-legacy-part--separate-api-and-worker-binaries-over-one-shared-codebase-and-database).

---

## ADR-0023 — Split cmd/api into identity-api, course-api, and analytics-api

**Status:** Accepted (extended by ADR-0026) · **Date:** 2026-10-26 · **RFC:** §4.2

### Context

After the supervisor review that produced ADR-0022 and DR-010, a follow-up conversation clarified the deployable-services ask: it's Emumba's own company convention for a later review, not a rejection of this project's per-service-table reasoning — the supervisor explicitly accepts DR-010's case for a shared database. What she asked for instead is splitting the application further into 4-5 separately deployable Docker images while keeping the core architecture intact, with "separating out the APIs into a different service" as her own example.

`cmd/api` at the time served five domain modules (`identity`, `course`, `enrollment`, `progress`, `analytics`) from one process. The question this record answers: can that be split further without touching the shared-database, shared-transaction architecture ADR-0001 and ADR-0012 require, and if so, along what boundaries.

### Options

**A. Leave `cmd/api` as one binary.** Two services total (api, worker) already satisfies ADR-0022; declining to go further risks not matching the stated company convention for the review.

**B. One binary per domain module — five HTTP services.** Maximal granularity, matching "one service per module" cleanly.

**C. Group by transactional coupling — three HTTP services.** `identity-api` (self-contained), `course-api` (`course` + `enrollment` + `progress` together), `analytics-api` (read-only, already decoupled).

### Decision

**Option C.** `cmd/identity-api`, `cmd/course-api`, and `cmd/analytics-api` replace `cmd/api` entirely — three new `package main`s, three new Dockerfiles, three new `docker-compose.yml` entries, each calling a narrower registration function off `internal/platform/bootstrap` (`RegisterIdentityRoutes`, `RegisterCourseRoutes`, `RegisterAnalyticsRoutes` — `RegisterModules` no longer exists). `cmd/worker` is unchanged. Four deployable images total, up from two.

Option B was rejected specifically because `internal/enrollment` locks the `courses` row (`SELECT ... FOR UPDATE`) in the same database transaction it writes an enrollment row in — that's ADR-0012's seat-limit guarantee, proven by `TestEnroll_SeatLimit_NeverExceededUnderConcurrency`. A same-transaction guarantee requires one process, one connection; splitting `course` and `enrollment` into separate binaries would force that lock to become a network call or a distributed transaction, reintroducing exactly the correctness risk the per-service-table proposal (DR-010) was already rejected for. `progress` rides along with them because progress rows are created at enrollment time and have no independent reason to be elsewhere. `analytics` splits out cleanly because it was already decoupled before this record — it learns about the rest of the system through the relay/outbox (`bootstrap.BuildRelay`), never a direct call into another module's service layer, which was true before this split and remains true after it.

Option A was rejected because it doesn't address what was actually asked for — "further divide the project into separately deployable Docker images... IF POSSIBLE, while keeping our core architecture intact" has a real, low-risk answer here, given the module-boundary discipline already enforced by `.golangci.yml`'s `depguard` rules (RFC §4.4): no HTTP-handler-level code in this codebase calls across module boundaries in-process. Ownership and ACL checks (`course.Service.requireOwner`, enrollment's student-ID check) compare against the JWT's claims directly, never a fresh lookup into `identity`'s tables, so `identity-api`, `course-api`, and `analytics-api` don't need to talk to each other over HTTP for anything in the current feature set.

This does not touch the underlying architecture. One PostgreSQL database, one `go.mod`, one set of `internal/*` packages. `internal/platform/config` stays monolithic — every binary still requires the full set of env vars (`POSTGRES_DSN`, `REDIS_ADDR`, `MINIO_*`, `JWT_SIGNING_KEY`) even if it doesn't touch every one of them, the same already-accepted pattern as `cmd/worker` requiring MinIO config it's never used.

### Consequences

**Positive.** Matches the company convention the review expects to see. `identity-api`, `course-api`, and `analytics-api` can each be restarted, scaled, and deployed independently — a bad deploy to `analytics-api` can't take down login. A real, demonstrable stepping stone toward full microservices later, if ever actually needed, without having paid any of the correctness cost a premature per-service-table split would have.

**Negative.** Not real service independence — one `go.mod` means a change to `internal/platform/auth` still forces rebuilding all three API images plus the worker, and one shared database means schema changes still need coordinating across everything regardless of image count. More operational surface: four processes to log/monitor/health-check instead of two, four Docker images to build in CI, `make dev-core` now starts more containers. More documentation surface to keep honest — every doc that named "two services" needed updating as part of this change (`README.md`, `cmd/README.md`, `GETTING_STARTED.md`, RFC §4.2/§4.5/§17.2, `api/openapi.yaml`'s server list, the Makefile's `run-*`/`build-*` targets), which is exactly the kind of drift this project has already found and fixed more than once.

### Reversal trigger

If `identity-api`, `course-api`, or `analytics-api` ever need to call each other over HTTP for something the JWT claims can't answer, that's a sign the chosen grouping was wrong, not that the whole approach was — the fix is likely regrouping, not reverting to one binary. If the supervisor's review ultimately wants true per-service data ownership after all, this ADR is superseded by that larger change, same as ADR-0022's reversal trigger for DR-010.

---

## ADR-0024 — Schema-per-service within one shared database

> **Superseded in part by ADR-0033 (2026-11-25):** the shared `platform` schema (outbox, `processed_events`, `idempotency_keys`) is removed; each service owns those tables in its own schema.

**Status:** Accepted (deferred `go.mod`/`libs/common` item resolved by ADR-0026); superseded in part by ADR-0040 (the table lists and mirror tables) and ADR-0041 (`processed_events`) · **Date:** 2026-11-03 · **RFC:** §5.3

### Context

A written review of ADR-0023's split (identity-api/course-api/analytics-api, one shared database) rejected it as not yet real: "This is still one codebase packaged four ways, not microservices yet... one `go.mod`, a shared `internal/` that every image builds in full, and one database with one user and foreign keys across domains. The direction is independent services that each own their code and their data," with a reference layout showing a `services/` tree, one `go.mod` per service, a `libs/common` module, and "each service owns its own schema and its own Liquibase changelog, with no foreign keys or joins across services."

A direct follow-up conversation narrowed this considerably. Liquibase is confirmed not a hard requirement — `golang-migrate` stays, each service just needs its own migrations folder. The seat-limit transaction case from ADR-0012/ADR-0023 was accepted again: course and enrollment stay in one schema, one service. What remains, in the supervisor's own words: "What I do want is clear data ownership between services. Identity and analytics should each own their own schema, and analytics should get its data from events through your relay instead of querying the course and enrollment tables... it's not one schema per table, it's one schema per service." The separate-`go.mod`/`libs/common` half of the original review is confirmed still wanted, explicitly sequenced after this record: "we do the schema split first."

**This record is implemented because it was given as a direct requirement following review, not because it reverses the engineering case this project made for a single shared database (ADR-0001, DR-010).** That case is not retracted here — no new technical finding makes per-service schema ownership necessary for correctness, performance, or anything in the original brief, and the shared-database architecture ADR-0001 chose remains, by this project's own reasoning, the better fit for a system this size. It is adopted because matching the supervisor's stated direction for this engagement takes precedence over the team's own architectural preference here, and because the actual cost turned out to be acceptable: no code was doing cross-schema joins in the first place (identity is reached only via JWT claims, never a live lookup), and the one place that was — analytics reading `courses`/`enrollments`/`users` directly — had a reasonable alternative once pointed at.

### Options

**A. Decline — keep one shared `public` schema.** Contradicts an explicit, direct instruction ("What I do want is..."), not a preference being weighed; not viable.

**B. One schema per table (or per module), matching "no foreign keys or joins across services" at maximum granularity.** Rejected by the supervisor herself in the same conversation: "it's not one schema per table, it's one schema per service" — `course`, `enrollment`, and `progress` stay together in one schema, same grouping ADR-0023 already uses for the seat-limit transaction.

**C. One Postgres schema per service (identity, course\[+enrollment+progress\], analytics), plus a neutral `platform` schema for the outbox/relay infrastructure every service shares, no foreign keys crossing schema boundaries, analytics rebuilt to consume only relay events.** Everything stays in one database, one `go.mod` (deferred to a later record, per "we do the schema split first").

### Decision

**Option C.** Four Postgres schemas, matching ADR-0023's service boundaries exactly:

- `identity` — `users`, `refresh_tokens`, `password_reset_tokens`, `email_verification_tokens`.
- `course` — `courses`, `course_versions`, `course_prerequisites`, `modules`, `lessons`, `enrollments`, `lesson_progress`, `certificates`, `course_search_index` (the last one stays here, not its own schema, until `internal/search` actually exists — see `migrations/course/000004_search_index.up.sql`).
- `analytics` — three new mirror tables (`user_role_mirror`, `course_mirror`, `enrollment_mirror`) plus the renamed aggregate tables (`platform_snapshot`, `course_stats`, `daily_enrollments` — the `analytics_` prefix was dropped as redundant once they live in their own schema).
- `platform` — `outbox`, `processed_events`, `idempotency_keys`: shared integration infrastructure, not any one service's domain data. Every producer (identity/course/enrollment/progress) writes its outbox row here inside its own transaction; durability only requires the same *database*, not the same schema, so this doesn't weaken ADR-0006's guarantee. This is treated as the thing Kafka replaces wholesale in M3, not a service's owned data — the alternative (an `outbox`/`processed_events` pair duplicated per producer schema) would mean the worker running multiple relay instances for a mechanism that disappears in M3 anyway.

**No foreign keys cross a schema boundary.** `courses.instructor_id` and `enrollments.student_id` no longer reference `identity.users`; `idempotency_keys.user_id` no longer does either. None of these were ever read by application code across the boundary (callers are authorized via JWT claims, never a fresh lookup — RFC §4.4's module-boundary discipline already meant this), and there is no user-delete feature, so nothing relied on the database catching a dangling reference. Migrations are reorganized to match: `migrations/{platform,identity,course,analytics}/`, each an independent `golang-migrate` sequence with its own `x-migrations-table` so the four don't collide on a shared `schema_migrations` row (`make migrate-up` runs all four in that fixed order — `platform` first, since `citext`/`pg_trgm` live in `public` and identity/course need them).

**Each binary's database connection sets `search_path`** (`internal/platform/config`'s new `POSTGRES_SEARCH_PATH`, applied by `internal/platform/db.Open` as a DSN parameter so it's a startup parameter on every pooled connection, not a `SET` that would only affect one) rather than schema-qualifying every query by hand — `identity-api` gets `identity,platform,public`, `course-api` gets `course,platform,public`, `analytics-api` gets `analytics,public` (it never writes an outbox event, so it's the one service that doesn't need `platform`), `worker` gets `platform,course,analytics,public`. No `internal/*` repository code changed table names to schema-qualified ones; bare names resolve correctly as long as the connection's search_path is right.

**`internal/analytics` was rebuilt, not just relocated.** Before this record it queried `courses`/`enrollments`/`users` directly on every recompute (ADR-0017's rebuildability principle — recompute from source rather than maintain fragile running totals). That's exactly what the supervisor's "events through your relay instead of querying the course and enrollment tables" rules out. The fix keeps ADR-0017's principle but moves what counts as "source": three mirror tables, upserted row-by-row as `internal/analytics/handlers.go` consumes each relay event, and `RecomputePlatformSnapshot`/`RecomputeCourseStats` now recompute from those instead — a bug in a counter is still fixable by recomputing, it just recomputes from analytics' own data now. Two outbox payloads gained a field to make this possible without new queries: `enrollment.student_enrolled` gained `enrolled_at`, `progress.course_completed` gained `completed_at` (both already computed in scope where the event was written, just not previously included).

**`internal/course` picked up its first event consumer, for the same reason `internal/analytics` was rebuilt.** `ListCatalogue`'s "no N+1" join (RFC §13.2) was `JOIN users u ON u.id = c.instructor_id` — a live cross-schema join this record rules out, missed when first drafting this record and caught by live verification, not by review: `GET /courses` silently returning no instructor name (or erroring, depending on the connection's search_path) once `course-api`'s connection stopped including `identity`. `course.instructor_mirror` replaces it — a denormalized copy of every registered user's display name (not just instructors; `identity.user_registered` fires for everyone, the mirror is just only ever looked up via `instructor_id`), fed by `identity.user_registered` and a new `identity.user_profile_updated` event (`UpdateMe` didn't emit one before this record; nothing needed to know about a name change across a module boundary until now). `ListCatalogue` uses `LEFT JOIN ... COALESCE(..., '')`, not an inner join, since the mirror is populated asynchronously and a course published in the same instant as its instructor's first request could theoretically outrace it.

**A real correctness bug was found and fixed while building this**, not before: the relay's worker pool (4 concurrent workers, no per-aggregate ordering — `internal/platform/relay`) means a user's `identity.user_registered` and a later `identity.user_role_changed` (or `user_profile_updated`) can have their handlers finish in either order. A live end-to-end check (seed → wait for the relay to drain → check `analytics.platform_snapshot`) caught this directly: seeded instructors showed up as students. `user_role_mirror` and `course.instructor_mirror` both gained a `last_event_id` column (the outbox row's own monotonic id), and their upsert functions only apply an update when the incoming event is actually newer than what's recorded — the exact race ADR-0017's original recompute-from-live-table design was immune to by construction, and that both mirror-based replacements had to re-earn explicitly. `internal/analytics/mirror_integration_test.go` and `internal/course/instructor_mirror_integration_test.go` have regression tests for it.

### Consequences

**Positive.** Matches the supervisor's explicit, direct requirement. Postgres enforces that nothing outside a service's own code can accidentally start depending on another service's internal table shape within the same database — a mistake that was structurally possible before (nothing stopped a future change from adding a cross-schema join) is now a permission error. A real step toward the deferred `go.mod` split: whichever service eventually gets its own physical database first, its schema is already self-contained, no FK to unwind at that point.

**Negative.** Not full data isolation — one Postgres instance, one set of credentials, one connection pool budget shared across every schema; a schema boundary is a namespace, not a security boundary, and anyone with `POSTGRES_DSN` can still query any schema directly (same limitation ADR-0022/0023 already accepted for the shared database itself). Losing the two cross-schema foreign keys means a dangling `instructor_id`/`student_id` is no longer caught by the database — acceptable today only because nothing deletes users and the application layer already never trusted that constraint for anything functional. The `platform` schema is a deliberate exception to "no cross-schema dependency," justified by it being transport infrastructure rather than data, but it does mean `identity-api`/`course-api`/`worker` structurally depend on `platform` existing — not a cost `analytics-api` shares, which is why its search_path omits it. More migration-tooling surface: four independent sequences instead of one, a fixed apply order to remember, `x-migrations-table` per service. Every cross-service display field now carried by a mirror (`instructor_name`, user roles) is eventually, not immediately, consistent — a real tradeoff against the single `JOIN` this replaced, bounded by the relay's poll interval (ADR-0021) and accepted the same way every other relay-fed read model in this system already is.

### Reversal trigger

If the deferred `go.mod`/`libs/common` split (tracked for a later record) turns out to need schema boundaries drawn differently than ADR-0023's service boundaries — e.g. `search` or `notification` landing and needing their own schema sooner than expected — this record is extended, not reversed, the same way ADR-0023 extended ADR-0022. If the `platform` schema's shared-outbox approach turns out to cause real contention or coupling once more services exist, split it per-producer-schema at that point; nothing here prevents that migration later.

---

## ADR-0025 — Course publishing as a Temporal workflow (M2)

**Status:** Accepted (duplicate-request handling and state-write ordering amended by ADR-0028) · **Date:** 2026-11-05 · **RFC:** §7.4, §21

> **Note (2026-12-10):** the implementation notes below name the activities as built at the time; the publish workflow now runs in the orchestrator-worker, which calls `course-api`'s internal API for each step (ADR-0039; it ran in `course-worker` from ADR-0036 until 2026-12-12), and it hands `course.course_published` and `course.publish_failed` off to a detached publish as its last step (ADR-0037). The graph, claim and retry decisions are unchanged.

### Context

RFC §21's delivery plan scopes M2 as "Temporal publishing workflow, activities running concurrently where the graph allows, blue-green version promotion, failure handling, workflow tests, publish-status endpoint." ADR-0009 already settled *why* Temporal applies to publishing and nothing else; this record is the concrete M2 implementation against RFC §7.4's activity graph, which predates both the outbox relay (ADR-0021) and schema-per-service (ADR-0024) and needed revisiting against both.

Three of RFC §7.4's seven activities land on modules that don't fully exist yet: `IndexSearch` needs a search module (not started — `internal/README.md` lists it as the natural next event handler, not built), `WarmCache` needs a caching layer (nothing reads through Redis for course detail today), and `InitAnalytics` would create `course_stats` directly — work the outbox relay's `internal/analytics` handler already does automatically the moment `PromoteVersion`'s outbox event is processed (ADR-0021). Deferring the first two to M3 as literal RFC scope would be the conservative reading; pulled forward instead, the same way ADR-0021 pulled the relay and concurrent publish validation forward from M2/M3 into M1 "after an audit found §7's concurrency requirements demonstrated almost nowhere in production code" — the same audit logic applies here: a publish workflow that writes two of its seven activities as no-ops isn't proving the graph, it's decorating it.

### Options

**A. Reduced graph — only the activities with a real backing today** (`ValidateMetadata` → `{VerifyAssets, ComputeMetadata}` → `PromoteVersion`), leaving `IndexSearch`/`WarmCache`/`InitAnalytics` as a documented, deferred gap. Honest, but ships a workflow that's thinner than RFC §7.4's own diagram without a forcing reason, when the real pieces are buildable now.

**B. Full graph with no-op stand-ins** for the three unbuilt activities, matching the RFC diagram literally. Rejected on direct instruction: no-ops that do nothing but occupy a graph position are dead code and added determinism surface for work that isn't real — the same objection ADR-0021 raised against adding concurrency primitives nobody needed just to tick a box.

**C. Full graph, with `IndexSearch` and `WarmCache` pulled forward as real, working pieces of their eventual M3 modules (not stubs), and `InitAnalytics` dropped as redundant with the existing event-driven recompute.** `IndexSearch` gets a real `course_search_index` upsert plus a real `GET /courses/search` endpoint reading it (full-text ranked, not the catalogue's plain `ILIKE`). `WarmCache` gets a real version-scoped Redis key, with `GET /courses/{id}` reading through it. Chosen directly.

### Decision

**Option C.** The workflow (`internal/workflows.PublishCourseWorkflow`) implements:

```
ValidateMetadata -> {VerifyAssets, ComputeMetadata} -> BuildOutline -> {IndexSearch, WarmCache} -> PromoteAndPublish
```

`InitAnalytics` is not a node: analytics already reaches the same end state (a `course_stats` row reflecting the publish) via the existing `course.course_published` handler, and adding a second, synchronous write here would race that idempotent recompute for no benefit.

**Package boundary.** `internal/workflows` (new) holds the actual `go.temporal.io/sdk` dependency — the workflow function and an `Activities` struct whose methods are one-line forwards to plain, Temporal-agnostic methods on `course.Service` (`ValidateMetadata`, `VerifyAssets`, `ComputeMetadata`, `BuildOutline`, `IndexSearch`, `WarmCache`, `PromoteAndPublish`, `MarkPublishFailed`). `internal/course` never imports `internal/workflows` — the dependency runs one way, the same way `bootstrap` is the one place allowed to import every domain module. `course.Service.Publish` starts the workflow by its registered name (`course.PublishWorkflowName`, a shared string constant), not by importing the workflow function, which is what makes the one-way dependency possible at all.

**Workflow ID and idempotency.** `publish-{course_id}-{version_number}` (RFC §7.5), started with Temporal's default `WorkflowIDReusePolicy` — a duplicate `POST /publish` while one is already running attaches to the existing execution (`ExecuteWorkflow` returns the running handle instead of erroring) rather than starting a second one, on top of `idx_one_draft_per_course`'s storage-layer guard (already in place since M0).

**`PromoteAndPublish` is one atomic transaction**, not two like M1's synchronous `Publish` was (`PromoteVersion` plus a separate transaction that wrote the event). Temporal's at-least-once activity execution means this method must tolerate being run twice; it does, via a check-then-transact guard (`if courseID's published_version_id already equals this versionID, no-op`) rather than a database-level dedupe, so a retried activity neither re-promotes nor double-emits `course.course_published`.

**`GET /courses/{id}/publish-status` (RFC §7.5) reads `course_versions` directly, not Temporal's API** — every state transition it needs (`publishing`/`ready`/`publish_failed`, `workflow_id`, `publish_error`) is already written there by the activities above, which is also the system of record every other read in this module already uses. Querying Temporal instead would be a second source of truth for data already sitting in the row.

**Retry policies** mirror RFC §7.4's table (`ValidateMetadata`: none; `VerifyAssets`/`ComputeMetadata`/`WarmCache`: 3×; `IndexSearch`/`PromoteAndPublish`: 5×) — explicitly provisional per RFC §21's deferred decision D1 ("retry counts and backoff curves... settled by observed failure patterns"), not tuned final values.

**Failure handling stores the activity's own message, not the wrapped diagnostic text.** Temporal wraps every activity failure in an `ActivityError`/`ApplicationError` pair whose own `Error()` string embeds scheduled-event IDs and retryability flags — noise that doesn't belong in `course_versions.publish_error` for an instructor to read. `internal/workflows`' failure path unwraps to `ApplicationError.Message()` before calling `MarkPublishFailed`. Caught by a workflow unit test asserting the exact stored string, not by inspection — the first version of this code stored the wrapped text verbatim.

**Temporal client connections are lazy everywhere** (`client.NewLazyClient`, not `client.Dial`) — `bootstrap.ConnectTemporal` never fails at boot even if Temporal is unreachable, matching ADR-0009's own stated consequence ("Temporal down means publishing unavailable — though nothing else is affected"). Neither `identity-api` nor `analytics-api` ever acquires one. `course-api`'s `core` Compose profile boots without Temporal present at all (Temporal only exists from the `workflow` profile tier up); only an actual publish call fails, cleanly, as a 503.

### Bugs found while building this, kept here rather than quietly fixed

All four were caught by actually running the stack (`make dev-workflow`, a real publish, a real `make seed`) — none were visible from the code alone, continuing the pattern ADR-0021/0024 both record.

- **CI never ran a single integration test.** `.github/workflows/ci.yml`'s test step ran `go test -race ./...` with no `-tags=integration` — every `//go:build integration` file in the repo, including the enrollment seat-limit concurrency test and the relay's graceful-shutdown test, was silently excluded from every CI run since the suite existed. The job's declared Postgres/Redis service containers and its "Run migrations" step were themselves dead weight, since every integration test provisions its own disposable containers via `testenv.Setup` and never touches them. Fixed by adding `-tags=integration` to both test steps; left the (now merely redundant, still harmless) service containers and migration step alone as a separate concern.
- **Gin's router panics at boot on two routes sharing a path depth with different wildcard names.** `GET /courses/:slug` (public detail) and the new `GET /courses/:id/publish-status` collide in gin's httprouter-based tree purely because `:slug` and `:id` are different placeholder names at the same position — `search`, a static segment, had no such problem. Fixed by registering the new route as `:slug` too (an internal gin requirement; the URL contract itself is unchanged).
- **The Temporal worker's own `Start()` doesn't recover from one failure, even once the server becomes reachable again.** The first version of `cmd/worker`'s retry loop called `Start()` repeatedly on the *same* already-constructed client/worker pair; once the Temporal server returned its very first error (observed at `docker compose up` time, before `temporalio/auto-setup` had finished creating the `default` namespace), every subsequent retry kept failing with the identical stale error for over seven minutes — long after `nc`/`docker exec` confirmed the server was reachable and the namespace existed. Restarting the whole process (which naturally builds a fresh client) connected within seconds. Fixed by rebuilding the Temporal client and worker fresh on every retry attempt rather than reusing one across failures — not just a backoff tuning fix, a different pattern: `worker.New(...).Start()` is a once-per-lifetime call, not one safe to retry on the same instance after it fails.
- **The warmed cache entry captured the course's pre-promotion state.** `BuildOutline` runs before `PromoteAndPublish` by design (the cache must already be warm the instant the pointer swap makes the course live), but it was caching `toCourseResponse`/`toVersionResponse` built from the row as read at that point — still showing a set `draft_version_id` and version state `"publishing"`. The very first cache hit after any publish served a course that looked unpublished. Fixed by having `BuildOutline` construct the Course/Version pair reflecting the state the row deterministically becomes once `PromoteVersion`'s three field writes commit, rather than the state it's actually in yet. Regression-tested in `internal/workflows/publish_workflow_integration_test.go`.

### Consequences

**Positive.** Publishing survives a worker restart mid-sequence and gets independent per-activity retry, as ADR-0009 predicted. `GET /courses/search` and cache-accelerated course detail are both real, working M3 pull-forwards rather than placeholders — a second instance (after ADR-0021) of auditing against the brief and building the real primitive early rather than decorating a graph around its absence. `PromoteAndPublish`'s atomic promote-plus-outbox-write closes a latent gap M1's synchronous `Publish` had (two separate transactions, a window where promotion could succeed and the event write could fail).

**Negative.** A fourth Go package (`internal/workflows`) now depends on `internal/course`, widening course's blast radius slightly beyond what RFC §4.4's module-boundary table originally described — mitigated by the dependency running only one way and `internal/workflows` containing no business logic of its own. `course_search_index` and the Redis cache are both now populated only by a successful publish; neither has a scheduled reconciliation path yet (the same ADR-0017 gap `internal/analytics` already carries), so a document that falls out of sync with its course's live data — by a bug, not by design — has no self-healing mechanism until M3 (closed by the scheduled repair job in Amendment 2026-11-29 below). The full-text relevance ranking is a reasonable starting default (title weighted above description), not a tuned one — RFC §21's D11 defers that explicitly.

### Reversal trigger

If `internal/search` lands as its own module in M3 with its own schema and ranking logic (per ADR-0024's template for `internal/analytics`), `IndexSearch`'s write path here is superseded by that module's own event-driven handler, the same way analytics itself was rebuilt rather than merely relocated. If a broader caching strategy (CDN, HTTP cache headers, a dedicated cache-invalidation service) lands later, `WarmCache`'s simple version-keyed Redis entry is superseded by whatever that strategy specifies.

### Amendment 2026-11-29 — search-index and cache repair job

> **Superseded by ADR-0040 (2026-12-15):** `course_search_index` and the repair job are removed; search reads the generated column of the live version.

**What was built.** `course.Service.RepairDerivedData` (`core/course/services/course/repair.go`), scheduled by `course-worker` as the Asynq job `maintenance:repair-derived-data` on the low queue, every `JOBS_REPAIR_DERIVED_INTERVAL` (default 15 minutes; same whole-minute or whole-hour rule as the other intervals). Postgres stays authoritative; the job never writes `courses`, `course_versions`, `modules`, `lessons` or the outbox (a test compares a hash of them before and after a run).

**What it repairs.** It reuses the publish code instead of copying it: it calls `BuildOutline` for the published version and writes with the same `IndexSearch` and `WarmCache` methods the publish activities use, so a repaired document is what publish would have written.
- *Search index.* A published, unarchived course whose `course_search_index` row is missing, or differs from its published version in `version_id`, `title`, `description`, `instructor_name`, `category`, `level`, `tags` or `search_vector`, is rewritten. A row of a course that has no published version or is archived is deleted. `enrollment_count` is deliberately not compared: nothing refreshes it between publishes, search reads the live count from `courses`, and comparing it would rewrite every row on every run. A changed instructor display name (the mirror, ADR-0024) now counts as drift and is picked up, which publish alone never did.
- *Cache.* The cache has no pointer: `GetPublishedDetail` derives the key `course:detail:{id}:v{n}` from the published version in Postgres, so what can drift is the entry itself. The entry for the published version is rewritten when it is missing, unparsable, has no TTL, or its version and modules differ from a fresh build (the `course` block is ignored, as readers overwrite it from the live row, F-20). Entries of an older version, and of an archived, unpublished or deleted course, are evicted. Entries newer than the published version, and the entry of a version still in state `publishing`, are left alone because an in-flight publish warms the cache before `PromoteAndPublish`.

**Blue-green.** Each repair is its own transaction that takes the course row `FOR SHARE`, which `PromoteAndPublish`'s `FOR UPDATE` excludes, and reads the published pointer and the drift again after the lock is held. A promotion in progress is waited for and then seen; the run never writes the previous version over the new one (test `TestRepairDerivedData_DoesNotClobberARowPromotedDuringTheRun`: the run is blocked behind a promoting transaction, which commits v2, and the run changes nothing). A cache key holds one immutable version, so a reader never sees a half-published version through this job.

**Concurrency and bounds.** A transaction-scoped `pg_try_advisory_xact_lock` (key `"SCCRPR"`) lets one run work at a time; a run that cannot take it returns at once as skipped, unlike analytics' reconciler, which waits and redoes the work, because this job's passes are rotated and a repeat gains nothing. One run handles at most 200 index candidates of each kind, compares the cache of the next 200 published courses (a cursor in Redis, `course:repair:cache_cursor`, rotates through the catalogue) and examines at most 2000 Redis keys for eviction (a stored SCAN cursor resumes). Leftovers wait for the next tick. It is idempotent: a run on a healthy system writes nothing (`TestRepairDerivedData_IsIdempotentAndIgnoresLiveCounters`).

**Observability.** Each repair is logged at WARN (course id, kind), and the job logs the counts per kind (`index_added`, `index_rewritten`, `index_removed`, `cache_checked`, `cache_rewritten`, `cache_evicted`, `errors`) when anything changed or failed. There is no counter metric: the telemetry catalogue is fixed at the 16 families ADR-0032 and RFC §12.3 name, and adding a 17th (and its dashboard and alert wiring) was not done here. Drift is therefore visible in logs only; an alert on repairs would need that metric.

**Proof.** `TestRepairDerivedData_RepairsCorruptedSearchRowAndCacheKey` (acceptance row AD-4) corrupts one search row and one cache key, runs the job, and asserts the row (every column but `indexed_at`) and the cache entry (the exact bytes) equal what publish wrote. Further tests cover a missing row, every indexed field, archived and unpublished orphans, a superseded-version entry, different-content and no-TTL entries, eviction rules, idempotency, concurrent runs, a held lock, a promotion during the run, and context cancellation. All run against real Postgres and Redis (testcontainers).

**Limits and not verified.**
- Run only against testcontainers. Not run against the compose stack, with two real `course-worker` replicas, or at scale; the per-run cost on a large catalogue (one `to_tsvector` comparison per published course, and one outline build per candidate) is unmeasured.
- Full coverage of a catalogue larger than 200 published courses takes several runs (rotation), so a cache entry can stay wrong for several intervals. The index pass is not rotated: it is one SQL comparison of all published courses with the first 200 differences repaired per run.
- Repair acts on the published version only. It does not detect a published version whose own content in Postgres is wrong, and it cannot recreate a Redis entry the read path would not also recreate; the read-through fill remains the first line of defence for a missing key.
- The job does not look at `course_search_index` rows whose `enrollment_count` is stale (by decision, above) or at Redis keys other than `course:detail:*`.
- The Redis cursor keys are not covered by a TTL; losing them only restarts a rotation.
- If Redis is down the cache steps fail and are counted as errors (the job is retried by Asynq), while the index repair still runs first.

---

## ADR-0026 — One Go module per service and per shared library

> **Superseded in part by ADR-0033 (2026-11-25):** the worker no longer imports `course` or `analytics`; services require only `libs/*`.

**Status:** Accepted · **Date:** 2026-11-17 · **RFC:** §4.1, §4.2, §4.4 · **Supersedes in part:** ADR-0001 (single `go.mod`; boundaries enforced by `depguard`) · **Extends:** ADR-0022, ADR-0023 · **Resolves:** the `go.mod`/`libs/common` item ADR-0024 deferred

> **Note (2026-12-10):** the one-module-per-service and per-library decision stands. The module list and the worker-coupling paragraph below are as of 2026-11-03: `services/worker` was split into per-service workers (ADR-0033), `libs/outbox` was removed and `libs/relay` became `libs/eventing` (ADR-0037).

### Context

The Week 2 review of PR #11 marked Week 1 complete and Week 2 "fine with minor fixes", and raised one structural point: "the deployment is independent now, but the code isn't — every binary imports bootstrap, which pulls in all modules, so each image builds everyone's code." The requested changes were: move each service's handlers, services and repositories into its own folder with its own `go.mod`; keep shared code in `libs/common`; wire each service in its own `main.go` instead of the shared bootstrap. The review's examples: `identity-api` carried course, enrollment and analytics code; a break in `internal/course` broke `identity-api`'s compile; the Temporal SDK and every other library came along.

The claim was checked rather than assumed. Before any change, `go list -deps` showed all four binaries linking the same six domain packages and 589 packages in total, 61 of them `go.temporal.io`. ADR-0022 and ADR-0023 had made the services independently *deployable* (four binaries, four images) and ADR-0024 had made their *data* independent (schema per service), but the *build graph* was still one: `internal/platform/bootstrap` imported every domain module, and every `cmd/*` imported it. ADR-0024 recorded the `go.mod`/`libs/common` half as "deferred to a later record, per 'we do the schema split first'". This is that record.

**Like ADR-0024, this is adopted because it was given as a direct requirement after review, not because it reverses the engineering case for a single module (ADR-0001).** That case is not retracted: for a system this size and a team this small, one `go.mod` is simpler to run. What this record does is deliver the review's stated direction while keeping the properties the earlier records depend on, and say plainly what it costs.

A second, separate input shaped one choice: the project owner expects that on a real project each module will be controlled by a different person or team, so each needs to be independent. That is why shared code was split into one module per package rather than the single `libs/common` module the review named (see Option D).

### Options

**A. Leave it — one `go.mod`, `bootstrap` as the composition root.** Contradicts the review. Not viable.

**B. Per-service `main.go` wiring only, still one `go.mod`.** Delete `bootstrap`; each binary imports only the modules it runs. Measured result: `identity-api` drops from 589 to 388 packages and from 61 Temporal packages to none; `analytics-api` to 386 and none. This fixes what each binary *links* and costs about a day. It does not give separate `go.mod` files or compiler-enforced boundaries between services. Done first, as a step toward C or D, and it stands alone if the rest is ever reversed.

**C. Per-service modules plus the single `libs/common` module the review named.** Literal match to the request. One shared module means one thing to version and one `replace` per service. The cost is that every service depends on all of the kernel, so `go.mod` files list `gin`, `redis`, `gorm`, `jwt` and the rest whether or not that service uses them, and one owner changing `errors` is changing the same module as another owner changing `auth`.

**D. Per-service modules plus one module per shared package** (`libs/auth`, `libs/db`, ...). Chosen. Each library declares only the third-party dependencies it uses, and each can have its own owner and release cadence.

**E. Separate repositories per service.** Rejected: it would add cross-repo coordination for every change to shared code with no benefit at this size. The monorepo keeps one place to review and one CI.

### Decision

**Option D, delivered in this layout:**

- `core/identity`, `core/course`, `core/analytics`, `services/worker`, `tools/seed`, and 13 library modules under `libs/` (`auth`, `cache`, `config`, `db`, `errors`, `httpx`, `infra`, `logging`, `outbox`, `ratelimit`, `relay`, `router`, `temporal`) plus `libs/testenv` for the integration-test environment. 19 `go.mod` files in total. The root `go.mod` is gone; `go.work` (committed) lists every module for local development.
- **`course`, `enrollment` and `progress` stay in one module**, together with `workflows`, because ADR-0012's row lock needs one process and one transaction. This was accepted by the review in ADR-0023 and again in ADR-0024 and is unchanged here.
- **`internal/platform/bootstrap` is deleted.** Each `cmd/<binary>` has its own `wire.go`. Postgres/Redis setup moved to `libs/infra` and the Temporal client to `libs/temporal`, so `identity-api` and `analytics-api` never link the Temporal SDK.
- **Domain packages are ordinary exported packages, not under `internal/`.** Go forbids one module importing another's `internal/` packages, and both `services/worker` (relay handlers, publish workflow) and `tools/seed` need to import them. The boundary between services is therefore the module graph — a service's `go.mod` must list a module before it can import it — and `scripts/check-module-graph.sh` fails CI if a service requires another service (only the worker and the seed tool may) or a library requires a service.
- **`.golangci.yml`'s `depguard` rules shrink** to the boundary *inside* `core/course` (course, enrollment, progress, workflows), the one place Go cannot separate.
- **`scripts/check-link-graph.sh` is the regression test for the review point:** each binary is built from inside its own module with `GOWORK=off` and fails if it links another service or, for the two APIs that don't use it, the Temporal SDK.
- **Builds are `GOWORK=off`** in CI and in every Dockerfile, so a missing `replace` fails where it would fail in production, not just on a laptop with `go.work`. Dockerfiles use the repo root as context and copy only the modules each service needs, with BuildKit cache mounts.
- **Migrations stay in `migrations/<schema>/`** at the repo root (ADR-0024); moving each into its service is a separate, optional step.

**The worker deliberately depends on two services.** `services/worker` imports `core/course` and `core/analytics` for their relay handlers and the publish workflow. The relay claims an outbox row, runs every registered handler, and marks it published only when all succeed (ADR-0021). Separate per-service relays would therefore lose events: whichever claimed a row first would mark it published and the others would never see it. A genuine split needs per-consumer delivery tracking — the Kafka consumer-group model planned for M3 — so per-service event consumption is left to M3. Until then the worker is the one place allowed to couple services, and whoever owns the worker owns that coupling.

**Versioning.** While one team owns every module, modules reference each other through `replace` directives and `go.work`, and no tags are needed. Each module is nonetheless tagged-ready (`libs/<name>/vX.Y.Z`, `services/<name>/vX.Y.Z`), each has a `CHANGELOG.md`, and `CODEOWNERS` maps directories to owners. A module's owner decides when a change is breaking: a removed or changed exported identifier, a changed `replace`-visible dependency, or changed behaviour documented in its README is a major-version change once tags are in use. The switch from `replace` to pinned tags happens when a second owner takes over a module, not before; the procedure and the release script are in `docs/guides/versioning.md`. Tags are created by a human through the release workflow, never automatically.

### Consequences

**Positive.** The review's two concrete complaints are closed and now guarded: `identity-api` links 388 packages and no Temporal code (589 and 61 before); a compile error in `course` cannot break `identity-api`, because `identity` does not depend on it. Boundaries between services are enforced by the compiler and by the module graph rather than by lint rules and review. Each library declares only what it uses. Each module can be owned, built and tested on its own.

**Negative.** Real costs, none hidden:
- **Nineteen `go.mod` files for roughly 1,800 lines of shared code.** Libraries are tens to a few hundred lines each. The overhead is justified only by the ownership model above; with one team it is mostly cost.
- **`replace` directives are not inherited by Go.** Every module repeats the `replace` for every sibling it depends on, including indirect ones; forgetting one passes locally under `go.work` and fails under `GOWORK=off`. CI and the Dockerfiles use `GOWORK=off` for exactly this reason, and `libs/README.md` and `core/README.md` document the rule.
- **Changes cascade.** A change to `libs/errors` touches `httpx`, `auth` and `ratelimit` and every service. With `replace` this is invisible; once tagged it is real release work.
- **`go test ./...` no longer crosses modules.** Everything runs through `scripts/for-each-module.sh` (`make test`, `make lint`). A contributor who runs plain `go test ./...` at the root tests nothing.
- **Dockerfile COPY lists must stay in step with each module's `replace` closure.** A mismatch breaks the image build (caught in CI).
- **Go's `internal/` encapsulation is given up** for domain packages, in exchange for module-level control.
- **A change to a library still affects every consumer.** The split fixes "someone breaks `course` and `identity` won't compile"; it does not fix a broken `libs/auth`.
- **The worker couples two services** until M3 (above).
- **`tools/seed` couples identity and course** by design; it is a development tool.

**Addendum (2026-11-17).** The count above (19) was true when this was decided. A 20th module, `test/e2e`, was added later for tests that must run identity and course together; it is allowed to depend on more than one service in the same way `tools/seed` is (`scripts/check-module-graph.sh`). Nothing else in this decision changes.

### Reversal trigger

If, six months in, every module still has the same owner and the cascade and `replace` overhead is being paid with no ownership benefit, collapse the 13 libraries into three grouped modules by dependency footprint — `core` (config, errors, logging), `web` (httpx, router, auth, ratelimit) and `data` (db, cache, outbox, relay) — which keeps most of the dependency hygiene with a fraction of the modules. If M3's Kafka consumers land, the worker stops needing to import service handler packages, and the worker coupling above should be removed in the record that introduces them. If the review's single `libs/common` is still what the supervisor wants, merge the libraries back into one module; nothing in the layout prevents it.

**Open for confirmation.** Two points were decided on the project's side and should be confirmed with the supervisor: that one module per library package (rather than the single `libs/common` named in the review) is acceptable, and that the worker importing the two services' handler packages is acceptable until M3.

---

## ADR-0028 — Publish claims the version before starting the workflow

**Status:** Accepted · **Date:** 2026-11-17 · **RFC:** §7.5 · **Amends:** ADR-0025 (the duplicate-request and state-write ordering only)

### Context

ADR-0025 made `POST /courses/{id}/publish` start a Temporal workflow and return 202, and said a duplicate request "attaches to the running workflow" because the workflow ID is deterministic. The implementation started the workflow first and wrote the `publishing` state afterwards with an unconditional `UPDATE`. The supervisor's review of the Week 2 work flagged the ordering: set the state before starting the workflow, and return 409 if a publish is already running. Checking the code showed the ordering was worse than a style point:

- **No way to tell a duplicate from a fresh publish.** A second request while one was running attached to it and also returned 202, so the client could not know it had not started anything.
- **A state-overwrite race.** A workflow that fails fast (for example `ValidateMetadata`) writes `publish_failed` from inside an activity, possibly before `Publish` has returned. The late unconditional write then set the version back to `publishing` and cleared `publish_error`, leaving it stuck "publishing" with a workflow that had already finished. `TestPublishClaim_FastFailingWorkflow_FailureNotOverwritten` reproduces it against the old code.
- **A failed write after a successful start** left a running workflow with a version that never said so.

The adversarial test phase did not catch this: its publish test asserted that 20 concurrent calls share one workflow ID, which encoded the attach-and-202 behaviour instead of questioning it.

### Options

**A. Keep attach-and-202, fix only the ordering.** Removes the overwrite race but leaves duplicates indistinguishable from fresh publishes. Rejected: it ignores the 409 the supervisor asked for.

**B. Claim in the database, then start the workflow (chosen).** One conditional `UPDATE ... RETURNING` moves the version to `publishing` and records the workflow ID and claim time; a duplicate gets 409; a failed workflow start releases the claim.

**C. Ask Temporal whether a run is live** before every publish. Truthful about the workflow, but couples every publish (and the 409 decision) to Temporal's availability, which ADR-0009 deliberately avoids.

### Decision

**Option B.** `Repository.ClaimPublish` runs a single `UPDATE` (guarded by a `SELECT ... FOR UPDATE` in a CTE) that succeeds only from `draft` or `publish_failed`, or from `publishing` when the existing claim is stale. If it claims nothing, `Publish` returns **409 `publish_in_progress`**. Only then does it start the workflow, and it never writes the state again, so the workflow's own transitions cannot be overwritten. If the start fails, `ReleasePublish` restores the previous state, workflow ID and error (and only if this claim is still the current one), and the request fails with 503 as before, so a retry works.

To stop a crash between claiming and starting from wedging a course forever, a `publishing` claim older than 15 minutes (`publishClaimStaleAfter`) may be reclaimed. The workflow's activities are capped at 30 seconds each with at most five attempts, so a live publish finishes in minutes. This needs one column: migration `migrations/course/000006_publish_started_at` adds `course_versions.publish_started_at` (nullable; rows from before the migration have none and are treated as reclaimable).

### Consequences

**Positive.** A client can tell a duplicate (409) from a started publish (202). The fast-failing-workflow overwrite is impossible. A failed start no longer leaves the course stuck. No dependency on Temporal for the 409 decision.

**Negative.**
- **API contract change:** a duplicate publish is now 409, not 202. Clients that retried blindly on 202 must handle 409 (poll `publish-status` instead).
- **One migration** and one more column.
- **The 15-minute lease is a heuristic.** If a workflow genuinely ran longer than that, a second publish could reclaim it and start a second workflow with the same ID, which Temporal would reject or attach to. Activity timeouts make this unlikely, but it is a number someone chose.
- **Process death after claiming and before starting** leaves the version `publishing` until the lease expires, so that course cannot be republished for up to 15 minutes.

### Reversal trigger

If publishes legitimately approach the lease (longer activities, queueing behind a busy worker pool) or the stuck-for-15-minutes window proves painful, replace the lease with a liveness check against Temporal (option C) used only when the claim is old, not on the hot path.

---

## ADR-0029 — Two event transports behind one seam: in-process and Kafka

**Status:** Accepted (the Kafka consumer contract; the two-transport part is closed by ADR-0033, and events are published by workflows since ADR-0037). Accepted by the project owner 2026-11-26. Superseded in part by ADR-0041 (2026-12-16): consumers are idempotent by their own keys, not `processed_events` · **Date:** 2026-11-18 · **RFC:** §6.2, §6.3

### Context

ADR-0021 built the first delivery path with in-process handlers and said that when Kafka lands the handlers become consumer handlers. Two facts complicate a straight replacement: ~300 existing integration tests exercise the handlers, and the handler contract has to be one that both a test and a Kafka consumer can run.

### Options

**A. Replace the in-process path with Kafka outright.** One path, no drift.

**B. Two transports behind one seam.** Kept the fast loop and a rollback; two code paths can drift.

**C. Keep in-process for domain handlers and use Kafka only for new consumers.** The events the RFC says flow through Kafka would not.

### Decision

Kafka is the only transport (option A, as closed by ADR-0033). The handler contract is the seam: a handler function and idempotency through `processed_events` written in the handler's own transaction. A consumer opens the transaction, checks and writes `processed_events` together with the effect, commits, then commits the offset (`libs/eventing` `Deliver`). A consumer that fails past its retry budget parks the event (ADR-0031, including what happens when the park is refused) and advances, so a poison message cannot stop a partition. Handler suites run against the same handlers a consumer runs; end-to-end tests run on Kafka.

### Consequences

**Positive.** One path, so no transport drift. The same handlers are proven by the handler suites and by the end-to-end runs.

**Negative.** Kafka and the Schema Registry are required for any cross-service effect, including in development (ADR-0033). Events of different aggregates, and so of different topics, are unordered: a consumer that needs a parent event must make its retry window explicit, or guard by the event's sequence number (ADR-0037).

### Reversal trigger

None anticipated: Kafka is the only integration between services.

The original record, with the in-process transport and the relay publish step it describes, is kept as [ADR-0029 (legacy part)](#adr-0029-legacy-part--two-event-transports-behind-one-seam-in-process-and-kafka).

---

## ADR-0030 — Event contracts: Protobuf, generated code, and client library selection

**Status:** Accepted (project owner, 2026-11-26) · **Date:** 2026-11-18 · **RFC:** §6.4, §6.8 · **Builds on:** ADR-0008

> **Note (2026-12-10):** the contract decisions (Protobuf, generated code, clients, topic routing by `event_type` prefix) stand. Notes that name the outbox row or the relay describe where the event was stored and who sent it when this was written; the sender is now the publish workflow (ADR-0037) and `libs/relay` is `libs/eventing`.

### Context

ADR-0008 chose Protobuf with Schema Registry at BACKWARD compatibility but named no libraries and no module layout. Under ADR-0026 every shared package is its own Go module, and the images are built `CGO_ENABLED=0` as a non-root user with a per-module Docker closure check. Two later needs touch the contracts: the `outbox` table has no `trace_id`/`span_id` columns (ADR-0032), and `course_published` carries no instructor id, which is why per-course analytics cannot enforce instructor ownership (findings register, F-18).

### Decision

- A new module, `libs/events`, holds the `.proto` files, generated Go code (committed, so contributors can build without the toolchain), the envelope, and a codec for the registry's wire format. It depends on no service.
- `course_published` gains `instructor_id`; trace and actor are carried with the event (the outbox that stored them is gone: the actor travels as workflow context and the trace as a record header, ADR-0037).
- A bootstrap script registers every subject at BACKWARD compatibility, idempotently; CI fails on an incompatible change using golden files.
- **Client libraries: not chosen here.** The candidates are a pure-Go Kafka client (franz-go is the leading candidate), the official MongoDB Go driver, Asynq (ADR-0013), and the OpenTelemetry and Prometheus Go libraries. Each is selected, with its version and the current-documentation check recorded in this ADR, before its first use. The selection criteria are fixed now: pure Go (no cgo), actively maintained, a context-aware shutdown, and a license compatible with the project.

### Consequences

**Positive.** One place defines the contract; breaking it fails CI; trace and actor data are available to every consumer.

**Negative.** Generated code in the repository produces noisy diffs; every event change is a migration plus a schema change; the library choice stays open until the first phase that needs it, which is a deliberate delay.

### Reversal trigger

If registry compatibility checks block legitimate evolution more than they prevent breakage, or if generated-code churn dominates review, revisit the encoding (the RFC's Avro alternative was rejected for Go ergonomics, ADR-0008).

### Note (2026-11-30): section order

This record's order is Context, Decision, Consequences, Reversal trigger, then dated implementation notes. It has no Options section (the alternatives are named inside Decision). `Reversal trigger` after `Consequences` is the template's order (Appendix); records 0031 and 0032 follow the same order.

### Implementation notes (2026-11-18, `libs/events`, `libs/asynqx`, `libs/mongostore`, `libs/telemetry`)

These record what was built and chosen. The ADR was `Proposed` until the Kafka client library was chosen and the owner accepted it on 2026-11-26.

- **Protobuf toolchain:** buf v1.75.0 (Apache-2.0) and protoc-gen-go v1.36.11 (BSD-3-Clause), matching the `google.golang.org/protobuf` v1.36.11 runtime *(update 2026-11-29: every module's go.mod now has the runtime at v1.36.12; the generator stays pinned at v1.36.11 in `libs/events/generate.sh`, which keeps the committed `gen/` output byte for byte, and a newer runtime accepts code from an older generator)*; generated code is committed and `generate.sh` reproduces it byte for byte. Confluent's wire format (magic byte, 4-byte schema id, message-index list) was checked against Confluent's documentation; a real Confluent client has **not** yet read these bytes (Phase 3).
- **Registry client:** standard-library `net/http`, no third-party dependency. Twelve subjects registered at BACKWARD against a real Schema Registry; an additive change was accepted and a field-type change rejected (409).
- **Compatibility guard:** wire bytes carry only field numbers, so a rename is invisible to them. The golden files therefore also store the payload as JSON with field names and a per-field name/number/kind signature.
- **Kafka value format:** a framed Envelope with the payload as bytes (RFC §6.4), not a framed per-event message with the envelope in headers.
- **`schema_version`** is defined as the registry version of the payload's subject; a convention the registry does not enforce.
- **Topic routing:** an event's aggregate type (`user`, `course`, `enrollment`) does not match the RFC topic names (enrollment events use `course`; `progress.course_completed` uses `enrollment`). The publisher routes by `event_type` prefix (`events.Types()` holds the map); emitters are not changed.
- **Only eight event types are emitted today** (identity 3, course 2, enrollment 2, progress 1). RFC §6.5's other events (`CourseCreated`, `LessonCompleted`, `CertificateIssued` and so on) have no producer and no message yet.
  - **Update 2026-11-24 (DR-026):** the catalogue is now **eleven** event types and 15 registry subjects: `progress.lesson_completed`, `progress.certificate_issued` and `course.publish_failed` were added as BACKWARD-compatible messages with golden files, after the E2E run found RFC §6.5 listed them but nothing emitted them. `CourseCreated`, `CourseVersionCreated` and `CoursePublishRequested` still have no producer and no message.
- **Other libraries, verified against the module proxy and source:** Asynq v0.26.0 (MIT) with robfig/cron/v3 v3.0.1; official MongoDB Go driver v2.10.0 (Apache-2.0); OpenTelemetry v1.44.0 *(update 2026-11-29: go.mod now has otel and otel/sdk at v1.47.0 in every module)* and prometheus/client_golang v1.24.1 (Apache-2.0; v1.25.0 exists but needs protobuf v1.36.12, which would skew the single-version rule); AWS SDK for Go v2 S3 v1.115.0 (Apache-2.0) for asset storage. The licences for the telemetry libraries were stated from memory by the agent and should be re-checked against the module sources before the defense. The **Kafka client** was still unchosen at this point; see the next note.

### Implementation notes (2026-11-24, `libs/kafka`): Kafka client

- **Chosen: franz-go** `github.com/twmb/franz-go` v1.22.3 (published 2026-11-09, the latest on the module proxy when checked), with `pkg/kadm` v1.20.0 for topic administration; `pkg/kmsg` v1.15.1 and `github.com/pierrec/lz4/v4` v4.1.33 come with it. **Licence:** BSD-3-Clause for franz-go, kadm and kmsg (the LICENSE files in the downloaded modules are identical and were read); lz4 carries a BSD-style licence (header read, text not compared to the SPDX template). **Pure Go:** `CGO_ENABLED=0 go build` of the module succeeds. This satisfies the four criteria above: pure Go, actively maintained (a release within the last month of the check; maintenance cadence beyond that not assessed), context-aware (`PollFetches(ctx)`, `ProduceSync(ctx)`, `CommitRecords(ctx)`), licence compatible. The choice rests on the module source and the proxy listing, not on a comparison trial with `segmentio/kafka-go` or `confluent-kafka-go` (the latter needs cgo, which the images forbid).
- **Verified against a real broker** (`apache/kafka:3.7.0`, the compose image, through `testenv.SetupKafka`): produce and consume round trip with key and headers; ordering per key across partitions; a consumer cancelled mid-handler leaves its record uncommitted and the next consumer of the group receives it, nothing lost; a poison record exhausts its budget, fires `OnExhausted`, and the healthy record behind it on the same partition is handled and the offsets advance; a graceful drain finishes the in-flight handler and commits; in-flight work stays within `MaxInFlight`; a consumer joining mid-stream loses nothing; a single broker stopped, and killed without grace, then restarted while four producers are mid-flight leaves exactly the produced records on the topic, in order per key, with no duplicates (single broker, data intact).
- **A test found a default that matters:** franz-go does not retry an EOF on the first read of a connection (it assumes a TLS or SASL misconfiguration), and a restarting broker behind a port proxy produces exactly that. Both clients set `kgo.AlwaysRetryEOF()`. Revisit this when TLS or SASL is introduced.
- **Not verified:** multi-broker behaviour (replication, leader election, `min.insync.replicas`); TLS and SASL; throughput and consumer lag under load; a Confluent-format consumer reading `libs/events` bytes through this transport (still the Phase 3 interop item above); crash recovery when the broker also loses its producer-state snapshot; `govulncheck` on the new dependencies.
- **Topic list** is in `libs/kafka/topics` (RFC §6.5, three partitions, replication factor one) and equals docker-compose's `kafka-init` (a unit test compares them). The partition count is still the RFC §20 (D5) placeholder.
- **Was open when written (now accepted, 2026-11-26; the relay and consumers use this module):** what a consumer does when `OnExhausted` cannot park (ADR-0031's open item) was left to the hook, which had no error return and always let the offset advance. *(Closed 2026-11-26, B-06/B-07: `OnExhausted` now returns an error and the `libs/eventbus` hook holds the record until the sink accepts it; see `libs/eventbus/README.md`.)*

---

## ADR-0031 — MongoDB archive, dead-letter parking, and replay

**Status:** Accepted (project owner, 2026-11-26); the identity-relay gap noted in the amendment of 2026-11-29 is closed; retention amended by ADR-0047 · **Date:** 2026-11-18 · **RFC:** §5.4, §6.9 · **Builds on:** ADR-0004 · **Closes:** ADR-0021's "no dead-letter store"

> **Note (2026-12-10):** the archive, parking and replay decisions stand. Implementation notes and amendments below that mention the relay, `libs/relay` or the outbox id record how events were parked and ordered when they were written; a publish that gives up is now parked by the publish workflow (consumer name `relay` kept as `PublishConsumer`) and the ordering number is `event_seq` (ADR-0037).

### Context

ADR-0021 records that a poison event past max attempts is marked published and logged, so it is lost for recovery. The baseline requires failures to be diagnosable and lists "Failed Events / Workflow Issues" as a metric. ADR-0004 limits MongoDB to the archive and audit, not aggregates.

### Decision

- `events` and `audit_log` archive every event with its schema id; `failed_events` parks anything a consumer or the publish workflow gives up on, with payload, consumer, attempts and error history.
- A parked event is never dropped and never blocks the stream.
- Replay is by `event_id` through an admin-only endpoint and re-enters the normal idempotent path, so replaying twice has the same effect as once.
- Aggregates stay in PostgreSQL (ADR-0017). A MongoDB outage degrades the archiver and the failed-events view only; analytics and the API keep working.

### Consequences

**Positive.** Closes the drop-on-poison hole (no event that cannot be processed or published is dropped) and makes the ninth analytics metric real.

**Negative.** A second store to run and secure; a replayed event can legitimately repeat an external effect such as an email (RFC §6.6 accepts this); an admin replay endpoint is a new privileged surface that needs its own tests.

### Reversal trigger

If the archive's only users are replay and the failed-events metric, and operating MongoDB costs more than a PostgreSQL table would, revisit ADR-0004.

### Implementation notes (2026-11-18, `libs/mongostore`)

- Collections `events` (archive; `_id` is the `event_id`, so the built-in id index is the uniqueness guarantee), `audit_log`, `failed_events` (unique `(event_id, consumer)`). No TTL index: the archive is permanent.
- **Differs from RFC §5.4:** the RFC names `resolved_at` and an index on `{resolved_at, last_failed_at}`; the code uses `status` (`parked` or `replayed`) plus `replayed_at`. The RFC should follow the code, and will be updated in Phase 9.
- Parking is idempotent per `(event_id, consumer)`: repeats append to the error history (kept to the newest 100 entries; `attempts` keeps the true total). Payloads over 15 MiB are refused (`ErrPayloadTooLarge`). `MarkReplayed` moves `parked` to `replayed` exactly once under concurrency. Re-parking a replayed event returns it to `parked`.
- `CountFailedSince` counts on `last_failed_at`, optionally by status. This is the working definition of the "Failed Events" metric; confirm it in Phase 6.
- **Open, for the consumer-runner phase:** what a consumer does when parking itself fails because MongoDB is down (keep the event retryable, or fail loudly), and whether replay marks before publishing or after.
- Not verified: replica sets, authentication/TLS, performance.

### Implementation notes (Phase 4: archive, dead letters, replay, admin surface)

**Built** (tests against real MongoDB, Postgres and Redis; details in `services/worker/{archive,deadletter,admin}/README.md`):

- `services/worker/archive`: the `audit-archiver` consumer for every `libs/events` type; archive document per `event_id` with `schema_version`, `schema_id` (0 unless a resolver is supplied) and the registry subject in headers; `audit_log` records, idempotent per event, for `identity.user_role_changed`, `course.course_published`, `course.course_archived`.
- `services/worker/deadletter`: `Sink` (park: bounded, idempotent per `(event_id, consumer)`, an error means "not parked") and `Replayer` (handler plus `processed_events` marker in one transaction under an advisory lock, then `MarkReplayed`; replay twice is a no-op, concurrent replays apply once, a handler failing again leaves the record parked with the new error).
- `services/worker/admin`: worker-side HTTP on `ADMIN_HTTP_ADDR` (default `:8093`, loopback in Compose): health and the admin-only failed-events list, detail and replay (admin role plus `RequireFreshPrivilege`). Replay lives in the worker because it must re-run the worker's handlers.
- analytics-api serves the Failed Events metric from `failed_events` (`core/analytics/clients/failedevents`).
- `libs/mongostore` gained replay metadata on parked events (including the outbox id, because mirror handlers order updates by it), `AppendAuditOnce` and `SummarizeFailed`.

**Resolves the open items above:** replay is **apply, then mark** (a crash between them leaves the record parked and the next replay finds the marker and only marks it; the reverse order would risk a lost replay). When parking fails because MongoDB is down, `Sink.Park` returns an error and the transport must keep the event retryable; the transport's behaviour on that error is still its own decision and is **not built here**. *(Update 2026-11-26: built for the Kafka consumers, B-06/B-07. A consumer whose sink refuses a record holds it and retries the sink with backoff, the offset not advanced, until the sink accepts it or the consumer stops; "a parked event is never dropped" now also holds during a MongoDB outage, at the price of the held partition waiting. Not verified end to end against a real MongoDB outage; the E2E `TestAdversarial_MongoOutage_BeyondDefaultRetryBudget_LosesEvents` was not re-run.)*

**Deviations and decisions:**

- **Link-graph relaxation for analytics-api only.** `scripts/check-link-graph.sh` no longer forbids `libs/mongostore` for analytics-api, so the metric is served from `failed_events` directly. identity-api stays forbidden, course-api's rule is unchanged, and `scripts/test-guards.sh` has cases for both. Reason: the alternatives (a worker-side internal endpoint, a read-model event mirrored into Postgres) add a hop or a migration for one admin metric. Cost: analytics-api now links the MongoDB driver and depends on MongoDB for that one route (503 when it is down, nothing else affected; it connects lazily).
- The audit-archiver must be registered **only in Kafka mode** (in in-process mode a failing handler fails the whole relay row, so a MongoDB outage would burn attempts for every consumer). It is not registered anywhere yet.
- The worker gets an HTTP surface (it had none) for the admin routes. `RequireFreshPrivilege` has no token-version source in the worker (it cannot read `identity.users`), so a Redis miss counts as version 1, as in course-api.
- The Failed Events workflow half (`WorkflowIssuesSource`) is not built; `/analytics/issues` reports `workflow_issues: null`. Recommended: a `course.publish_failed` event mirrored into analytics. **Built 2026-11-24 (DR-026):** `course.publish_failed` is emitted and mirrored into `analytics.publish_failures` / `workflow_issue_stats`, and `workflow_issues` is now an object (failed publishes since the event existed).
- `MONGO_URI` is optional everywhere: unset or unreachable degrades archive, parking, replay and the metric, and nothing else.

**Not verified:** the relay's give-up path (`libs/relay`) still marks a poison row published until the dead-letter hook is wired to `Sink`; replay under Kafka and of Protobuf payloads; a MongoDB replica set, authentication or TLS; the admin port from the built image or Compose; anything about throughput. Replay is not written to `audit_log` (who replayed what is not recorded).

### Note (2026-11-25, E10 and E13 fixes; still Proposed)

*Historical pointer (2026-11-30): "still Proposed" is the status on 2026-11-25. The project owner accepted this ADR on 2026-11-26; see the `Status` line, the index, and the amendments of 2026-11-27 and 2026-11-29.*

- **Admin surface fails closed.** The 2026-11-18 note above says the worker's `RequireFreshPrivilege` treats a Redis miss as version 1. E10 showed the consequence: after a Redis flush the old token of an admin demoted from version 1 got 200 on `GET /api/v1/admin/failed-events`. The worker (and `GET /analytics/issues` in analytics-api) now use `auth.RequireFreshPrivilegeStrict`: a miss is 401 `token_stale`. Cost: a bounded lockout of admins from these two surfaces after a flush (identity's re-seeder runs every 15 s and rewrites versions above 1; a version-1 admin is unlocked by login, refresh or any identity `/me` or admin call). The alternative (reading `identity.users`) is refused by ADR-0022 to 0024. See DR-022.
- **Replay is audited.** Each replay attempt appends an `audit_log` entry per consumer outcome (`failed_event_replayed`: admin id from the verified token, event id, consumer, outcome); entries are per attempt (no `event_id`, so the unique partial index does not collapse them). A failed audit write is logged and counted and does not undo the replay.
- **Archive carries its source.** Over Kafka the archive document stores the frame's registry schema id as `schema_id` and the record's topic, key, partition and offset, carried to the handler in the context (`relay.Source`). In-process delivery stores `schema_id` 0 (header `schema_id_source: none`) and no coordinates. `schema_id` is the topic's envelope schema, as the frame header carries it, not a per-event-type payload schema.
- **Audit set follows the RFC table:** role change, publish, publish failure, archive, certificate issuance.

### Amendment 2026-11-27 — a refused park holds the partition

"A parked event is never dropped and never blocks the stream" holds only while MongoDB accepts the park. When the dead-letter sink refuses a record (MongoDB down, or the payload refused), `libs/eventbus` does not skip it and does not drop it: it holds that record, retries, and the partition stalls behind it. This was decided on 2026-11-26 (owner): skipping would lose the event, and a stall is visible and recoverable. There is no time limit on a hold.

The stall is made visible, not prevented: `dead_letter_held_records{consumer}` (gauge), `dead_letter_park_failures_total{consumer}` (counter) and the alert `DeadLetterRecordHeld` (held for 5 minutes, severity page). Unit tests cover the counters; a real MongoDB outage has not been exercised against a live Prometheus. The earlier open question in the implementation notes ("what a consumer does when parking itself fails because MongoDB is down") is answered by this amendment: keep the event, hold, alert.

### Amendment 2026-11-29 — what is implemented at HEAD (one gap found, then closed)

Checked against the code on 2026-11-29 (branch `week3/microservices`, base b176006). Where the implementation notes above name `services/worker/{archive,deadletter,admin}`, read `core/audit/{archive,deadletter,replay,admin,store}`: the worker was removed by ADR-0033 and ADR-0034 moved the archive, the dead-letter store and replay into the audit service, with replay as a republish to `retry.<consumer>` instead of a re-run of handlers.

**Implemented.**
- Archive: `audit-worker` runs the `audit-archiver` consumer over every topic; one `events` document per `event_id` with the frame's schema id and the Kafka coordinates, and `audit_log` entries for the audited types (`core/audit/archive`; tests `TestArchive_StoresTheKafkaSource`, `TestAuditTypes_MatchTheRFC`, `TestAuditedTypes_EachWritesAnAuditEntry`, `core/audit/integration` `TestArchiver_EndToEnd_CompletenessIdempotencyAndRestart`).
- Parking by consumers: `course-worker`, `analytics-worker`, `notification-worker` and `audit-worker` build a dead-letter sink over `libs/mongostore` and pass it to `libs/eventbus` (`eventbus.WithSink`); a refused park holds the record (amendment 2026-11-27).
- Parking by the relay: `identity-worker` and `course-worker` pass `relay.WithDeadLetterSink` (`core/course/cmd/course-worker/relay.go`, `core/identity/cmd/identity-worker/wire.go`; identity's sink is `deadletter.go`, built only when `MONGO_URI` is set); `libs/relay` tests `TestRelayPublish_PoisonRowIsParkedAndDoesNotBlockOthers` and `TestRelayDeadLetter_ParkedBeforeDrop_RefusedParkKeepsTheRow`.
- Replay by `event_id`, admin only, republish then mark, a second replay is a no-op (`core/audit/replay`, `core/audit/admin`; `TestReplay_*`, `TestReplay_RepublishesToTheConsumersRetryTopic_AppliedOnce`). Replay is audited (`failed_event_replayed`).
- MongoDB outage: `MONGO_URI` is optional for analytics-api, whose failed-events metric answers 503 without it; the archiver's lag grows and catches up (E2E E13).
- Proof of the phase: E2E E04 and E13 (2026-11-26 runs, matrix rows E04, E13, AD-1, B-4.3).

**Gap found, now closed (2026-11-29).** The decision says `failed_events` parks anything "a consumer or the relay gives up on", and that a parked event is never dropped. `identity-worker` runs a relay (`identity.outbox`) built without a dead-letter sink (`core/identity/cmd/identity-worker/wire.go`, `buildRelay` is called with no `relay.WithDeadLetterSink`, and the worker has no MongoDB configuration). With no sink `libs/relay` keeps its old behaviour: after the attempt budget it logs the row, keeps `last_error` and marks it done, so an identity event that fails for a reason other than a broker outage (for example an encoding failure) is dropped and is not in `failed_events` and cannot be replayed. The same holds when `MONGO_URI` is unset for the consuming workers.

**Closure.** `identity-worker` now passes `relay.WithDeadLetterSink` (`buildRelay` takes the sink) with a `parkSink` over `libs/mongostore`, copied from course-worker's `deadletter.go` as analytics-worker and notification-worker did theirs; `MONGO_URI` is optional exactly as in course-worker (when unset, a start-up warning and the old log-and-drop). A poison identity row is parked in `failed_events` (consumer `relay`, payload, error, attempts, outbox id) before it is marked published, and a refused park leaves the row unpublished. Proof: `core/identity/cmd/identity-worker` `TestIdentityWorker_PoisonOutboxRowIsParkedInFailedEvents` (Postgres and MongoDB containers; unit tests `TestParkSink_*`). Not exercised: a live Kafka encoding failure on a running stack, and replay of such a record through `audit-api` (audit's replay tests use their own records). Two smaller limits stand: an Asynq job that exhausts its retries is archived by Asynq and logged and is not parked (the ADR names consumers and the relay only), and a real MongoDB outage has not been run against a live Prometheus.

**Amendment (2026-12-01): Asynq jobs that exhaust their retries are parked too.** The supervisor's Week 3 review asked for it. The 2026-11-29 closure above left one limit: an Asynq job that used its retries was archived by Asynq and logged only. Now `asynqx.ExhaustedHandler` (`libs/asynqx`) logs it and hands it to the worker's sink, which writes a `failed_events` record built by `mongostore.JobParkInput`: consumer `job:<task type>`, event type `asynq.job_failed`, topic = the Asynq queue, aggregate id = the task id, the task payload, the attempts (retries plus the last) and the error. The event id is a UUID derived from the queue and the task id, so the audit API can address it and parking the same task twice updates one record. All four workers with Asynq pools do it (course, identity, analytics, notification); a refused or failed park is logged and the task stays archived in Asynq, because Asynq cannot hold a task. `dead_letter_total{consumer="job:<type>"}` counts it, so the existing `DeadLetterRateHigh` alert covers jobs as well as events. The record is **not replayable**: `audit-api` replay answers 422 `replay_refused` for a `job:` consumer, because there is no retry topic and the scheduled jobs run again on their next tick. Proof: `TestAsynqJobThatExhaustsItsRetriesIsParkedInFailedEvents` (`core/course/cmd/course-worker`: real Redis, Asynq server and MongoDB), `TestExhaustedHandler` (`libs/asynqx`), `TestJobEventID_IsADeterministicUUID` and `TestJobParkInput` (`libs/mongostore`), `TestReplay_UndecodableRecordIsRefused/a_failed_Asynq_job` (`core/audit/replay`). Not exercised: the same path through identity, analytics and notification against live MongoDB (their wiring is the same one line and is covered by unit tests only), and the Failed Events analytics count now includes job records (it counts `failed_events` documents).

---

## ADR-0032 — Observability in Week 3: trace context through the event envelope

**Status:** Accepted (project owner, 2026-11-26) · **Date:** 2026-11-18 · **RFC:** §12 · **Would supersede:** DR-019

> **Note (2026-12-10):** the decisions (trace context in the envelope, the metric set, the span plan) stand. Implementation tables and verification notes below describe the outbox row and the relay span as built; ADR-0037 replaced them with context carried through the workflow, `event_publish_total` and the publish alerts.

### Context

DR-019 (2026-11-06) kept observability out of Week 3 on the grounds that the weekly plan is a cadence, not a gate, and said that if the reviewer meant the Execution Guidelines' "basic monitoring and tracing available" as a hard requirement, the entry would be superseded. The project owner has confirmed (2026-11-18) that it is required, and that Week 3 is the last stage before external review and defense, so nothing can be deferred past it.

### Decision

- OpenTelemetry in every service, exported to Jaeger; W3C trace context is carried from the request through the workflow to the Kafka record header, and continued by Kafka consumers and Asynq jobs, so one trace spans request to delivery (RFC §12.2).
- Prometheus metrics at `/metrics` on every service: RED per route, plus publish outcomes (`event_publish_total`), consumer lag, queue depth and retries, dead-letter totals, workflow outcomes and DB pool use (RFC §12.3). Labels use route templates, never raw identifiers; a test fails on unbounded cardinality.
- Grafana dashboards and Prometheus alert rules are provisioned from the repository.
- Alerting is on the rate of dead-lettering and on events stuck retrying their publish (`EventPublishRetrying`, `EventPublishFailed`), not on a single event (RFC §6.9).
- Scope is "basic": the full RFC list is the target, and what is not reached is recorded as not built rather than implied.

### Consequences

**Positive.** An asynchronous pipeline becomes diagnosable; the deliverable is met rather than argued.

**Negative.** Instrumentation adds a dependency to every service (the link-graph budget must be extended deliberately, ADR-0026); sampling and exporter settings are new configuration; observability code touches hot paths.

### Reversal trigger

If instrumentation overhead shows up in the latency targets (RFC §13.1), lower the sampling rate before removing spans.

### Implementation notes (2026-11-18, `libs/telemetry`)

- OpenTelemetry v1.44.0 *(v1.47.0 in go.mod as of 2026-11-29)* exporting OTLP over HTTP; the module is complete and tested but **not wired into any service** yet. Disabled mode is a true no-op.
- **Errors-always-sampled is only partly achievable.** The SDK cannot decide to keep a trace from a later error. The implementation records every span and exports a span that ends in error even when its trace was not sampled, so an unsampled failing request shows in Jaeger as a **fragment** (the failed span, not its siblings). Whole-trace capture needs tail sampling in a collector, which is not built. Say this plainly in the defense.
- **Link-graph cost:** any binary that imports the module links gRPC (66 packages) and protobuf through the OTLP exporter. Wiring telemetry into identity-api and analytics-api will change their package counts; the budget in `scripts/check-link-graph.sh` must be extended deliberately when that happens, not silently.
- **Metric names** are fixed (they are what the Prometheus alert rules and Grafana dashboard query): `http_requests_total{route,method,status}`, `http_request_duration_seconds{route,method}`, `outbox_backlog`, `outbox_oldest_unpublished_seconds`, `kafka_consumer_lag{group,topic}`, `asynq_queue_depth{queue}`, `asynq_retry_count{queue}`, `dead_letter_total{consumer}`, `workflow_started_total`, `workflow_completed_total`, `workflow_failed_total`, `db_connections_in_use`, `db_connections_max`, `event_processed_total{consumer,outcome}`. HTTP metrics label by route template, with a constant for unmatched routes; a test fires 20,000 distinct paths and expects a small constant number of series.
- **Provisioning (`observability/`):** Prometheus v3.16.0, Grafana 13.3.1, Jaeger all-in-one 1.76.0, Mailpit v1.34.0; eight alert rules and one 12-panel dashboard at the time (2026-11-25; there are now ten rules and the dashboard JSON has 13 panels). The alert thresholds are **development placeholders**, not tuned values. The worker's metrics port (9100 in `prometheus.yml`) is an **assumption** that must match what the worker serves once instrumented. `asynq_retry_count` is treated as a gauge.
- Not verified: a trace through real Jaeger, the app scrape targets coming up, the dashboard rendering with data.

### Implementation notes (2026-11-24, Phase 7 instrumentation: HTTP, DB, Redis, Temporal, Asynq, metrics)

**What is built.** `libs/telemetry` is wired into identity-api, course-api, analytics-api and the worker through one call, `libs/infra` `Dependencies.Observe`. Configuration is `config.Telemetry` (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`, `OTEL_TRACES_SAMPLER_ARG`, `METRICS_ENABLED`, `METRICS_HTTP_ADDR` default `:9100`). Tracing off (no endpoint) installs nothing; an unreachable collector never blocks start-up or a request and logs one WARN a minute; shutdown flush is bounded at 5 s.

| Piece | Where | Note |
|---|---|---|
| HTTP tracing and RED | `router.Options.Observe` | route templates (`c.FullPath()`), `unmatched` constant; `trace_id` and `span_id` in the access log; `smartcourse.request_id` on the span; probes not traced |
| `/metrics` | API port (three services), `METRICS_HTTP_ADDR` (worker) | **unauthenticated by design**; compose publishes on 127.0.0.1 only; the worker's is not the admin port |
| DB, Redis spans | `db.EnableTracing`, `cache.EnableTracing` | hand-written (no `otelgorm`/`redisotel`: no extra module); only under a request span; Redis key and SQL values never recorded |
| Temporal | `temporal.Observe` | `go.temporal.io/sdk/contrib/opentelemetry` v0.8.1 (MIT), resolves to the repo's otel v1.44.0 (v1.47.0 in go.mod as of 2026-11-29) and sdk v1.50.0 (v0.9.0 needs otel v1.45 and sdk v1.51, which the hygiene guard would reject as skew) |
| Trace into the outbox | `outbox.Write` | trace and span from the context span, actor through a resolver hook installed by `libs/infra` (a direct `libs/auth` import would have forced every module that requires `libs/relay` to change its go.mod) |
| Metrics fed | outbox gauges (15 s poller, identity, course, worker), `asynq_*` (worker, Inspector), `db_connections_*` (all), `workflow_*` (worker interceptor) | a metric a binary never feeds is not exported |
| Defined, not fed | `kafka_consumer_lag`, `event_processed_total`, `dead_letter_total` | `countParked` wraps the dead-letter store; nothing builds the sink yet |
| Cardinality | `telemetry.CheckLabels` | fails on any label outside a bounded set; run against every service's registry |
| Asynq jobs | `Server.Handle` | span and `job_id` logger per attempt; fresh trace (payload traceparent is a later step). Also fixes `Inspector.Stats` on a queue that never held a task |

**Link-graph cost (measured with `go list -deps`).** identity-api 388 to 553 packages, analytics-api 453 to 618, course-api 655 to 725, worker 747 to 813. `scripts/check-link-graph.sh` now carries a package budget per binary (about 5% over today); identity-api and analytics-api still may not link Temporal, Asynq, Kafka or another service.

**Verified live (disposable compose project, 2026-11-24).** Prometheus scraped the four targets UP; a request to course-api produced a Jaeger trace with HTTP, Postgres and Redis spans and the matching `platform.outbox` row (trace id, span id, actor); the dashboard's 13 panels' expressions ran against Prometheus. The tests run against real Postgres and Redis (testcontainers) and an in-memory span exporter.

**Not verified or not built.** The relay, Kafka consumer and Asynq-enqueue spans (the trace stops at the outbox row; the relay must continue it); tail sampling (the fragment limitation above stands); a real Temporal server (workflow counters and the interceptor were tested with the SDK's test environment); alert thresholds (all placeholders); load and overhead; panels rendered in a browser; production hardening of `/metrics` (it relies on network placement).

### Implementation notes (2026-11-24, Phase 7 events: the trace and the metrics through the pipeline)

**What is built.** One request is one trace through the event pipeline, on both transports, and the three metrics that were defined but empty are fed.

| Hop | How | Where |
|---|---|---|
| Relay | A per-delivery span that continues the trace stored on the outbox row. The row has `trace_id` and `span_id` and no header, so a traceparent is built from the two (`TraceparentFromIDs`, sampled flag set) and the relay span is the child of the stored span, which is the HTTP server span. The seam is an observer option on the relay (`relay.WithObserver`, start and finish callbacks); `libs/relay` imports no tracing library, the worker implements it (`transport.RelayObserver`). Relay log lines carry `event_id` | `libs/relay`, `services/worker/transport/observe.go` |
| Produce | `StartProduce` child of the relay span; its traceparent is put in a Kafka record header `traceparent` | `transport.Publisher` |
| Consume | The runner reads the header (falling back to the envelope's trace ids when absent), starts a consume span per record and group around the handlers, so the handlers' DB spans nest under it | `transport.Runner` |
| Queue | The delivery handler stores the traceparent of the span it runs under in `notification.deliveries.traceparent` (migration `000002`); the sweeper enqueues each row under it; `asynqx.Client.Enqueue` starts an enqueue span and sets the Asynq task **header**; `Server.Handle` continues from it | `services/worker/notification`, `libs/asynqx` |

Decisions. (1) The trace rides in Asynq task headers, not the payload, because the payload feeds the deterministic task id and old queued tasks must still deliver: no payload shape change, so no compatibility shim, and a test pins `DeliveryPayload`. (2) The delivery-row migration is worth it: the sweeper runs seconds later in a background loop that is in no trace, so without a stored traceparent the job could only be the root of a new trace. It is nullable metadata with a tested down path. (3) `kafka_consumer_lag{group,topic}` is the total over a topic's partitions from the brokers (`libs/kafka.LagReader`, polled every 15 s); partition and offset are not labels because they depend on topic configuration and churn on rebalance, while group (one per consumer name) and topic (four) are fixed by code. (4) `event_processed_total` counts per handler run with outcomes `processed`, `duplicate` (`relay.DeliverEvent` reports it), `failed` and `dead_lettered`; in-process it comes from a relay hook. (5) `dead_letter_total` is fed because `startTelemetry` now returns the Observability and the sink is built over `countParked(mg, o.Metrics)`; both give-up paths (the relay, and a consumer past its budget) use that one sink. (6) Tracing off adds nothing: no observer, no record header, no stored traceparent.

**Tests.** `TestWorker_OneTraceAcrossPipeline` (both transports; real Postgres, Redis, Kafka; in-memory span exporter): a course enrollment request to the in-process enrollment routes arrives with a known trace id, and the HTTP server span, the outbox insert, the relay span (child of the HTTP span), in kafka mode the produce span and a consume span per group (children of the produce span), a handler DB span under the consumer (relay in-process), the Asynq enqueue span and the delivery job span (a descendant of the handler span and the HTTP span) all carry that id. `TestWorker_Metrics_KafkaOutageAndRecovery`: broker stopped, enrollments still accepted, `outbox_backlog` rises, `outbox_oldest_unpublished_seconds` grows, broker restarted, both return to 0 and `kafka_consumer_lag` to 0. `TestWorker_DeadLetterTotal_*`: parking increments the counter on both transports and on the relay's own give-up (`consumer="relay"`); a refused park does not. `TestWorker_TracingDisabled_*`. Cardinality: `CheckLabels` runs on the worker registry after real traffic. Mutation-checked (the change was made, the named test failed, the change was reverted): not injecting the record header; the consumer ignoring the header and the envelope; the job ignoring the task header; the sweeper ignoring the stored traceparent; not starting the lag poller; `countParked` returning the store unwrapped.

**Verified live (2026-11-24, disposable compose project `sc-obs2`, worker and identity-api images built from the working tree, `EVENT_TRANSPORT=kafka`, Jaeger, Kafka, Schema Registry with the real subjects registered, MongoDB, Mailpit, Postgres, Redis; removed with `down -v`).** One `POST /api/v1/auth/register` carrying a known `traceparent` produced one Jaeger trace of 34 spans: the identity-api server span and its Redis and Postgres children including `INSERT outbox`; `outbox relay publish` (worker, child of the server span); `identity.events publish` (producer, child of the relay span); four `identity.events process` consumer spans (one per group: analytics, instructor mirror, notification, audit), each a child of the produce span with its handlers' SELECT and RAW spans under it; `notification:deliver enqueue` (child of one of the consume spans: the span ids were read from the Jaeger API, but which group it is was not checked) and `notification:deliver process` (its child) with its own DB spans. Mailpit held the welcome mail. The worker's `/metrics` showed `event_processed_total{outcome="processed"}` for the four groups, `kafka_consumer_lag{group,topic}` at 0 for every group/topic and `outbox_backlog 0`.

**Not verified or not built.** `dead_letter_total` and the outage metrics were checked by tests, not in the live stack. The SMTP send has no span of its own (the job span covers it). The stored span id is the HTTP server span, so a row written by code that ran under a child span (a DB span is never put back in the context, so none today) would parent the relay under that child. The sampled flag is always set when continuing from the row's ids, so a trace the HTTP side sampled out (ratio below 1) is still exported from the relay onward, as a fragment without its root. Tail sampling, behaviour under load and tracing overhead, Temporal workflow spans in the same trace (the publish workflow starts from the HTTP request but was not part of this run), Grafana panel rendering, and alert firing remain as before. The in-process relay does not count `dead_lettered` in `event_processed_total` (its give-up is counted by `dead_letter_total`).

### Amendment (2026-12-07): Kafka UI added to the local observability profile

**Status:** Accepted, implemented (project owner request, 2026-12-07).

A read-only Kafka UI (`kafbat/kafka-ui`, open source, self-hosted; pinned by tag and digest) is added to the `observability` profile of `docker-compose.yml` on `127.0.0.1:8094`. It lets a reader see the topics, the decoded events (through the Schema Registry), the message headers including `traceparent`, and each consumer group's lag, which until now needed `kafka-topics.sh` and log greps.

- **Read-only and optional.** `KAFKA_CLUSTERS_0_READONLY=true` and `DYNAMIC_CONFIG_ENABLED=false`: no topic or message can be created, changed or deleted from it. No service depends on it; the `core` and `workflow` profiles are unchanged (checked: the service lists are identical to before).
- **Not a consumer of the system's groups.** It browses with its own short-lived consumers and creates no consumer group of its own (the six existing groups were the only ones listed afterwards), so it does not hold partitions or add lag.
- **Local only.** Like Swagger UI, Grafana and Mailpit it has no authentication and is bound to loopback. It is a development and demo tool, not a production component; production would need authentication in front of it or no UI at all.
- **Alternatives.** AKHQ and Redpanda Console were not evaluated here. Kafka UI was chosen because it is open source and self-hosted, has a read-only switch, and was verified against this stack's Schema Registry on 2026-12-07.

Verified 2026-12-07: it came up healthy, listed the 12 topics, decoded a `enrollment.events` record and showed its `traceparent` header, showed the undecodable demo record as raw text, and recovered on its own after Kafka was stopped and started. Not verified: behaviour with a multi-broker cluster or with broker authentication (the compose stack has neither), and a long-running session.

### Amendment (2026-12-08): pgAdmin, Redis Commander and Mongo Express added to the local observability profile

**Status:** Accepted, implemented (project owner request, 2026-12-08).

Three browsers for the local data stores are added to the `observability` profile of `docker-compose.yml`, all bound to `127.0.0.1`: pgAdmin (`dpage/pgadmin4`, port 8095), Redis Commander (`ghcr.io/joeferner/redis-commander`, port 8096) and Mongo Express (`mongo-express`, port 8097). They replace the need for a desktop client such as DBeaver. All are open source and self-hosted, and pinned by tag and digest.

- **Optional.** No service depends on them and the `core` and `workflow` profiles are unchanged.
- **Read-only where the tool allows it.** Redis Commander runs with `READ_ONLY=true` and Mongo Express with `ME_CONFIG_OPTIONS_READONLY=true`. pgAdmin has no read-only switch; its preloaded server is opened with `default_transaction_read_only=on`, which is a guard against slips and not a lock: the login is the local `smartcourse` superuser and a user can turn the setting off in the UI.
- **Local only, no authentication.** Redis and MongoDB have no password in the local stack, and pgAdmin runs in desktop mode with no login page. The `smartcourse` Postgres credentials are written into the compose file (the same local placeholder the `postgres` service already uses) and into a `/tmp/pgpass` created at container start and pointed to by `PGPASSFILE` (pgAdmin ignores a `PassFile` key once `ConnectionParameters` is present, which is how the first version prompted for a password). None of this is suitable beyond a developer machine.
- **Data is not kept.** The containers have no volumes. Restarting pgAdmin resets its own settings; the databases are untouched.
- **Alternatives.** RedisInsight and DBeaver were not adopted: RedisInsight is source-available rather than open source, and DBeaver is a desktop install, which is what the owner wanted to avoid.

Verified 2026-12-08: all three came up and answered on their ports; Mongo Express refused a database create with 403; Redis Commander refused a key write (403, "read-only mode") and a `SET` through its command console, while key listing worked; pgAdmin imported the preloaded server with the read-only connection option stored. Also checked from inside the pgAdmin container with the same libpq options: the connection needs no password and a `CREATE TABLE` is refused (read-only transaction). Not verified: the pgAdmin UI itself using that password file without a prompt and refusing a write in its query tool, the UIs in a browser, and behaviour on a populated Redis or MongoDB beyond the seeded demo data.

---

## ADR-0033 — Independent services: per-service outbox and idempotency tables, Kafka-only integration, per-service roles

**Status:** Accepted (project owner, 2026-11-25); decision 2's `processed_events` superseded in part by ADR-0041 (2026-12-16) · **Date:** 2026-11-25 · **RFC:** §4.4, §6 · **Supersedes in part:** ADR-0021 (in-process relay), ADR-0024 (the shared `platform` schema), ADR-0026 (the worker's coupling), ADR-0029 (dual transport), DR-009 (one worker) · **Plan:** `docs/plans/microservices-split.md`

> **Amended by ADR-0037 (2026-12-09):** the per-service `outbox` table and the relay in each worker (the outbox points below) are removed; events are published by workflows. The rest of this record stands: Kafka as the only transport, per-service `processed_events` and `idempotency_keys`, per-service roles. `libs/relay`, mentioned below, is now `libs/eventing`.

### Context

The Week 2 review accepted the module split and fixes and asked for two things to make the services genuinely independent: the shared worker still imported `course` and `analytics` code (so the Temporal workflows should move into their own service, and each service should run its own relay), and each service needed its own outbox table instead of the shared `platform.outbox`. The shared worker and the shared `platform` schema were the last two couplings left from ADR-0021 and ADR-0024, both of which recorded them as stopgaps ahead of Kafka.

### Decision

1. **No service imports another service's code.** Services share `libs/*` only (the kernel and the contracts). The module-graph guard enforces it.
2. **Each service owns its consumer-idempotency table (`processed_events`) and its HTTP idempotency table (`idempotency_keys`) in its own schema.** `processed_events` exists only where events are consumed (`course`, `analytics`, `notification`). The `platform` schema is removed; a one-off `cutover` migration moves existing rows to the owning service with ids and ordering intact.
3. **Kafka is the only integration transport.** The in-process delivery mode is removed. Each service publishes its own events (by workflow since ADR-0037) and produces after the broker ack. Consumers run in the owning service's worker, one consumer group per consumer name, with the effect and the `processed_events` marker in one transaction and the offset committed afterwards.
4. **Each service has a separate API binary and worker binary** (DR-009's principle, now per service): `identity-api`/`identity-worker`, `course-api`/`course-worker`, `analytics-api`/`analytics-worker`, plus `notification-worker` and `audit-api`/`audit-worker`. (As recorded on 2026-11-25 this list also had `publishing-worker`; ADR-0036 folded it into `course-worker`.)
5. **Independence is enforced by the database.** Each service connects with its own Postgres role with rights on its own schema only; a table-driven test proves that every role is refused on every other schema (for example `svc_identity` cannot read `course`). One database remains, with per-service schemas and roles; the design survives a later database split because every guarantee below is per schema.

### The rule that keeps dual writes out

The `processed_events` marker (consumer) is written in the **same database transaction as the effect it protects, in the owning service's schema**. That is what makes splitting the tables safe. It would be broken by: a `processed_events` table detached from the effect it guards; a service writing events for state another service owns; or copying `processed_events` state between tables asynchronously (a mirror-and-sync scheme is itself a dual write, and no unified view is needed because each table is read only by its owner). The producer side of this rule is ADR-0037's: the change commits as the first step of a workflow and the publish is the last.

### Consequences

**Positive.** Services can be built, tested, scaled and (later) deployed independently; the guarantees no longer depend on every service sharing one schema; the database proves the boundary.

**Negative.** Eleven binaries (ten long-running plus the identity-admin CLI) instead of four. Kafka and the Schema Registry are required for any cross-service effect, including in development. Cross-service causal order is not guaranteed (an event may arrive before the one it depends on): consumers must tolerate a missing dependency by retrying for long enough (the default budget is about a minute) or by keeping a pending state. "Published" now means the broker acknowledged; how far a consumer is behind is Kafka lag. Each worker prunes its own tables.

### Alternatives considered

- **Mirror each service's `processed_events` into a unified table** to keep a single view: rejected (asynchronous copying is a dual write, needs constant sync jobs, and the single view is not needed).
- **Separate databases per service:** not required by the review; deferred. Nothing here prevents it.
- **Keep the in-process transport for development:** impossible across independent services (it ran other services' handlers).
- **Store consumed offsets in the service database instead of `processed_events`:** workable but needs partition-assignment handling; per-event markers are simpler and already proven by the end-to-end tests.

### Reversal trigger

If operating ten long-running binaries proves too costly for the team, merge API and worker per service into one binary (a runtime role flag) without changing the data model.

---

## ADR-0034 — The audit service: archive, dead-letter store, and replay as republish

**Status:** Accepted (project owner, 2026-11-25); amended by ADR-0041 (no `processed_events`) and ADR-0047 (retention, replay limit, replay answers 202) · **Date:** 2026-11-25 · **RFC:** §6.8, §6.9 · **Related:** ADR-0031, ADR-0033

### Context

With services independent, nothing may re-run another service's handlers. The Week 3 replay re-invoked a consumer's handler by importing it into the worker; that cannot survive the split. The event archive, the audit log and the failed-event store are cross-cutting: one consumer reads every topic and one store holds every service's failures.

### Decision

- A separate **audit service** owns the MongoDB store (`events` archive, `audit_log`, `failed_events`). `audit-worker` is the single consumer of every topic and its own retry topic, idempotent by event id in Mongo. `audit-api` lists, shows and replays failed events (admin role only, fail-closed token freshness).
- **Each service's worker parks its own exhausted events** into `failed_events` (park before drop; with no store configured the event is logged and dropped as before). The audit service lists and replays them.
- **Replay is republish.** `audit-api` encodes the stored record and produces it to `retry.<consumer>`; the consuming service's own consumer group handles that topic through its normal idempotent path. The order is produce first, mark replayed second, then an audit entry with the admin's id: a failure in between leaves the record parked and a second replay is absorbed by `processed_events`. A record that cannot be decoded or encoded, an unknown event type, a missing schema id or a consumer not in the known list is refused and stays parked (replaying garbage, or into a topic nobody reads, would mark the event done and lose it).
- `analytics-api` reads the failed-event counts from the same Mongo collection through `libs/mongostore`. This read-only use of a store owned by another service is a deliberate, documented exception to independence, kept because the metric is an analytics feature and the shared library is the contract.

### Consequences

**Positive.** One place to see and repair failures and to audit; replay needs no knowledge of any service's code.

**Negative.** Two more processes to run (`audit-api`, `audit-worker`); a retry topic per consumer; the Mongo `failed_events` collection is a shared contract between each worker (writer), `audit-api` (reader and replayer) and `analytics-api` (reader).

### Alternative considered and rejected

Each service owning its own dead letters and replay endpoint is purer but an operator would have to query every service and there would be no unified audit trail.

### Reversal trigger (note 2026-11-30)

None stated when this record was written. ADR-0033's reversal trigger applies to the process count this record adds (`audit-api`, `audit-worker`): if operating ten long-running binaries proves too costly, API and worker are merged per service. No trigger specific to the audit store, the park-before-drop rule or replay as republish has been recorded.

---

## ADR-0036 — Publish workflow runs in course-worker; one task queue

**Status:** Accepted (implemented 2026-12-09); its decision on where the workflows run is superseded by ADR-0039 (2026-12-12) and kept as [ADR-0036 (legacy part)](#adr-0036-legacy-part--publish-workflow-runs-in-course-worker-one-task-queue) · **Date:** 2026-12-09 · **RFC:** §7 · **Related:** ADR-0009, ADR-0025, ADR-0033, ADR-0035 (superseded by this record), ADR-0039

### Context

ADR-0035 moved `PublishCourseWorkflow` into its own service, `services/publishing` (`publishing-worker`), whose only job was that one workflow, and put the activities in `course-worker` on a second task queue. The price was one more Go module, one more image and compose service, a second queue with an `ActivityQueue` field in the workflow input, and a shared contract module (`libs/contracts/publishing`) so the two sides could agree on names. A supervisor review (2026-12) found that Temporal was under-used and that the extra worker was not needed: it did nothing except poll for one workflow.

### Options

- **A. Workflow in `course-worker`, one queue (chosen on 2026-12-09; superseded by ADR-0039).** `course-worker` already ran the Temporal worker for the activities; it now registers the workflow as well.
- **B. Workflow in `course-api`.** Rejected: a Temporal poller would share a process with public HTTP serving, so scaling API replicas would scale pollers, restarting the API would interrupt in-flight activities and readiness would couple to Temporal.
- **C. Keep the separate orchestrator service (the state under ADR-0035).** Rejected for the cost above.

### Decision

- The separate publishing service stays removed: `libs/contracts/publishing`, `services/publishing`, `publishing-worker` and `Dockerfile.publishing-worker` are gone, and so are `TEMPORAL_ACTIVITY_QUEUE` and `PublishWorkflowInput.ActivityQueue`: the activities take the workflow's own queue. Where the workflow, its registration and its contract live, and which process runs them, is ADR-0039 (`libs/contracts/publishflow`, the orchestrator-worker).
- Publish behaviour is unchanged: the claim, the activity graph, no compensation of the live version (RFC §7.4; the failed version's index row and cache key are removed afterwards by `CleanupFailedPublish`, added later), the failure vocabulary and the idempotent `PromoteAndPublish`.
- Host port 9115 stays retired. The compose `workflow` profile is the Temporal UI only (Temporal itself is in `core`).

### Consequences

**Positive.** One module, image, compose service and queue fewer; no separate publishing contract module (`libs/contracts/publishing`; ADR-0039 later added `libs/contracts` for all flows); the queue split and its input field are gone.

**Negative.**
- The `ActivityQueue` field is removed from the workflow input. Temporal ignores an unknown JSON field when decoding, and a test decodes an old-shaped input; but a workflow already running against the old two-queue layout would schedule its activities on a queue nobody polls. This is acceptable only because the system is pre-production with no running workflows to preserve. The project owner confirmed on 2026-12-09 that there are none; revisit this if an environment with live publishes ever takes the change.
- The default queue name changed (`publish-workflows` and `course-activities` to `course-publish`), so any deployment that set `TEMPORAL_TASK_QUEUE` explicitly had to be checked. The queues have since been replaced again (ADR-0037, ADR-0039).

### Amendment (2026-12-09, ADR-0037)

The single `TEMPORAL_TASK_QUEUE` (default `course-publish`) described above was replaced when the other course flows and the identity flows moved to Temporal: the course queue is `TEMPORAL_COURSE_TASK_QUEUE` (default `course-flows`) and the identity queue is `TEMPORAL_IDENTITY_TASK_QUEUE` (default `identity-flows`). The compose `workflow` profile is now only the Temporal UI; Temporal itself is in `core`.

### Amendment (2026-12-12, ADR-0039)

The decision on where the workflow runs no longer holds: the publish workflow, its activities and the rest of the flows run in the `orchestrator-worker`, which has no database access and reaches `course-api` through its unpublished internal API (ADR-0039). `course-worker` no longer runs a Temporal worker; it keeps its consumers and jobs and starts workflows as a client. The superseded text is kept as ADR-0036 (legacy part).

### Reversal trigger

If the publish workflow needs to scale or deploy separately from the consumers and jobs: since ADR-0039 it runs in the orchestrator-worker, which already deploys separately from them and scales by replicas; revisit per-queue scaling there. No numeric trigger has been recorded.

---

## ADR-0037 — Events are published by Temporal workflows; the outbox and relay are removed

**Status:** Accepted (implemented 2026-12-10); duplicates absorbed by `processed_events` superseded in part by ADR-0041; the bounded wait for a result superseded by ADR-0048 (2026-12-28) · **Date:** 2026-12-09 · **RFC:** §6, §7 · **Supersedes:** ADR-0006, ADR-0027 and ADR-0009's scope ("Temporal for publishing only") · **Amends:** ADR-0033 (the per-service outbox table) · **Related:** ADR-0007, ADR-0008, ADR-0030, ADR-0036, ADR-0038, ADR-0039

> **Superseded in part (note added 2026-12-18; the text below is kept as written).** The schema redesign (ADR-0040 to ADR-0045) changed details this ADR names. The events `identity.user_registered`, `identity.user_profile_updated` and `progress.lesson_completed` no longer exist: identity publishes `user_activated` and `user_role_changed` with the user's full state, and a lesson completion is a direct transaction that publishes nothing (the live catalogue is `libs/events/catalog.go`, twelve domain events plus three `resync.*`). Consumers no longer keep `processed_events` (ADR-0041): each is idempotent by its own keys (a `last_event_seq` guard on mirrors, `ON CONFLICT DO NOTHING` on inserts), so the mirrors' `last_event_id` guard is now `last_event_seq`. Temporal no longer shares the application's Postgres server: in compose it runs on its own `temporal-db` container.

### Context

Every service wrote its events to its own `outbox` table in the transaction that changed its state, and a relay in the service's worker published the rows to Kafka (ADR-0006, ADR-0027, ADR-0033). That solves the dual write between a database commit and a Kafka send. A supervisor review (2026-12) asked why events go through a table and a relay when a Temporal workflow can end with a step that publishes the event: Temporal's retries guarantee the step runs, and the project already runs Temporal. The project owner decided to move the write paths to Temporal.

The catch is the step before the workflow. A handler that commits to Postgres and then starts a workflow is again two systems: a crash between them leaves a committed change that no workflow will ever publish. The publish flow already has that gap (it claims the version, then starts the workflow) and carries a 15-minute lease and a reconcile job (ADR-0028) to repair it.

### Options

- **A. Keep the outbox and relay (the state before this record).** One transaction covers change and event; no Temporal in the write path. Costs a table, a polling relay, claim semantics and pruning per service.
- **B. Database first, then start a workflow, with a `pending` row and a reconcile job.** The sketch in the review. Still two systems; every flow needs its own reconcile job. An outbox in other clothes.
- **C. Workflow first (chosen).** The handler starts the workflow by a deterministic id and nothing is committed before that; the database change is the workflow's first activity and its last step hands the event off to a detached publish workflow. If the start fails, the request fails and nothing happened; if it succeeds, Temporal owns the rest.
- **D. Hybrid: workflows for flows that already are workflows, the outbox for the rest.** Smallest change, but two ways to publish an event for ever, and the outbox stays.

### Decision

Option C for every event the services produce (`identity.user_registered`, `user_role_changed`, `user_profile_updated`; `course.course_published`, `course_archived`, `publish_failed`; `enrollment.student_enrolled`, `student_withdrawn`; `progress.lesson_completed`, `course_completed`, `certificate_issued`).

- **Shape of a flow** (`libs/eventflow`). A request-driven flow is: (1) a database activity that runs the existing service transaction and returns its result and the event it produced; (2) `HandOff`, which starts a detached `PublishEventWorkflow` for that event and lets the parent finish. The request answers when the database step has finished and never waits for Kafka. A flow nobody waits on (publish, the certificate issuer) publishes inside its own workflow.
- **The database step is idempotent.** Temporal runs activities at least once. The step runs inside `eventflow.Run`, which stores the step's result in the service's `flow_results` table in the same transaction and returns it to a retry, so a lost acknowledgement never changes the data twice or loses the event. The table is pruned by age (`FLOW_RESULTS_RETENTION`, default 7 days, intended to exceed the namespace's workflow retention; that retention was not checked against the compose Temporal configuration).
- **Event identity and order.** An event's id is a UUIDv5 of the workflow id and the event type, so retries, replays and redeliveries name one event and consumers' `processed_events` absorbs a duplicate. The ordering number a mirror's `last_event_id` guard compares is the schema's `event_seq`, taken in the writing transaction; it replaces the outbox row id (the migration renames the outbox id sequence to `event_seq`, so numbers continue) and travels in the Kafka header `event_seq` (formerly `outbox_id`; `DecodedEvent.OutboxID` is now `Seq`).
- **Retries.** The publish activity has no attempt limit, a 1 s first delay doubling to a 30 s ceiling (the relay's own), and a 30 s limit per attempt (above `KAFKA_PRODUCE_TIMEOUT`, default 20 s, at most 25 s, so Kafka gives up before Temporal cuts the attempt off); a Kafka outage delays events and loses none. A permanent failure (an event that cannot be encoded) is parked in MongoDB `failed_events` for audit-api to replay, as the relay did; with no MongoDB it fails without retry and is counted. Request-driven database steps (15 s per attempt) retry unlimited, 500 ms doubling to a 10 s ceiling, except a rejection of the request (an `AppError` below 500), which ends the workflow at once and is returned to the handler with its original status and code. Temporal records no history event per failed attempt (its documentation says so), so retries do not grow a workflow's history. Starting a workflow is bounded to 5 s (`eventflow.StartTimeout`): with Temporal unreachable the request answers 503 quickly instead of waiting.
- **Not rolled back.** An infrastructure failure after the database step committed is retried, never compensated: Kafka being down must not undo a student's enrollment. Rollback in reverse order is for flows with several writes where a later one can legitimately fail; none of these flows has that shape.
- **Where each flow starts.** Handlers start workflows through `eventflow.Runner` with a request-scoped id (the `Idempotency-Key`, or a fresh uuid), so a retried request attaches to the run in flight while a new request is a new run; business uniqueness stays with the database's constraints, never the workflow id. The certificate issuer, a Kafka consumer, starts its workflow with an id derived from the incoming event id, so a redelivery is harmless. The stale-publish reconciler starts a release workflow per stale claim instead of committing first.
- **The actor travels with the flow.** The outbox took `actor_id` from the request context; an activity does not run there, so `eventflow.ActorPropagator` (a Temporal context propagator registered by `libs/temporal.Connect`) carries the authenticated user from the API runner (`TemporalRunner.Actor`) into the workflow and its activities, and `Flow.Event` stamps it on the event. Consumer-started and system flows have no actor.
- **Capacity and visibility.** The activity caps belong to the orchestrator's worker pools (ADR-0039). `event_publish_total{event_type,outcome}` counts every attempt; alerts `EventPublishRetrying` (retries for 10 minutes) and `EventPublishFailed` replace the outbox backlog and age alerts.
- **Queues.** The queues are owned by the orchestrator-worker (ADR-0039): `TEMPORAL_COURSE_TASK_QUEUE` (`course-flows`), `TEMPORAL_IDENTITY_TASK_QUEUE` (`identity-flows`), `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE` (`publish-flows`) and `TEMPORAL_PUBLISH_TASK_QUEUE` (`publish-events`, the Kafka publish activity on its own pool). Temporal is in the `core` compose profile.
- **Removed.** The `outbox` tables (migrations `course/000011` and `identity/000004` refuse to run while an unpublished row remains, so the previous version must drain first), the relay component and outbox pruning in both workers, `libs/outbox`, the relay engine (`libs/relay` is renamed `libs/eventing` and keeps only the event, handler, dead-letter and publisher types and `Deliver`), `RELAY_WORKERS`, `OUTBOX_RETENTION` (now `FLOW_RESULTS_RETENTION`), `JOBS_OUTBOX_PRUNE_INTERVAL` (now `JOBS_PRUNE_INTERVAL`), `runtime.WithOutbox`, the outbox gauges and alerts, and the single `TEMPORAL_TASK_QUEUE` of ADR-0036.
- **Kept.** Kafka as the only integration between services, Protobuf and the Schema Registry (ADR-0008, ADR-0030), partition by aggregate id (ADR-0007), consumers with `processed_events` in one transaction and offset after commit, in-process consumer retry and MongoDB parking, Asynq for scheduled jobs.

### Why the event is handed to a detached child workflow, not published by a final activity of the same workflow

The supervisor's review asked why a flow ends by starting a separate `PublishEventWorkflow` when a final `PublishEvent` activity of the same workflow would do. Owner decision (2026-12-11): keep the child workflow and defend it as a design choice. The reasons:

- **The request never waits for Kafka.** The caller's wait ends when the database step ends, and the parent workflow closes. A Kafka outage cannot hang or fail a request whose change has committed; it only delays the event.
- **One workflow per event.** Its id is `event-<eventID>` (the UUIDv5 above), so starting it twice attaches to the same run: duplicates are absorbed without a table. Every pending event is one running workflow, visible in the Temporal UI and countable by a visibility query; the E2E harness's "publishes pending" count (F2, F3, F6) relies on it.
- **Its own retry and its own failure handling.** The child retries without an attempt limit and, for an event that can never be published, parks it in MongoDB `failed_events` and ends as failed. That failure belongs to the event. It never turns a change that committed into a failed request or a failed enroll in `workflow_failed_total`.
- **Small parent histories.** The parent closes right after the hand-off (parent close policy abandon). A publish that retries for hours leaves the parent's history untouched.

**The alternative and what it would cost.** The parent would run `PublishEvent` as its last activity. It would be a smaller graph (no child type, no hand-off), and the events of one flow could be published in order, which separate children cannot promise (complete lesson emits two). But:
- The parent stays open until Kafka accepts the event. Any flow whose caller waits for the result would then wait on Kafka, unless the caller gets an early answer from a Temporal Update (supported by SDK 1.50 and server 1.29.3, but one more mechanism) or the flow answers 202 and nobody waits.
- A publish that can never succeed would fail the parent after the change committed, so it would have to be caught and parked inside the parent, and the workflow result would no longer say whether the change happened.
- The E2E harness's pending-publish count (running `PublishEventWorkflow` runs) and the runbook's Temporal UI query would have to count parents that are in their publish step instead. The alerts do not change: they read `event_publish_total`, not workflow counts.
- Moving flows already running to the new shape needs `workflow.GetVersion` guards and replay tests for every flow package.

Rejected for now because it solves no problem we have: the flows that wait are exactly the ones that need the answer before Kafka. If every flow answered 202, the child's main job would be gone and this choice should be revisited.

### Role change stays a workflow

The supervisor's review said a role change could be a plain API call. It stays `ChangeRoleWorkflow` (owner decision 2026-12-11, to be discussed with the supervisor): the workflow is what guarantees that `identity.user_role_changed`, the audit event the requirements ask for (A10), is published after the commit, and that `SetTokenVersion` (the revocation the other APIs read from Redis) is retried until it succeeds. A plain API call would commit and then publish and write Redis as two unguarded steps; a crash between them loses the audit event or leaves the old tokens valid. The cost is that the admin's request waits for the workflow (a 503 if Temporal is down).

### Consequences

**Positive.** One mechanism for reliability (Temporal) in place of two; no relay, no claim semantics, no outbox pruning; the publish flow's gap now has the same shape as every other flow; a stuck event is visible in the Temporal UI with its history.

**Negative.**
- **Temporal is in every write path.** Before, only publishing needed it; now registration, enrollment, progress and role changes fail with 503 while Temporal is unreachable. The dependency moved from Kafka (which the outbox buffered) to Temporal (which now buffers Kafka). Temporal shares our Postgres server here, so a database incident hits both.
- **The backlog moves into Temporal's database.** During a long Kafka outage under load, every unpublished event is a pending activity there. No sizing has been measured: a load test with a burst of retries while Kafka is down is required before production sizing.
- **Order across workflows is not guaranteed.** The relay published one service's rows in id order; separate workflows for one aggregate can publish out of order. Consumers that depend on order must guard by the event's sequence number; the mirror handlers do (`last_event_id`), and aggregates are recomputed from mirrors. This was not re-audited for every consumer; the end-to-end ordering scenarios are the check.
- **Sensitive data enters workflow history.** The identity flows carry an email address and an argon2id hash in their input, which Temporal stores for its retention period in its own database. No payload codec encrypts them yet. Encrypting them with a Temporal payload codec (and a key held outside the database) is a goal for future work, to be done before real users or production use; until then retention and access to Temporal and its UI must be treated like the identity database. A codec acts between the workers and Temporal only, so API clients (including manual Postman runs) are unaffected.
- **Unlimited retries hide an outage unless something watches them.** The alerts above are part of the decision, not an extra.
- **The orchestrator starts while Kafka is down (resolved 2026-12-10, carried to the orchestrator 2026-12-12).** Provisioning topics and reading schema ids at start-up used to fail when Kafka or the Schema Registry was down, so a restart during an outage blocked writes until Kafka returned. The orchestrator builds its producer on the first publish (`eventbus.LazyPublisher`): a failed build is a transient publish failure that the workflow retries, and the next attempt builds again. E2E scenario F6 restarts the worker that publishes with Kafka stopped and shows it stays up, keeps the publish pending and delivers the event once after Kafka is back. `analytics-worker` and `notification-worker` (pure consumers) still provision topics at start; no write path depends on them.
- *Superseded 2026-12-28 by ADR-0048: no API call waits for a workflow now; only the `identity-admin` bootstrap keeps this bounded wait.* **A dead worker is a 503 after 20 s, and a retry returns the first answer.** The wait for a workflow's result is bounded (`eventflow.DefaultResultTimeout`, 20 s, below the 30 s HTTP write timeout); with no worker polling, the request answers 503 and the workflow stays queued (E2E F7). A repeated Idempotency-Key whose run already finished returns that run's original result, the success or the rejection, because the run is started with REJECT_DUPLICATE and an existing id is read, not rerun; this holds for the Temporal namespace's retention period (the HTTP idempotency table stores only 2xx responses and is the other layer). A rejected request counts as `workflow_rejected_total`, not as a failure (E2E F8).
- **Latency under burst is real.** In E09 (150 concurrent enroll requests against 25 seats) a request took p50 4.9 s and p95 8.3 s on one development machine, because the steps queue behind the activity cap (default 16) and the Postgres pool. The scenario passes and the seat limit holds; no tuning or production sizing has been done.
- **More moving parts per request.** Starting a workflow adds a round trip to every write; the idempotency table adds a row per change.
- **Tests change shape.** Assertions on outbox rows become assertions on returned events and on workflow behaviour (Temporal's test environment), plus end-to-end runs for ordering and outage behaviour.

### Reversal trigger

If Temporal capacity or availability becomes the limiting factor for the write path (the load test, or an incident where a Temporal outage costs more than a Kafka outage did), return the hottest flows to the outbox pattern (option D): the event types and the consumer side are unchanged.

---

## ADR-0038 — API-level changes from the supervisor's review: 202 for the slow flows, a pending user at signup, an encrypted payload codec

**Status:** Accepted (project owner, 2026-12-11); implemented 2026-12-12. Superseded in part by ADR-0040 (2026-12-15): enroll waits and answers 201 (202 only after about 5 seconds, followed up by repeating the request with the same key), withdraw and lesson completion no longer answer 202, signup is email-only and a pending user whose link expires is deleted. The payload codec (c) stands · **Date:** 2026-12-11 · **RFC:** §7, §8, §11 · **Related:** ADR-0015, ADR-0037, ADR-0039

### Context

The supervisor's review of the Temporal move raised three points that need no new service and can be built on today's structure:
- **Latency.** The API waits for each workflow's result, so the API call carries the whole queue. In E09 (150 concurrent enrolls against 25 seats) the p95 was 8.3 s, mostly steps waiting behind the course row lock and the activity cap.
- **Signup.** `RegisterInput` carries the email and the argon2id hash into the workflow, so Temporal stores them in its history, readable by anyone with Temporal UI access (ADR-0037 listed this as a known gap).
- **Sensitive data in history, generally.** Even without the hash, `identity.user_registered` carries an email and a full name through the workflow result.

The owner decided the first two on 2026-12-11 and asked for the codec as the answer to the third. Role change is unchanged: it stays a workflow (ADR-0037).

### Decision

**(a) Enroll, withdraw and complete lesson answer 202 Accepted.**
- The API does the cheap checks from its own schema (the caller's role, that the course, enrollment or lesson exists, ownership, published and not archived, already enrolled, the state the action needs) and rejects with the usual 4xx right away. Then it starts the workflow without waiting and answers 202 with the id of what it started.
- Seat taking, the enrollment limit and prerequisites stay authoritative in the workflow's database step under the course row lock (ADR-0012). They are no longer synchronous answers: a course that fills up between the API's check and the step ends as a rejection the client reads from the status resource.
- **Status mechanism (proposed).** The API generates the enrollment id per request and starts the workflow as `enroll-<enrollmentID>`; the database step inserts the enrollment with that id. `GET /enrollments/{id}` answers 200 from the row once it exists; otherwise it asks Temporal for that workflow: running means `pending`, finished with a rejection means `rejected` with the stable error code (`course_full`, `prerequisite_not_met`, ...), not found means 404. The workflow carries the student's id as a memo so the lookup can refuse another student's id. For withdraw and complete lesson the existing reads are the status: `GET /enrollments/{id}` (active, then withdrawn) and the progress resource.
- The `Idempotency-Key` middleware stores the 202 like any 2xx, so a retried key returns the same id. This moves the dedupe of a retried enroll from the workflow id (today derived from the key) to the HTTP idempotency table. Two concurrent requests with no key start two workflows; the unique index on an active enrollment rejects the second.
- **Rejected: the API inserts a `pending` enrollment row, then starts the workflow.** It is a dual write (the row commits, the start can fail) that needs a sweeper per flow: option B of ADR-0037, rejected there for the same reason. A status read through Temporal costs a lookup but adds no second system of record.

**(b) Signup saves a pending user first.**
- In one transaction the API inserts the user with status `pending` (the hash and email stay in Postgres only) and the email-verification token. It then starts the registration workflow with only the user id. The workflow's database step moves the user to `active` and describes `identity.user_registered`, which is published as today.
- A pending user cannot log in: login refuses it like any user that is not active.
- **The gap, stated honestly.** A crash between the save and the workflow start leaves a pending user that nothing will activate. A small job in `identity-worker` (the existing Asynq scheduler) starts the workflow, under the deterministic id `activate-<userID>` so starting twice attaches, for every pending user older than a grace period (proposed: 2 minutes). Until it runs, the account exists but cannot log in.
- A registration for an email that already has a pending row behaves like a registration for an existing address: the same uniform 202, no new row (the unique index on the email stays), no reset email (the account has no verified owner yet), and the activation workflow is started again, which attaches if it is already running.
- Bootstrap admin gets the same shape: `identity-admin` saves a pending user and starts `BootstrapAdminWorkflow` with only the user id.
- The migration adds `pending` to the allowed values of `identity.users.status`.

**(c) An AES-256-GCM payload codec on every Temporal client and worker** (`libs/temporal`). The event payload (email, full name) still passes through history after (b), and the other flows carry names and ids, so the codec covers what the input change cannot.
- The key comes from an environment variable with a key id; the id is written into each payload's metadata so keys can rotate (the current key encrypts, previous keys stay configured for decoding). A payload without the codec's metadata still decodes, so histories written before the change stay readable.
- A dev placeholder key lives in `env.example`; `libs/config` rejects it outside development, like the JWT signing key, and the dev-defaults guard checks that.
- There is no codec server. The Temporal UI shows ciphertext for payloads. That is the intent: reading history needs the key, so UI access alone no longer exposes personal data. It also makes debugging from the UI harder; an operator who needs a payload decodes it with the key.
- **What it does not protect:** workflow ids (they contain user, course and enrollment ids), search attributes, memos, and workflow and activity type names. Ids are not personal data on their own; nothing secret may be put in them.

### Options not taken

- **Keep waiting for every flow and tune throughput instead.** No contract change, but it only shrinks the wait and the p95 stays tied to the lock queue.
- **Pending enrollment row written by the API.** Rejected above.
- **Remove only the hash from the input (pending user without a codec).** Leaves the email and name readable in history.
- **A codec only (signup unchanged).** Encrypts the hash but still ships a secret through Temporal when the API can keep it in Postgres.

### Consequences

- Users see their own enroll, withdraw and lesson completion only after a poll. Course-full and prerequisite refusals become asynchronous. The API call's p95 drops because the wait ends; the burst still queues on the course row lock inside the workflow, so time to finish does not improve.
- `api/openapi.yaml`, the seed tool, the E2E helpers, `verify-deliverables`, the demos and the client-facing docs change from 201 and 204 to 202 and a poll.
- The enrollment status read depends on Temporal; with Temporal down, a status for an enrollment that has no row yet answers 503.
- A pending-user sweeper and its alert (pending users older than the grace period) are new things to run.
- Encrypted payloads cannot be read in the Temporal UI; a lost key makes the history of running workflows unreadable. Key storage and rotation are an operational duty (a secrets manager before production).
- **Resolved by the implementation (2026-12-12).** The rejected status carries the error code and message of the workflow's refusal: `course_full`, `prerequisite_not_met`, `course_not_published`, `already_enrolled`, `instructor_cannot_enroll`, `course_not_found` (all of `core/course/services/enrollment`). The memo holds `student_id` and `course_id` (`courseflow.MemoStudentID`, `MemoCourseID`). The sweeper runs every `JOBS_PENDING_USERS_INTERVAL` (1 minute) and takes pending users older than `PENDING_USER_GRACE` (2 minutes). Complete lesson has no status resource of its own: the client polls the progress resource. The status read is served by `course-api`, which asks Temporal directly (`TemporalRunner.Lookup`, with the client's data converter).

**Result (2026-12-12).** All three parts are built: the 202 flows with the status read, the pending-user signup with its sweeper, and the payload codec on every Temporal client and worker. A full local E2E run on the stack tip (`TestE2E_` and `TestAdversarial_`, 32 of 32 scenarios) passed on one machine; it was not run in CI, because CI's `e2e` job is skipped by its path gate on stacked pull requests and gates each one only after it is retargeted to `main`. That run found two interaction bugs that no single PR showed, both fixed on the stack tip: the enrollment status read decoded the workflow memo with the default converter, so with the codec on the memo was unreadable and the owner got 404 (an undecodable memo is now an error and `TemporalRunner.Converter` is the client's converter, `libs/temporal.DataConverter`), and the course service started the archive workflow on the publish queue instead of the course queue (`WithCourseQueue`). The lesson: two features that each pass alone can break together, so the whole stack needs one end-to-end run before merging. Still open: event order across workflows is not audited, there is no load test for a long Kafka outage, and the replay histories in the tests are hand-built, not recorded from a real server.

### Implementation order

1. The 202 contract and the status read for enroll, then withdraw and complete lesson, with OpenAPI, seed, E2E and demo changes in the same change. *Done: PR 41 (enroll, `GET /enrollments/{id}`), PR 42 (withdraw and complete lesson).*
2. Pending-user signup, the sweeper, bootstrap admin, and the migration. *Done: PR 43.* The workflow input is `{UserID}`, the old `RegisterUserWorkflow` and `RegisterUser` were removed rather than kept for draining (registrations last seconds), the sweeper skips pending accounts whose email is already verified (the bootstrap command's own, resumed by running the command again), and the workflow id is `activate-<userID>`.
3. The codec, enabled everywhere in one change with the key configured in compose and CI. *Done: PR 40.*

### Reversal trigger

If clients cannot live with polling, or the status lookup through Temporal proves a bottleneck, move the status into a table written by the workflow's first step. If the sweeper keeps finding pending users in normal operation, revisit workflow-first signup (ADR-0037).

---

## ADR-0039 — Workflow activities call each service's internal API; one thin orchestrator worker

**Status:** Accepted (project owner, 2026-12-11); implemented 2026-12-12; amended 2026-12-18 (per-service keys, request-bound tokens) · **Date:** 2026-12-11 · **RFC:** §4, §7 · **Related:** ADR-0033, ADR-0036, ADR-0037 · **Supersedes in part (since 2026-12-12):** ADR-0036 (where the workflows run) and the parts of ADR-0037 listed under Consequences

> **Superseded in part (note added 2026-12-18; the text below is kept as written).** The identity internal routes `SetTokenVersion` and `UpdateProfile` named in the progress notes were removed by the schema redesign: token versions are replaced by authorization entries in the auth Redis (ADR-0042), and a profile update publishes no event. The identity internal API (`core/identity/handlers/internalapi`) now serves the activation and role-change steps and the stats check's two reads (users, resend); `identity-worker` keeps no token-version re-seeder. Mentions of `user_registered`, `user_profile_updated`, `lesson_completed`, `processed_events` and `last_event_id` below are superseded as in the note on ADR-0037.

### Context

The supervisor's review flagged as a defect that the workflow activities write directly to the database from inside `course-worker` and `identity-worker`: a worker that runs a workflow also holds the database role of the service. The owner accepted the point on 2026-12-11. The review's wording: keep all workflows and activities in one orchestrator worker that calls each service's internal APIs, so each service stays the only owner of its data.

One more fact from the code: publish attempts and database steps share the worker's 16 activity slots today (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`). A long Kafka outage can fill the slots with publish attempts (each up to the 30 s activity limit) and starve new database steps.

### Decision

A new `orchestrator-worker` binary, in one module, hosts every workflow and every activity. Its activities are HTTP clients. Each service exposes the steps it owns on an internal listener, from one file per service.

- **One file per service.** `internal_api.go` in each service holds only the internal routes and handlers; the request and response types live in a shared contract package under `libs/contracts`, so the orchestrator never imports a service. The workflow and contract packages now inside the services (`courseflow`, `publishflow`, `identityflow`) move to `libs/contracts`.
- **The internal listener** is a separate port, never published to the host in compose, reachable only on the compose network. Every call carries a service token signed with a shared key (HTTP/JSON; no mesh, no gRPC, no gateway).
- **Guardrails** (owner-approved 2026-12-11), each with how it is enforced:
  1. *The orchestrator has no database access at all.* No Postgres credentials and no database library in its module graph. Enforced by `check-module-graph` and `check-link-graph` (rules for the orchestrator binary), and by compose giving it no DSN.
  2. *Each service keeps its own schema and role* and is the only writer of its data (ADR-0033, per-service roles unchanged). Enforced by the grants that exist today.
  3. *Internal endpoints are business steps* (take the seat, activate the user, promote the version), never table access or generic CRUD. Enforced in review and by the contract package having one typed request per step.
  4. *One call is one transaction in one service.* A step that needs two services is two steps of the workflow.
  5. *No service calls another service.* Only the orchestrator calls, and only the service that owns the step. Cross-service effects keep travelling as Kafka events (ADR-0033 stands), so this does not become a distributed monolith. Enforced by the module graph: a service module requires no other service's client.
  6. *The transaction, `flow_results` and the lock stay inside the endpoint.* The handler runs the existing `eventflow.Run`; the orchestrator sends the workflow identity (workflow id, run id, activity id) in headers and simply retries. A repeated call gets the stored result, so an at-least-once activity is safe.
  7. *Errors map by status.* A 4xx answer from a step becomes the non-retryable rejection the flows use today (`eventflow.Fail`); a 5xx, a timeout or a network error is retried with the retry policies in place.
  8. *Context travels as headers:* the authenticated actor (so the service stamps it on the event it describes, as `eventflow.Flow.Event` does today) and the trace context.
- **Events.** The step returns the event it described (as the database activities do today). The orchestrator owns the Kafka producer and keeps the detached `PublishEventWorkflow` (ADR-0037). Publish activities run on their own task queue and worker pool, so a Kafka outage cannot take the slots the steps need.
- **Kept simple.** HTTP/JSON, one shared signing key, a stateless orchestrator, no new datastore.
- **No leaks.** The internal listener is never published to the host; every call has a timeout and a body limit; the HTTP client reuses connections; and the old direct-database activities, their registration, config, compose variables and docs are deleted in the same change that switches a flow, so no flow is half migrated.

### Options

- **A. Keep activities in the service workers (the state today, ADR-0036).** No new hop or binary. A worker that runs a workflow also writes the database, which is what the review calls out.
- **B. One orchestrator calling internal APIs (chosen).** Services own their data in the strict sense; costs below.
- **C. Orchestrator calls the services' public APIs.** Rejected: public routes carry user authentication and shapes meant for clients, not for steps.
- **D. Services call each other synchronously.** Rejected: chains of synchronous calls between services make a distributed monolith and break the Kafka-only integration of ADR-0033.

### Consequences

- One more hop per step (latency on top of the burst figures in ADR-0037), one more binary (the tenth long-running one), a new authenticated surface to secure and operate.
- The orchestrator is one more thing whose outage stops writes (Temporal already is); `course-worker` and `identity-worker` shrink to consumers and jobs.
- The activity integration tests (about 700 course and 220 identity lines) become tests of the internal endpoints, the E2E harness starts one more binary, and the worker-kill scenarios (F3, F6, F7) kill the orchestrator instead.
- **Migration order:** (1) move the contracts to `libs/contracts` and add the orchestrator skeleton with the module and link-graph rules; (2) the publish flow; (3) the course flows; (4) the identity flows; (5) delete the old activities and their wiring. Estimate: about 60% of the Temporal move of ADR-0037. *Done 2026-12-12: O1 (contracts, `libs/internalapi`, the orchestrator skeleton and the publish flow, PR 44), O2 (the course flows, PR 45), O3 (the identity flows, PR 46), O4 (the library split so the orchestrator links no gorm, the leak sweep and the guards, PR 47).*
- **Progress:** O1 done (2026-12-11, on `feat/orchestrator-1`): contracts moved to `libs/contracts`, `libs/internalapi`, the orchestrator skeleton, the publish flow behind `core/course/handlers/internalapi/internal_api.go`, publish activities and MinIO settings gone from `course-worker`. Findings: the orchestrator links no Postgres driver, no `libs/db`, `libs/cache`, root `libs/infra` or Redis client (link-graph rule, `graph_test.go`, a guard self-test); `gorm`'s core types still reach it through `libs/eventing` and `libs/eventbus`, as they reach `audit-worker`, so guardrail 1 as written ("no database library in its module graph") holds for drivers and connectors, not for `gorm` types; splitting those two libraries is a follow-up. The status stays Accepted, not yet implemented, until O2 to O4 land.
- **Progress:** O2 done (2026-12-12, on `feat/orchestrator-2`): the course flows moved behind five internal routes of `course-api` (one file, `core/course/handlers/internalapi/internal_api.go`) and run in the orchestrator on `TEMPORAL_COURSE_TASK_QUEUE`; `core/course/activities`, `course-worker`'s Temporal worker, its Kafka producer and its Schema Registry requirement are deleted. Not done yet: O3 (the identity flows and the last direct-database activities), after which `identity-worker` also drops its Temporal worker and producer and the two ADR-0036 and ADR-0037 sentences listed under Consequences become legacy. Until then there are two publishers of events (the orchestrator for course events, `identity-worker` for identity events).
- **Progress:** O3 done (2026-12-12, on `feat/orchestrator-3`): the identity flows moved behind four internal routes of `identity-api` (one file, `core/identity/internalapi/internal_api.go`, listener `INTERNAL_API_ADDR` default `:8190`, never published, signed token required: ActivateUser, ChangeRole, UpdateProfile, SetTokenVersion) and run in the orchestrator on `TEMPORAL_IDENTITY_TASK_QUEUE`. `identity-worker` lost its Temporal worker, its Kafka producer and the Schema Registry and Kafka settings; it keeps the token-version re-seeder, the `flow_results` prune and the pending-user sweeper (a Temporal client only). The orchestrator is now the only publisher and the only process that hosts a Temporal worker, enforced by `scripts/check-orchestrator-only.sh` (audit-api's replay to the retry topics is its one listed exception). The status of this ADR stays as it is until the final cleanup (O4).
- **Progress:** O4 done (2026-12-12, on `feat/orchestrator-4`): guardrail 1 is now true at link level. The handler and `Deliver` code moved to `libs/eventing/delivery`, the consumers and `PruneProcessed` to `libs/eventbus/consume`, and the database side of a step (`Flow`, `Run`, `NextSeq`, `NewEvent`) to `libs/eventflow/step`, so `orchestrator-worker` links no gorm package; the orchestrator guard (link-graph rule, Go test, injected-violation self-test) now forbids `gorm.io/` entirely. Also: guard H (no internal listener port is published to the host), a test that the four queue names are distinct and agree across code, `env.example` and compose, the live-check script reading workflow metrics from the orchestrator, and a sweep of stale statements. The status of this record is unchanged.
- **Result (2026-12-12).** Built as four stacked changes. The orchestrator links no Postgres driver, `libs/db`, `libs/infra` or gorm (a link-graph rule, a Go test and a guard self-test enforce it); `check-orchestrator-only` fails if any other service hosts a Temporal worker or builds an event producer (one listed exception: `audit-api`'s admin replay writes only to `retry.<consumer>` topics); a guard fails if compose publishes an internal listener. The full local E2E run on the stack tip passed 32 of 32 scenarios on one machine, not in CI (CI's `e2e` job is skipped on stacked pull requests), and found the two interaction bugs described in ADR-0038 (the memo read with the codec, and the archive queue). Still open: the orchestrator is one more single point whose outage stops all writes (Temporal already is), there is no load test of the new hop or of a long Kafka outage, the isolation of the publish pool is by design and not load-tested, event order across workflows is not audited, and the replay histories in the tests are hand-built.
- **What became legacy (moved 2026-12-12, see [ADR-0036 (legacy part)](#adr-0036-legacy-part--publish-workflow-runs-in-course-worker-one-task-queue) and [ADR-0037 (legacy part)](#adr-0037-legacy-part--events-are-published-by-temporal-workflows-the-outbox-and-relay-are-removed)):**
  - ADR-0036: Decision bullets 1 to 4 (workflow, registration and contract in `core/course/publishflow`; `course-worker` runs one Temporal worker for the workflow and every activity; the `temporal` readiness check and `workflow_*` counters on `course-worker`; "the activities still call the course service layer in process; no internal HTTP layer is introduced"), the first Negative consequence (the worker that runs the workflow also holds the database), and the queue amendment's statement that `course-worker` serves the queues.
  - ADR-0037: the "One queue per service" decision bullet (queues belong to the orchestrator), the "Capacity and visibility" sentence about each worker's activity cap (it becomes the orchestrator's pools), the consequence "A worker starts while Kafka is down" as written for `course-worker` and `identity-worker` (the orchestrator builds its producer lazily instead), and the sentences that place the database steps in those workers. The detached publish workflow, the idempotent step, event ids and ordering, and the alerts stay.
  - The list was re-checked against the text and the code when it was moved; a sentence that was still true stayed in the live record.
- **Resolved by the implementation (2026-12-12).** The service token is an HMAC-SHA256 signed token (`libs/internalapi`) with the claims issuer (the calling service), audience (the service it is meant for), issued-at and expiry; the signer's default lifetime is one minute and the verifier refuses anything longer than five. Keys rotate through a key ring: `INTERNAL_API_SIGNING_KEY` with its id `INTERNAL_API_KEY_ID` signs and verifies, `INTERNAL_API_PREVIOUS_KEYS` only verify. The orchestrator is one binary with four workers (queues `course-flows`, `identity-flows`, `publish-flows` and `publish-events`), each with its own concurrency cap; replicas scale all four together, and per-queue scaling has not been needed. The 202 status read of ADR-0038 (a Temporal lookup) is served by `course-api`, not the orchestrator.

### Amendment (2026-12-18, schema redesign): per-service keys and request-bound tokens

Built in redesign PR 1 (2026-12-17) and reviewed the next day; the decision above stands.
- **One key per receiving service.** The orchestrator holds the course, identity, analytics and notification keys; each service holds only its own, so a leaked course key cannot forge calls to identity. Equal keys for two services are refused outside development. The service also checks the token's issuer against `INTERNAL_API_ISSUERS` (default `orchestrator`); while there is one key per audience this is not a security boundary.
- **Request-bound tokens.** The HMAC token is bound to the method, the path and a hash of the body, and carries a claims version. `X-Flow-Step` is required.
- **Retries by status** (`libs/internalapi/client.go`). 408, 423, 425 and 429, a 5xx, a timeout or a network error are retried; 422 `step_failed` is a retryable error carrying the reason. A 401 or 403 is a key problem: it is logged as an ERROR with `alert=true` and stays retryable, so a half-done archive or delete finishes once the key is fixed. Every other 4xx, 409 included, is final.
- **More internal listeners.** analytics-api (`:8192`) and notification-worker (`:8193`) serve the stats check (ADR-0043).
- **Only publisher.** The orchestrator stays the only Kafka publisher of service events, the place where failed publishes are parked and the only Temporal worker. audit-api's replay to `retry.<consumer>` topics is the one listed exception.

### Reversal trigger

If the extra hop or the extra binary becomes the limiting factor, the steps can be called in process again behind the same contract types, because the endpoints are thin wrappers over `eventflow.Run`. No numeric trigger has been recorded.

---

## ADR-0040 — Schema redesign: fresh migrations, a roles table, sessions without stored expiry

**Status:** Accepted (project owner, 2026-12-15; build approved 2026-12-17); implemented in redesign PRs 1 to 11 · **Date:** 2026-12-15 · **RFC:** §5.3, §8, §11.2 · **Supersedes in part:** ADR-0010 (version pointers and `superseded` versions), ADR-0016 (the separate `course_search_index` table), ADR-0024 (its table lists and mirror tables), ADR-0025's amendment of 2026-11-29 (the repair job), ADR-0038 (signup and the enroll answer) · **Amends:** ADR-0012 (the enrollment lock) · **Related:** ADR-0041 to ADR-0047 · **Superseded in part by:** ADR-0048 (2026-12-28: the enroll answer and the waits)

### Context

An examiner's review of the schema (2026-12-15) and five further review rounds found tables and columns nothing read, values stored "for speed" that extra writes had to keep in step, overlapping mechanisms (`processed_events`, `token_version`, per-minute reconcilers, a copied search index) and enrollment bugs. The design was frozen on 2026-12-15 and amended by a column review on 2026-12-17.

### Options

**A. Migrate the existing schema step by step.** Keeps data; every step carries the old tables until the last one lands.

**B. Fresh migrations per schema (chosen).** Each schema starts again from one `000001` file; existing local data is wiped (approved by the owner).

### Decision

- **Fresh migrations.** `migrations/{platform,identity,course,notification,analytics}/000001_*.up.sql`. The cutover migration and the old platform migrations are removed. Temporal has its own Postgres container (`temporal-db`).
- **identity.** `roles` (three fixed rows) and `user_roles` (primary key `user_id`, so one role per user) replace a role column. `users.password_hash` and `full_name` stay null until the emailed link is clicked; a CHECK requires them for every user that is not pending. `sessions` replaces `refresh_tokens`: one row per login with `current_hash`, `created_at` (30-day cap) and `rotated_at` (7-day idle); the expiry is computed, never stored. The refresh token is the signed session id plus a secret; presenting an old one ends the session. `password_reset_tokens` has one row per user and no `expires_at`. There is no `token_version` (ADR-0042).
- **Signup** is a direct transaction: email only, a pending user and a 1-day link. `POST /auth/verify-email/confirm` sets the password and name and starts the activation workflow with only the user id. A pending user whose link is older than a day is deleted; a resend replaces the link. Profile update (`PATCH /me`, `identity.user_profile_updated`) is removed.
- **course.** `categories` (CITEXT names, one fallback row), `courses` (`category_id`, `enrollment_open`, `archived_at`, `lifecycle_workflow_id`, `first_published_at`), `course_versions` with at most two rows per course (`slot` live or draft), a generated `search_vector` on the row (indexed only where `slot = 'live'`) and `publish_error` (step and reason in one column). `lessons.duration_s` is dropped. `certificates` have no foreign keys, so they survive a course delete. `user_directory` holds users' names for course. `idempotency_keys` has no `expires_at`.
- **notification.** `recipients` and `deliveries` (primary key `event_id, kind, recipient_id`; statuses pending, sent, failed; every row pruned 30 days after creation).
- **analytics.** `user_mirror`, `course_mirror` (with a tombstone for a deleted course), `enrollment_mirror` and `workflow_failures`. No stored totals (ADR-0044).
- *Superseded 2026-12-28 by ADR-0048: every call that starts a workflow, enroll included, answers 202 at once with a `Location`.* **Flows.** Enroll waits for its workflow and answers 201, a 409 refusal, or 202 after about 5 seconds (the client repeats the request with the same `Idempotency-Key` to read the answer). Lesson completion is a direct transaction; the course-completion workflow records the last lesson and issues the certificate. Archive, unarchive and delete are workflows. Enroll takes the course's shared advisory lock and locks the course row only when a seat limit is set (amends ADR-0012).

### Consequences

**Positive.** Fewer tables, columns and writes; every stored value has a reader. Role and session state each live in one place.

**Negative.** Local data was lost at the cutover. Search ranks title and description only. Every user read joins `user_roles`.

### Reversal trigger

A requirement that needs a dropped column (for example lesson durations), which is added back by a new migration.

---

## ADR-0041 — No `processed_events`: consumers are idempotent by their own keys

**Status:** Accepted (supervisor, 2026-12-16); implemented in redesign PRs 3 to 10 · **Date:** 2026-12-16 · **RFC:** §6.6 · **Supersedes in part:** ADR-0029 (the `processed_events` handler contract), ADR-0033 (decision 2 and its dual-write rule for `processed_events`), ADR-0034 and ADR-0037 (duplicates absorbed by `processed_events`)

### Context

Every consumer wrote a `processed_events` row in the same transaction as its effect, and every worker pruned the table. The supervisor asked (2026-12-16) for the marker table to go, because each consumer already has a natural key.

### Options

**A. Keep `processed_events`.** One generic rule; one extra write per event per consumer and a prune job.

**B. Idempotency by each consumer's own keys (chosen).**

### Decision

- **Mirrors** (`course.user_directory`, `notification.recipients`, `analytics.user_mirror`, `course_mirror`, `enrollment_mirror`) receive full-state events and keep `last_event_seq`, the owner's `event_seq`. A mirror skips an event whose `event_seq` is not greater than the row's `last_event_seq` (equal is a redelivery); otherwise it overwrites the row and saves the new value.
- **Keyed inserts** use `ON CONFLICT DO NOTHING`: `analytics.workflow_failures` by `event_id`, `notification.deliveries` by `(event_id, kind, recipient_id)`, the audit archive by event id.
- The Kafka offset only marks the consumer group's place in a partition. Transient errors hold the partition; permanent ones are parked (ADR-0031, ADR-0034).

### Consequences

**Positive.** One write per event per consumer; no marker table and no prune job for it.

**Negative.** Each consumer's idempotency must be argued from its own key; a new consumer cannot rely on a generic marker. A course tombstone is pruned after 90 days, so a replay older than that could recreate rows (replays are limited to 89 days, ADR-0047).

### Reversal trigger

A consumer whose effect has no natural key and cannot use a sequence guard.

---

## ADR-0042 — Authorization entries in Redis instead of `token_version`

**Status:** Accepted (project owner, 2026-12-15); implemented in redesign PR 2 · **Date:** 2026-12-15 · **RFC:** §11.2, §11.4 · **Supersedes:** ADR-0015's addendum (privilege-sensitive revocation check) · **Supersedes in part:** ADR-0015 ("no datastore round trip on authenticated requests")

### Context

With `token_version`, only routes wrapped in `RequireFreshPrivilege` saw a role change at once; other routes trusted the access token for up to 15 minutes. Two accepted limitations followed: S-07 (a suspended instructor read their course analytics until the token expired) and S-09 (after a Redis flush a suspended instructor could write again). The owner's rule (2026-12-15): no privacy or governance window, even for one call.

### Options

**A. Keep `token_version` on a named set of routes.** Leaves a window on every other route.

**B. A lookup in Redis on every authenticated request (chosen).**

**C. A lookup in Postgres on every request.** Couples every service to identity's database.

### Decision

- Identity writes two entries in a dedicated auth Redis: `auth:user:<id>` = `role|status` and `auth:session:<id>`. Every API reads both in one call on every authenticated request. A missing entry never grants access: the API answers 401 and the client refreshes, which rewrites the entries from Postgres.
- Identity writes an entry only while it holds the user row lock (login and refresh share-lock it; a role change locks it exclusively), so an old role can never be written back.
- A role change, logout and password reset delete the entry before the database change commits and wait for the standby to confirm (`WAIT 1`). If the standby does not confirm, the change is refused with 503 and an alert is raised.
- A Redis lookup that fails or times out is refused with 503. identity-api alone falls back to its own Postgres for a missing entry.
- The access token carries the user id and session id; the role is read from the entry.

### Consequences

**Positive.** A role change, suspension or logout takes effect on the next request on every route. S-07 and S-09 are closed: both are refused on the next request, and tests prove it.

**Negative.** Every authenticated request needs the auth Redis; its outage refuses signed-in traffic (public reads are unaffected). The auth Redis needs a standby, AOF and `noeviction` (ADR-0045).

### Reversal trigger

The auth Redis lookup becoming a measured latency or availability bottleneck.

---

## ADR-0043 — A twice-daily stats check replaces the per-minute reconcilers

**Status:** Accepted (project owner, 2026-12-17: 07:00 and 19:00 instead of the system design's "every 15 minutes"); implemented in redesign PR 9b · **Date:** 2026-12-17 · **RFC:** §9 · **Supersedes:** ADR-0017 (with ADR-0044) · **Related:** ADR-0039

### Context

ADR-0017 recomputed stored totals every 60 seconds. With figures counted on read (ADR-0044), what can still drift is the copies that analytics, course and notification keep of other services' rows.

### Options

**A. A frequent reconciler in each consumer.** Each consumer would have to read the owners' data.

**B. One scheduled workflow in the orchestrator that asks each owner over internal APIs (chosen).**

### Decision

- A Temporal schedule created by `orchestrator-worker` (`stats-check`, cron `0 7,19 * * *`, Asia/Karachi, an overlapping run skipped) starts `StatsCheckWorkflow`. It reads analytics first, then the owners, waits 5 minutes and rechecks only what differed.
- What differs at both checks is repaired row by row: the owner re-sends those rows as full-state events on the `resync.events` topic (`resync.user_state`, `resync.course_state`, `resync.enrollment_state`), and analytics deletes rows the owner does not have. Ordinary events are not reused, because they would send mail again.
- The 07:00 run also compares the user copies (`analytics.user_mirror`, `course.user_directory`, `notification.recipients`) with identity by total, and re-sends every user when the totals differ at both checks.
- At most 200 courses are repaired per run; more is logged as an incident.

### Consequences

**Positive.** No service reads another's data; the orchestrator calls, analytics never calls an owner.

**Negative.** A copy can be wrong for up to 12 hours. User copies are compared by totals only, so a lost name or email change, or an extra copy row, is not found, and rows a user copy has that identity lacks are not deleted.

### Reversal trigger

Drift found by the check in normal operation, or a product need for fresher figures than 12 hours allow.

---

## ADR-0044 — Analytics figures counted on read, cached for 10 seconds

**Status:** Accepted (project owner, 2026-12-15); implemented in redesign PR 9a · **Date:** 2026-12-15 · **RFC:** §9 · **Supersedes:** ADR-0017 (with ADR-0043)

### Context

Stored totals (`course_stats`, `platform_snapshot`, `daily_enrollments`) needed an increment path and a recompute path that had to agree, and a lock order between them.

### Options

**A. Stored totals with a reconciler (ADR-0017).**

**B. Count from analytics' own mirrors on each read, with a short cache (chosen).**

### Decision

Every analytics answer is counted at read time from `user_mirror`, `course_mirror`, `enrollment_mirror` and `workflow_failures`, and cached in the cache Redis for 10 seconds with one refill per process (singleflight). One top-50 popular list is cached and sliced. An error answers 503, never zeros. Course figures are for the course's owner or an admin.

### Consequences

**Positive.** One code path per figure; no lock order between counters; nothing to reconcile inside analytics.

**Negative.** Read cost grows with the mirrors; figures are up to 10 seconds old plus consumer lag.

### Reversal trigger

Counting queries on the mirrors becoming expensive at the cache's refill rate.

---

## ADR-0045 — Three Redis instances: auth, queues and rate limits, cache

**Status:** Accepted (project owner, 2026-12-15); implemented in redesign PRs 1 and 11 · **Date:** 2026-12-15 · **RFC:** §5.7 · **Amends:** ADR-0013 (its amendment of 2026-11-27 on a Redis wipe)

### Context

One Redis held token versions, queues, rate limits and the cache. Their durability needs differ: an eviction is harmless for the cache and dangerous for an auth entry or a queued job.

### Decision

- **auth** (`REDIS_AUTH_ADDR`): authorization entries (ADR-0042). AOF, `noeviction`, a replicating standby, deletes confirmed with `WAIT 1`.
- **queues** (`REDIS_QUEUES_ADDR`): Asynq queues and the rate limits (certificate verification included). AOF, `noeviction`: a full queue refuses new jobs rather than dropping old ones. identity-api's limiter falls back to an in-process limit if this Redis fails.
- **cache** (`REDIS_CACHE_ADDR`): only what Postgres can rebuild (course outlines, analytics figures). `allkeys-lru`, no persistence.
- Each has its own password and `maxmemory` (256 MB in compose).

### Consequences

**Positive.** A cache flush or eviction cannot touch an auth entry or a job.

**Negative.** Three instances plus a standby to run. Every binary that uses Redis connects to all three today.

### Reversal trigger

A managed Redis with per-keyspace durability, which would allow one instance again.

---

## ADR-0046 — PgBouncer in transaction pooling mode

**Status:** Accepted (project owner, 2026-12-15); implemented in redesign PR 11 · **Date:** 2026-12-15 · **RFC:** §13.3

### Context

Ten long-running binaries, each with its own pool, can exceed Postgres's connection limit as replicas are added.

### Decision

Every service connects through PgBouncer (`scripts/pgbouncer/pgbouncer.ini`) with `pool_mode = transaction`, a default pool of 15 per database and role, a reserve of 5 and at most 80 server connections. `search_path` comes from each role's own setting (`ALTER ROLE ... SET search_path`, `scripts/db-roles.sh`), not from a startup parameter, because a transaction pool keeps no session state.

### Consequences

**Positive.** A fixed connection budget on Postgres, whatever the replica count.

**Negative.** No session state across transactions (no session advisory locks, no `SET` outside a transaction); prepared statements depend on PgBouncer's `max_prepared_statements`. One more hop.

### Reversal trigger

A feature that needs session-level state on the server connection.

---

## ADR-0047 — Audit retention: archive 90 days, `audit_log` 120 days, replay limit 89 days

**Status:** Accepted (project owner, 2026-12-15); implemented in redesign PR 10 · **Date:** 2026-12-15 · **RFC:** §5.4, §16 · **Amends:** ADR-0031, ADR-0034

### Context

The event archive and the audit log grew without bound and kept personal data indefinitely. A replay of an event older than a consumer's tombstones could recreate rows.

### Decision

- TTL indexes in MongoDB: the event archive keeps an event 90 days (`EventRetention`), `audit_log` 120 days (`AuditRetention`, `libs/mongostore`). `failed_events` has no TTL.
- A replay of an event older than 89 days is refused (`ReplayLimit`, a day under the archive and the 90-day course tombstones). A successful replay answers 202.
- `audit_log` entries keep only ids, times, role, status, reason and titles, never an email or a name. `resync.*` events are not archived.
- Admins read the log through `GET /api/v1/admin/audit-log`.

### Consequences

**Positive.** Personal data in MongoDB has a fixed lifetime; replays cannot outrun what the consumers remember.

**Negative.** Audit history older than 120 days is gone. A category delete is not audited: it is a plain transaction with no event. *Superseded 2026-12-18 (owner's decision on DR-031): a category delete runs as `DeleteCategoryWorkflow` and its `course.category_deleted` event is audited.*

### Reversal trigger

A legal or contractual retention period longer than 120 days.

---

## ADR-0048 — Every call that starts a workflow answers 202 with a Location; status reads answer 200

**Status:** Accepted (project owner, 2026-12-28) · **Date:** 2026-12-28 · **RFC:** §3.4, §6.2, §8 · **Supersedes in part:** ADR-0040 (the "Flows" item: enroll's wait and 201), ADR-0037 (the bounded wait: "a dead worker is a 503 after 20 s") · **Related:** ADR-0038 (its status read through Temporal is reused), ADR-0039

### Context

After the redesign, some calls that start a workflow waited for it and some did not. Enroll waited about 5 s and answered 201, 409 or a 202 with no id. Withdraw, the instructor's removal, the last lesson, unarchive, the category delete, the role change and the account activation also waited (about 5 s, 503 or 202 after). Publish, archive and course delete already answered 202 at once. So a client had to handle two shapes, and a slow queue still held API requests open. An enroll that took longer than the wait gave the client nothing to poll.

### Options

**A. Keep the waits and tune them.** No contract change. The request still carries the queue, and the two shapes stay.

**B. 202 at once, the outcome kept in a request table written by the API or the workflow.** One more table per service, a write per request and a copy of what Temporal already holds. The API-written variant is a dual write (ADR-0037 option B).

**C. 202 at once, the outcome read from Temporal (chosen).** No new table. The no-row states come from a Temporal lookup of a workflow whose id the API can compute.

### Decision

- **Every public call that starts a workflow answers 202 at once** with the id of the thing being changed and a status, and a `Location` header naming its status read (`libs/httpx.Accepted`). It never waits. Cheap checks that take no lock (auth, ownership, input, the resource exists) still answer 4xx at once.
- **Status reads answer 200** with the current state: pending (or withdrawing, completing, deleting) while the workflow runs, then the final state, or rejected or failed with the reason code. Completion is a 200 on the status read, never a second 202. New reads: `GET /courses/{id}/students/{studentId}`, `GET /admin/categories/{id}`, `GET /admin/users/{id}/role-changes/{requestId}`. `GET /enrollments/{id}` and the progress read gain the new states; the owner's course view gains `last_request`.
- **No-row states come from Temporal Lookup.** Workflow ids are deterministic: the enrollment id is a UUIDv5 of student, course and Idempotency-Key, and the enroll workflow is `enroll-<id>`; withdraw, remove, complete, unarchive and category delete have ids built from their resource (`libs/contracts/courseflow`). The memo holds ids only (`student_id`, `course_id`; `target_user_id` for a role change), so a read can refuse another user's id. A read checks the row first and looks the run up only when the row cannot answer. A refusal that left no row is readable for the Temporal namespace's retention, then 404.
- **Re-running.** These flows start with `RetryFailedRuns`: a refused or failed run can be started again under the same id, and a completed one is never repeated. Enroll keeps its first answer for the same key.
- **The identity-admin bootstrap still waits** (`eventflow.Runner.Run`, `DefaultResultTimeout`). It is a CLI, not a public API call; the operator wants the answer in the terminal.
- **Account activation** answers 202 with no `Location`: its status read is login (401 until the activation commits).

### Consequences

**Positive.** One response shape for every asynchronous call. No API request holds a connection while a queue drains. No request table and no stored copy of a workflow outcome. Every 202 names something the client can poll.

**Negative.**
- A fast call costs one extra poll: the client cannot learn the outcome from the first answer, even when the workflow finished in milliseconds.
- The last lesson's answer has no certificate. The client reads it from `GET /certificates` once progress shows `course_completed`.
- The status reads depend on Temporal for the no-row and in-flight states. With Temporal down, a read of an existing row degrades to the row alone (logged), and a read with no row answers 503.
- A rejected enroll, a refused role change and a deleted category are readable only for the namespace's retention.
- Workflow ids and start options changed for enroll, withdraw, remove, complete, unarchive and category delete. Nothing is deployed, so no running workflow is migrated; a deployed system would drain those workflows first.

### Reversal trigger

If polling costs more than clients accept, or Temporal lookups become a bottleneck under load, add a status table written by the workflow's first step (option B without the dual write).

---

## LEGACY OR NOT ACCEPTED

Decisions that are no longer in force, or were never accepted, kept with their original numbers and text so the reasoning is not lost. Nothing here describes the system as it is: the live decisions are above. Each entry ends with one line saying why it is legacy. An entry titled `(legacy part)` is the dead half of a decision whose surviving half is in the live list under the same number.

No record is `Proposed` and never accepted at the time of this restructuring (2026-12-10); the template's `Proposed` status remains for new records.

---

## ADR-0001 (legacy part) — Modular monolith as one binary with two run modes

**Status:** Legacy part. Superseded in substance by ADR-0033 (2026-11-25; recorded 2026-11-29) and, for the single `go.mod`, by ADR-0026. What still holds is the live ADR-0001 · **Date:** 2026-09-24 · **RFC:** §4.1

### Context

SmartCourse must support course management, publishing, enrollment, progress, analytics, notifications, search, and audit. The brief emphasises scalable architecture and clear separation of responsibilities, which is often read as a mandate for microservices. Delivery is by one engineer over roughly three weeks onto Docker Compose, with the infrastructure alone (Postgres, Redis, Kafka, Schema Registry, Temporal, MongoDB, and the observability stack) already approaching ten containers.

### Options

**A. Modular monolith.** One binary, enforced internal boundaries, horizontally scalable as stateless replicas.

**B. Microservices.** Separate deployables per domain, communicating over the network.

**C. Monolith with no internal boundaries.** Fastest to write, and the thing both other options exist to avoid.

### Decision

**Option A.** Eight domain modules and a shared kernel in one binary, with two run modes (`--mode=api`, `--mode=worker`). Boundaries enforced by consumer-declared interfaces and a `depguard` lint rule that fails the build on violation.

The determining factor is enrollment. It writes an enrollment, initialises progress, updates a counter, and records an event — atomically. In a monolith that is one transaction. Split across services it becomes a distributed saga with compensation, which is a large amount of machinery to make a naturally atomic operation behave as though it were. Paying that cost requires a benefit, and neither independent scaling nor team autonomy applies here.

Option C is rejected because "clear separation of responsibilities" is an explicit evaluation criterion, and because a monolith without boundaries cannot be extracted later at any reasonable cost.

### Consequences

**Positive.** Transactional integrity where it matters. One build and one image, so API and workers cannot drift. Feasible for solo delivery. Local development is tractable. Extraction later means swapping an in-process implementation for an RPC client behind an interface that already exists.

**Negative.** No failure isolation — a runaway goroutine degrades the whole process. Mitigated by bounded concurrency (RFC §10.2), not eliminated. All modules scale together on the API tier. Boundary discipline depends on the lint rule holding; if it is disabled, erosion is silent.

### Reversal trigger

Multiple teams requiring independent deploy cadence, or one module's resource profile diverging sharply enough that co-scaling becomes wasteful.

Why it is legacy: the system became six independently deployable services, one Go module per service and per library (ADR-0033, ADR-0026), so the one-binary, two-run-mode, single-`go.mod` structure no longer exists; the modular-monolith idea lives on inside each service (ADR-0001, above).

---

## ADR-0006 — Transactional outbox for event publication

**Status:** Superseded by ADR-0037 (2026-12-09); was Accepted, claim mechanism amended by ADR-0027 · **Date:** 2026-09-24 · **RFC:** §6.2

> **Superseded by ADR-0037 (2026-12-09):** events are published by Temporal workflows; the `outbox` tables and the relay are removed. This record stays as the history of the outbox design; the problem it names (the dual write between a commit and a Kafka send) is the one ADR-0037 solves a different way.

### Context

The commissioning brief's central complaint is that course, enrollment, and analytics data disagree. The architectural cause is the **dual write**: a handler commits a state change to PostgreSQL and then publishes an event to Kafka. If the process dies between the two, the database records an enrollment that no consumer ever hears about. Analytics are then permanently wrong, with no mechanism to detect it. Retries cannot fix this — the retry state dies with the process.

### Options

**A. Transactional outbox** — event written in the same transaction, relayed asynchronously.

**B. Publish-then-commit** — publish to Kafka first, then commit.

**C. Change data capture (Debezium)** reading the PostgreSQL WAL.

**D. Best-effort publish after commit**, with application-level retry.

### Decision

**Option A.** Events are inserted into `outbox` inside the same transaction as the state change. A relay in the worker binary polls unpublished rows every 200 ms using `FOR UPDATE SKIP LOCKED` and publishes to Kafka.

No module publishes to Kafka directly. A Kafka producer imported outside `internal/platform/outbox` is a defect, and that rule is greppable in review.

Option B inverts the failure: events published for state changes that never committed, which is worse. Option D is the status quo the project exists to replace. Option C is genuinely good and rejected for operational cost — a connector to run and a replication slot that, if it stops being consumed, silently accumulates WAL until the disk fills. Polling at 200 ms meets the staleness targets without that hazard.

### Consequences

**Positive.** Events cannot be lost. Kafka being unavailable means the outbox accumulates and drains on recovery, with no data loss. `outbox_backlog` and `outbox_oldest_unpublished_seconds` give early warning. Event ordering per aggregate follows insertion order.

**Negative.** Latency of up to one poll interval. An extra table with its own growth and pruning policy. Delivery is at-least-once, which makes consumer idempotency mandatory rather than optional (ADR-0007 and RFC §6.6). Two rows written per state change.

### Reversal trigger

Outbox backlog metrics showing the poll loop cannot keep pace, at which point CDC becomes worth its operational cost.

Why it is legacy: Temporal workflows now publish every event and the database change is the workflow's first step, so the outbox table and the relay have no remaining role (ADR-0037).

---

## ADR-0009 — Temporal for publishing only

**Status:** Superseded by ADR-0037 (2026-12-09); was Accepted · **Date:** 2026-09-24 · **RFC:** §7.3

> **Superseded in scope by ADR-0037 (2026-12-09):** Temporal no longer backs publishing only: every state change that produces an event is a Temporal workflow. The reasoning below about not using Temporal for ordinary writes was overturned by that decision.

### Context

Temporal is in the stack. The system has two candidate multi-step processes: course publishing and enrollment. Applying Temporal to both would look thorough; applying it to neither would waste a capability that fits one of them well.

### Options

**A. Temporal for publishing only.**

**B. Temporal for publishing and enrollment.**

**C. No Temporal** — publishing as a chain of queue messages.

### Decision

**Option A.**

Publishing has every property durable execution exists for: multiple steps with external side effects, a requirement to reach a terminal state, per-step retry, recovery after process death mid-sequence, and a mandate that partial failure must not corrupt the result (brief FR-2). Option C means hand-rolling step state, retry bookkeeping, and crash recovery — which is the argument *for* Temporal, restated.

Enrollment has none of those properties. It is one short transaction with no external calls, atomic by construction. A workflow would add latency and machinery while removing the transactional guarantee that currently makes it correct. Option B would be a worse design, not a more thorough one.

The restraint is deliberate and is expected to be challenged. Being able to explain why two superficially similar flows get different treatment is the point.

### Consequences

**Positive.** Publishing survives worker restarts mid-sequence. Per-activity retry with independent policies. Temporal UI gives free visibility into stuck publishes. Enrollment stays fast and transactionally simple.

**Negative.** A significant component used in one place, which may read as under-utilisation. Contributors must learn workflow determinism rules. Temporal down means publishing unavailable — though nothing else is affected.

### Reversal trigger

Enrollment acquiring external steps — payment, approval, external roster synchronisation — at which point it becomes a saga and Temporal becomes the right tool.

Why it is legacy: Temporal now runs every state change that produces an event, not publishing alone (ADR-0037); the case for a Temporal workflow on the publish flow itself lives on in ADR-0025.

---

## ADR-0021 — In-process outbox relay with a worker pool, ahead of Kafka

> **Superseded by ADR-0037 (2026-12-09):** the relay and its worker pool are removed; events are published by Temporal workflows.

> **Superseded in part by ADR-0033 (2026-11-25):** the in-process relay that ran every module's handlers is replaced by one publish-only relay per service and Kafka consumers; this record stays as the history of the bridge.

**Status:** Superseded by ADR-0037 (2026-12-09); the in-process handler path was already closed by ADR-0033 (recorded 2026-11-29) · **Date:** 2026-09-25 · **RFC:** §6.3, §21.0

### Context

After M0/M1, every write path correctly wrote to the `outbox` table, but nothing read it — no relay, no Kafka, no consumers. Events accumulated, unpublished, forever. This was flagged directly during an audit against `docs/baseline/SmartCourse.md`: §7's concurrency requirements (goroutines, channels, worker pools, `sync.WaitGroup`) were, at that point, demonstrated nowhere in production code — only in a test harness — and FR-4/FR-5 (async event processing, analytics metrics) were 0% implemented. Kafka, Schema Registry, and Protobuf remain genuinely M3 scope; the question is whether something real and non-Kafka-shaped can close part of this gap honestly, without resorting to the exact anti-pattern RFC §10 warns against: adding concurrency primitives with no real independent work behind them, purely to tick a box.

### Options

**A. Wait for M3.** Leave the gap as documented and correctly scoped, add nothing now.

**B. Add contrived concurrency examples** — a toy goroutine pool processing fake work, just to demonstrate the primitives.

**C. Build the outbox relay now, with a bounded worker pool, dispatching to in-process Go handlers instead of Kafka** — real consumption of the real events already being written, with Kafka slotted in later at exactly the point where "publish" happens today.

### Decision

**Option C.** `internal/platform/relay` polls `outbox` with `SELECT ... FOR UPDATE SKIP LOCKED` (unchanged from the original ADR-0006 design), dispatches claimed rows over a buffered Go channel to a fixed-size worker pool, and each worker runs every registered `Handler` for that event type inside its own transaction, checking and writing `processed_events` in the same transaction as the handler's effect (RFC §6.6, unchanged). `internal/analytics` is the first handler set, registered in `cmd/smartcourse/modules.go` — the composition root, per RFC §4.4.

This is not a toy. Every primitive the brief names is present because the work genuinely needs it: goroutines and a channel for the worker pool itself; `sync.WaitGroup` to drain in-flight workers on shutdown; `sync.Mutex` guarding an in-process "claimed by this instance" set (a legitimately process-local concern, not one requiring Redis — no other replica needs to see it, unlike the rate limiter or the token-version cache); `sync/atomic` for processed/failed/given-up counters; `context.Context` for cancellation, with a specific and non-obvious subtlety documented below.

Option A was rejected because the gap it accepts is large and the brief weights it heavily — and because a real fix was available at reasonable cost. Option B was rejected on RFC §10's own terms: contrived concurrency is worse than none, because it looks like coverage without being evidence of anything.

**Two bugs found building this, kept here rather than quietly fixed:**

1. Handing a worker's in-flight job the *outer* (shutdown) context meant that once cancellation began, an already-running handler could finish its Go code successfully but have its final database commit fail with `context canceled` — silently losing a result that looked like it had drained gracefully. Fixed by detaching the per-job context (`context.WithoutCancel`, bounded by its own timeout) from the shutdown signal, so in-flight work's *commit*, not just its *function return*, survives shutdown. Caught by `TestRelay_GracefulShutdown_DrainsInFlightWork` asserting on the database row, not just an in-memory flag — the first version of that test only checked the flag and would have passed against the bug.
2. `course.Service.validateMetadata` (unrelated to the relay, found during the same audit pass) called `context.Background()` internally instead of accepting the caller's context — meaning a client disconnecting mid-publish couldn't cancel that query. Fixed alongside adding the concurrent publish-validation path.

### Consequences

**Positive.** FR-4's async processing and FR-5's analytics metrics have real, working implementations today, not just schema tables waiting for M3. Every worker-pool/channel/goroutine claim in this codebase is now backed by a passing concurrency test (`internal/platform/relay/relay_integration_test.go`) that would fail if the pooling, idempotency, retry, or shutdown behavior regressed. The migration path to Kafka is a genuinely small, well-understood change: the poll loop's "mark published" step becomes "publish to Kafka," and today's in-process `Handler` functions become Kafka consumer handlers with the same signature.

**Negative.** No real dead-letter store yet — a poison event past `maxAttempts` is marked published anyway (logged at `ERROR`), losing at-least-once delivery for that one event, because MongoDB's `failed_events` collection (RFC §6.9) is still M3 scope. Analytics recompute-from-source on every relevant event rather than incrementally, which is correct and simple but means a hot course publishing/enrolling rapidly does more work per event than a pure counter increment would — acceptable at this scale, and consistent with ADR-0017's own preference for correctness over incremental-update cleverness. No scheduled reconciliation job exists yet (ADR-0017's other half); drift, if any bug ever causes it, has no self-healing mechanism today. Single relay instance only — the design tolerates multiple replicas at the SQL level (`SKIP LOCKED`), but the in-process `inFlight` set means only one process's own re-polling is protected against; running two relay instances today would rely on `SKIP LOCKED` alone for cross-instance safety, which is sufficient but untested here.

### Reversal trigger

Kafka, Schema Registry, and Protobuf landing (M3) — at which point this package's poll-and-dispatch loop is replaced by a Kafka producer/consumer pair, and today's `Handler` functions are rehomed as Kafka consumer handlers largely unchanged.

Why it is legacy: the relay and its worker pool were removed and Temporal workflows publish events (ADR-0037); the in-process handler path had already been closed by ADR-0033.

---

## ADR-0022 (legacy part) — Separate API and worker binaries over one shared codebase and database

**Status:** Legacy part. Superseded in part by ADR-0033 (recorded 2026-11-29): `cmd/api`, `cmd/worker`, the shared bootstrap package and the one shared codebase and database role no longer exist; each service has its own binaries and role. What still holds is the live ADR-0022. Extended by ADR-0026 · **Date:** 2026-10-19 · **RFC:** §4.2

### Context

Supervisor review of PR #1 asked for "separate services... at least an API service and a separate Temporal worker service. Each should have its own main, Dockerfile and compose entry. Each service should own its own tables too, since enrollment currently writes directly to the courses table." That's two asks bundled together, of very different sizes. The second — per-service table ownership — directly reverses ADR-0001 (modular monolith) and breaks ADR-0012's row-lock mechanism for enrollment correctness; it's deferred pending a direct conversation (`docs/rfc/differences-from-requirements.md` DR-010 tracks this). This record covers only the first, narrower ask: today's single binary (`--mode=api`/`--mode=worker` flag) genuinely doesn't give the independent build, deploy, restart, and scaling that "separate services" implies, and that part is both reasonable and achievable without touching the data architecture at all.

### Options

**A. Leave it as one binary.** Reject the request outright.

**B. Two binaries, two Dockerfiles, two Compose entries — same codebase, same database, same transactions.** Split the deployment artifact, not the architecture.

**C. Full microservices** — separate codebases or at least separate databases per domain, matching the per-service-table half of the request.

### Decision

**Option B.** `cmd/api` and `cmd/worker` are now two independent `package main`s, each with its own `Dockerfile.*` and `docker-compose.yml` entry, both importing a new `internal/platform/bootstrap` package that holds the composition-root wiring (`RegisterModules`, `BuildRelay`, shared `Connect`) previously in `cmd/smartcourse/modules.go`. Every domain module, every table, every transaction boundary is unchanged — `enrollment` still locks `courses` in the same transaction it writes an enrollment row in, because that's what ADR-0012 requires and this record doesn't touch that requirement.

Option A doesn't hold up: the review's complaint is accurate on its own terms — one binary with a mode flag does not give independent restart/scale/deploy, and "a flag" is a fair thing to push back on even where the reviewer's broader per-service-table ask goes further than the brief or our own architecture supports. Option C is the deferred half of the request — see DR-010 — and isn't rejected here, just not decided here; this record exists specifically so the uncontested part of the feedback didn't sit blocked behind the contested part.

`internal/platform/bootstrap` lives under `internal/`, not `cmd/`, because Go doesn't allow one `package main` to import another, and the composition root has to be importable by both binaries.

### Consequences

**Positive.** `cmd/api` and `cmd/worker` can now be deployed, restarted, and scaled independently — an API replica restarting doesn't interrupt the outbox relay, and vice versa. `docker compose up` now actually starts the application (a confirmed, separate gap from the same review — previously there was no Dockerfile and no app entry in `docker-compose.yml` at all). The composition root relocating to `internal/platform/bootstrap` is a clean move, not a workaround: RFC §4.4's "one place allowed to import every module" rule is satisfied by the package, not by which directory tree it sits under.

**Negative.** Two images to build and push instead of one; CI and any deploy tooling need to know about both. A shared `go.mod` means a change to one module's dependencies still triggers a rebuild of both images, even if only one binary's behavior actually changed — Option C would avoid that at the cost of everything ADR-0001 already weighed against it.

### Reversal trigger

None anticipated for this record specifically. If DR-010's broader per-service-table question resolves toward full microservices, this ADR is superseded by that larger change, not reversed on its own.

Why it is legacy: `cmd/api`, `cmd/worker`, the shared bootstrap package, the one shared codebase and the one database role no longer exist; each service has its own binaries, module, schema and role (ADR-0033, ADR-0026). The part that still holds, separate API and worker binaries, is ADR-0022 above.

---

## ADR-0027 — The relay holds each row's claim through handling

**Status:** Superseded by ADR-0037 (2026-12-09); was Accepted · **Date:** 2026-11-17 · **RFC:** §6.3 · **Amends:** ADR-0006 and ADR-0021 (the claim mechanism only)

> **Superseded by ADR-0037 (2026-12-09):** there is no relay and no outbox row to claim. This record stays as the history of the claim mechanism.

### Context

ADR-0006 and ADR-0021 both rely on `FOR UPDATE SKIP LOCKED` so that several relay replicas can poll the same outbox without handling an event twice. Adversarial testing after the module split (finding F-04, `docs/plans/module-split-findings.md`) showed the code did not deliver that. `poll` claimed a batch of rows inside a transaction that **committed immediately**, so the row locks were gone before any handler ran. A second replica could then claim the same rows and run the same handler concurrently; the loser failed on the `processed_events` unique violation, producing spurious failure counts and attempt bumps. Handlers that write only inside their own transaction stayed correct because `processed_events` made the duplicate harmless. A handler with a non-transactional side effect (an email, an external call) would have done it twice. The code comment claiming "without double-processing a row" was false for more than one replica.

### Options

**A. Leave it and rely on idempotency alone.** Correct for today's handlers, wrong for the next one, and it leaves the documented guarantee untrue. Rejected.

**B. A lease column** (`claimed_by`, `claimed_until`) updated at claim time, with expiry for crashed claimers. Works across connections and survives long handlers, but needs a migration, clock assumptions, and a reaper for expired leases.

**C. Hold the claim transaction open through handling.** Each worker claims one row (`SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1`) in its own transaction, runs its handlers, marks the row published (or records the failure), and commits. A crashed replica's connection drops, Postgres releases the lock, and the row becomes claimable again. No schema change.

**D. Advisory locks per event id.** Same effect as C with a second lock mechanism to reason about. Rejected as redundant.

### Decision

**Option C.** Each worker in the bounded pool holds one claim transaction per row it is handling. Handlers still run their own transactions and write `processed_events`, so idempotency remains a second line of defence. Related changes made in the same fix: a `recover()` around handler execution so a panic is a failed delivery and not a crashed process (F-05); `outbox.last_error` and the final attempt count are now persisted on failure and give-up (F-28); shutdown stops claiming and lets the current row finish on a detached context with a 30-second timeout; the old in-process `inFlight` set is replaced by a short cooldown so a failing row is not retried in a hot loop.

### Consequences

**Positive.** The documented guarantee is now true across replicas: a second replica skips a row being handled (checked by `TestBugrepro_TwoRelays_SameEventRunsConcurrently`). A crashed replica releases its rows without any reaper. No migration.

**Negative.**
- **Each worker holds an extra database connection while handling**, so the pool needs roughly twice the worker count in connections.
- **Throughput per replica is bounded by the worker count**; claiming is per row, not per batch. `WithBatchSize` remains in the API but does nothing.
- **A slow handler holds a row lock and a transaction open** for its whole duration. Handlers should stay short; a long-running one would argue for option B.
- Still no dead-letter store: a poison event past `maxAttempts` is marked published with its error recorded in `last_error`, not parked (ADR-0021's known gap, unchanged).

### Reversal trigger

If handlers become slow enough that held transactions hurt (long idle-in-transaction sessions, connection pressure), move to a lease column (option B). In M3 the poll-and-dispatch loop is replaced by Kafka consumption, where per-consumer offsets make this claim mechanism unnecessary.

Why it is legacy: there is no relay and no outbox row to claim any more (ADR-0037).

---

## ADR-0029 (legacy part) — Two event transports behind one seam, in-process and Kafka

> **Superseded in part by ADR-0033 (2026-11-25):** the in-process transport is removed; Kafka is the only transport and each service consumes independently.
>
> **Code note (2026-11-26):** the in-process path is also gone from `libs/relay`. `WithPublisher`, `Handlers()`, `Publishing()` and the unclaused original claim query named below no longer exist; the publisher is `relay.New`'s second argument and every relay claims per aggregate. Read the text below as the history of the bridge, not as a description of the code.

**Status:** Legacy part. Superseded in substance by ADR-0033 (recorded 2026-11-29): the in-process transport and `EVENT_TRANSPORT` were removed and the relay behind the seam is gone (ADR-0037). What still holds is the live ADR-0029. Accepted by the project owner 2026-11-26 · **Date:** 2026-11-18 · **RFC:** §6.2, §6.3 · **Would amend:** ADR-0021's reversal trigger, ADR-0027

### Context

ADR-0021 built the outbox relay with in-process handlers and said that when Kafka lands, "publish" becomes a Kafka producer and the handlers become consumer handlers. Two facts complicate a straight replacement. The `core` compose profile deliberately has no Kafka (ADR-0018), yet the worker and the relay run in it. And ~300 existing integration tests exercise the handlers through the in-process relay.

### Options

**A. Replace the in-process relay with Kafka outright.** One path, no drift. Every integration test and the `core` profile then need a broker, and there is no rollback if the Kafka path misbehaves.

**B. Two transports behind one seam (proposed).** `EVENT_TRANSPORT=inprocess` keeps today's behaviour; `kafka` makes the relay produce to Kafka and runs consumer groups that call the same handlers. The outbox stays the only path to Kafka (RFC §6.2).

**C. Keep in-process for domain handlers and use Kafka only for new consumers.** Smaller change, but the events the RFC says flow through Kafka would not, so FR-4's "Kafka event backbone" is only half true.

### Decision

**Option B.** The handler contract (`HandlerFunc`, idempotency through `processed_events` in the handler's own transaction) is the seam. In Kafka mode a consumer opens the transaction, checks and writes `processed_events` with the effect, commits, then commits the offset. A consumer that fails past its retry budget parks the event (ADR-0031) and advances, so a poison message cannot stop a partition. Handler suites run against both transports; end-to-end tests run on Kafka.

### Consequences

**Positive.** The fast dev loop and `core` profile survive; rollback is a config change; the same handlers are proven on both transports.

**Negative.** Two code paths can drift; the mitigation is the shared handler suites and running E2E on Kafka. More configuration. The relay's per-row claim (ADR-0027) is held while producing, so a slow broker holds a connection per in-flight row.

### Reversal trigger

If the two transports diverge in behaviour more than once, or nobody uses `inprocess` outside tests, drop it and make Kafka the only transport (option A).

### Implementation notes (2026-11-24, Phase 3: `libs/relay`, `libs/config`, `services/worker/transport`)

What was built (accepted by the project owner on 2026-11-26):

- **Selection.** `EVENT_TRANSPORT=inprocess|kafka` (default `inprocess`; any other value fails `config.Load`, so it fails startup in every binary). Kafka mode requires `KAFKA_BROKERS` and `SCHEMA_REGISTRY_URL`. Consumer tuning: `KAFKA_CONSUMER_MAX_IN_FLIGHT` (4), `..._MAX_ATTEMPTS` (5), `..._BACKOFF_BASE` / `..._BACKOFF_MAX`, `..._SHUTDOWN_TIMEOUT`, and `KAFKA_PRODUCE_TIMEOUT` (20s, at most 25s because the relay gives one row 30s).
- **The seam is in the relay, the Kafka code is not.** `libs/relay` gained `Publisher` (`Publish(ctx, DecodedEvent) error`), `WithPublisher`, `Deliver` (the existing check-`processed_events`-then-handle-then-mark transaction, now exported) and `Handlers()`. It still imports no Kafka client and no `libs/events`, so the link-graph guard's ban on Kafka code in identity-api and analytics-api (which link the handler packages, hence `libs/relay`) is unaffected. The implementation is the new package `services/worker/transport` (encoding, `Publisher`, consumer `Runner`, start-up checks).
- **Publish step.** In publish mode the relay's per-row step encodes the row (`libs/events`: JSON payload parsed strictly into the event type's Protobuf message, wrapped in the Envelope, framed with the envelope subject's registry id, `schema_version` = the payload subject's registry version), produces it to the topic chosen by the event-type prefix (RFC §6.5), keyed by `aggregate_id`, and marks the row published only after the broker's acknowledgement (`acks=all`). The registered handlers are not run by the relay in this mode.
- **Per-aggregate order needed a change to the claim.** ADR-0027's claim (`ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`) lets worker B publish row N+1 of an aggregate while worker A is still producing row N, and lets a retried row be overtaken. In publish mode the claim adds `AND NOT EXISTS (an earlier unpublished row of the same aggregate)`. The per-row claim and its transaction are otherwise unchanged; in-process mode runs the original query. A test with four workers fails without the clause. Cost: the outbox has no index on `aggregate_id`, so the check scans the unpublished rows; fine for a small backlog, to be indexed (a migration, not done here) if the backlog is large.
- **Failures.** A row that cannot be encoded (unknown event type, payload not matching its schema) returns an ordinary error: the relay retries it up to `maxAttempts`, then parks it and marks it published; rows of other aggregates are not held up while it burns its budget, and later rows of the same aggregate wait for that bounded time, then go out in order. A broker problem is marked `relay.Transient` and does **not** consume the attempt budget (an outage must not dead-letter good events); the row is only backed off. Exceptions are the broker's non-retriable verdicts on the record itself (message too large, corrupt, invalid topic), which count as ordinary failures.
- **Dead-letter contract (for ADR-0031).** `relay.DeadLetter{Event, Consumer, Err, Attempts}`, `relay.DeadLetterSink{Park(ctx, DeadLetter) error}`, `relay.WithDeadLetterSink`. When the relay gives up it parks first, once per failed consumer (`relay.RelayConsumer` for a failed publish), and marks the row published only after every `Park` succeeded; if one fails the row stays unpublished, the failure is logged and counted (`ParkFailures`) and the next claim tries again. `Park` must be idempotent on (event id, consumer). With no sink the old log-and-drop behaviour remains and is the documented gap.
- **Consumers.** One consumer group per consumer name (several handlers may share a name, as analytics does), subscribed to the topics of its event types; each record is decoded back to the `relay.DecodedEvent` the existing handlers take and run through `relay.Deliver`, so the same handlers run unchanged under both transports; the offset is committed by `libs/kafka` only after `Deliver` returned nil. After the retry budget, `OnExhausted` parks through the same sink (three tries, then the full event is logged and counted) and the offset advances. The `outbox_id` that mirror handlers use for their last-event guard travels in a record header (`outbox_id`), because the envelope has no field for it.
- **Start-up.** In kafka mode the worker provisions the topics (`topics.Ensure`) and reads every subject's latest id and version from the registry; an unreachable registry or a missing subject stops the worker with an error naming it. *(Update 2026-11-29, split services: this holds for `course-worker` and `notification-worker`, whose wiring returns the `eventbus.Prepare` error and exits. `analytics-worker` retries Prepare with backoff and starts no consumer meanwhile, and `identity-worker`'s relay retries its publisher with backoff, so those two stay up.)* It does not register schemas (`libs/events/cmd/register-schemas` does).
- **Health.** `kafka.HealthCheck(brokers)` is exposed by the worker's transport (`HealthCheck()`) as the non-fatal readiness check. The worker has no HTTP surface, so nothing serves it yet.

Verified (local, `go test -race -tags=integration`, real Postgres and Redis, a real `apache/kafka:3.7.0` broker): per-aggregate order end to end (8 aggregates x 15 events, 4 relay workers); a row re-published by the relay plus a record produced a third time yields one effect; a consumer cancelled mid-handler, with its effect uncommitted, resumes with nothing lost and nothing doubled; the broker stopped then started with a backlog growing meanwhile drains with no loss, no dead letters and no attempt consumed; an undecodable record and a handler that always fails are parked and the healthy records behind them are applied; a sink that refuses is counted and does not stall the partition; an unencodable row is parked by the relay and blocks nothing else; the worker's two end-to-end tests (events to analytics, course and enrollment effects; events to certificate and mail) pass under both transports. Mutation checks: removing the per-aggregate clause, treating a failed publish as success, accepting a refused `Park`, and swallowing handler errors in the consumer each made the matching test fail.

**Not verified.** The real Schema Registry in the transport tests (a stand-in serves ids and versions; registration against the compose registry is covered by `libs/events`' `live` tests only); a Confluent-format consumer (Java or Go) reading these bytes, so interop is still checked against the documentation only; more than one broker, TLS, SASL; throughput, consumer lag and the cost of the per-aggregate claim under load; a hard process kill between the broker's ack and the relay's commit (simulated by re-publishing a row, not by killing a process); the compose stack running `EVENT_TRANSPORT=kafka` from the built images.

**Known gaps.** (1) A consumer's dead-lettering cannot hold the offset when the sink is down: `libs/kafka`'s hook has no error return, so after three tries the event survives only in the log (the relay side, by contrast, keeps the row). *Update 2026-11-29: gap (1) no longer holds; see ADR-0031, Amendment 2026-11-27: `libs/eventbus` holds a record the sink refuses, the partition stalls, and the alert `DeadLetterRecordHeld` fires.* (2) Events of different aggregates, and so of different topics, are unordered; the end-to-end test showed a `course_completed` handler retrying until the `student_enrolled` it depends on arrived. The five-attempt budget with short backoff could dead-letter such an event if its predecessor lags by more than a few seconds; a consumer that needs a parent event should make that retry window explicit. (3) `DecodedEvent.SchemaVersion` in kafka mode is the registry version, not the outbox row's. (4) Switching an existing deployment to Kafka: rows already published in-process never reach Kafka, and a new consumer group starts at the beginning of each topic.

Why it is legacy: Kafka became the only transport and the outbox relay behind the seam was removed (ADR-0033, ADR-0037), so the in-process transport, `EVENT_TRANSPORT` and the relay publish step no longer exist. The consumer contract that still holds is ADR-0029 above.

---

## ADR-0035 — The publishing service: workflows and activities on separate task queues

**Status:** Superseded by ADR-0036 (2026-12-09); accepted by the project owner on 2026-11-25 · **Date:** 2026-11-25 · **RFC:** §7 · **Related:** ADR-0009, ADR-0025, ADR-0033, ADR-0036

> **Superseded by ADR-0036 (2026-12-09):** `services/publishing`, `publishing-worker`, `libs/contracts/publishing` and the second task queue are removed; the workflow runs in `course-worker` on one queue. This record stays as the history of the split.

### Context

The publish workflow's activities touch course data, the object store, the search index and the cache, so the old worker imported the course service to run them. The review asked for the workflows to live in their own service.

### Decision

- `services/publishing` (`publishing-worker`) holds only the deterministic orchestration: the activity graph, retry policies and failure handling of `PublishCourseWorkflow`. It has no database and imports no service code.
- The activities run in `course-worker`, which owns the data, on a separate task queue. The workflow calls every activity **by name** on that queue. `course-api` starts the workflow by name on the workflow queue and passes the activity queue in the workflow input.
- `libs/contracts/publishing` is the contract (workflow name, the two queues `publish-workflows` and `course-activities`, activity names, the DTOs). It is **wire format**: Temporal history stores the names and the JSON field names, so they are pinned by tests and must not change without a versioning plan.
- A test requires the set of activities the workflow schedules to equal the contract's list, so adding an activity on one side fails the build of the other.

### Consequences

**Positive.** Orchestration and business logic deploy and fail independently; no code import and no new API between the services.

**Negative.** The combined workflow-and-activities path is only proven by the container end-to-end tests (E01, E12); a Temporal outage degrades the publishing worker's readiness instead of crashing it. In-flight workflows scheduled before a contract change must be drained or versioned.

### Reversal trigger (note 2026-11-30)

None stated when this record was written. ADR-0033's reversal trigger (merge API and worker per service if operating ten long-running binaries proves too costly) covers the extra process; no trigger specific to the workflow/activity queue split or the contract in `libs/contracts/publishing` has been recorded.

Why it is legacy: the publish workflow runs in `course-worker` on one task queue, so the separate publishing service, its contract module and the second queue were removed (ADR-0036).

---

## ADR-0036 (legacy part) — Publish workflow runs in course-worker; one task queue

**Status:** Legacy part. Superseded in part by ADR-0039 (2026-12-12): the workflows no longer run in `course-worker`; the orchestrator-worker hosts every workflow and activity and reaches the services through internal APIs. What still holds is the live ADR-0036 · **Date:** 2026-12-09 · **RFC:** §7

### Decision (the superseded part)

- The workflow, its registration and its contract (workflow name, task queue, activity names, `FailureType`, the DTOs) lived in the package `core/course/publishflow` (they now live in `libs/contracts/publishflow`).
- `course-worker` runs one Temporal worker (component `temporal`) that serves the workflow and every activity on the single queue `TEMPORAL_TASK_QUEUE` (default `course-publish`). `course-api` starts the workflow by name on that queue. `TEMPORAL_ACTIVITY_QUEUE` and `PublishWorkflowInput.ActivityQueue` are removed; the activities take the workflow's own queue.
- `course-worker` now reports a non-fatal `temporal` readiness check (a Temporal outage shows as degraded, it does not stop the consumers or jobs) and exports the `workflow_*` counters on its own metrics listener.
- The workflow still calls every activity by name, and the activities still call the course service layer in process; no internal HTTP layer is introduced.

### Consequences (the superseded part)

- The property "the process that runs the workflow has no database and imports no service code" held at deployment level under ADR-0035 and no longer does: the worker that runs the workflow also holds the database. It now rests on the package boundary only: `publishflow` imports `go.temporal.io/sdk`, `google/uuid` and the standard library and nothing from the course service. A test in the package (`core/course/publishflow/imports_test.go`) fails if it imports any other package of this repository or a database, Redis, Kafka, MongoDB or Asynq client; it replaces the old `services/publishing/independence_test.go`, which went with the module.
- Orchestration and business logic no longer deploy or fail independently. A deploy of `course-worker` restarts the workflow runner with the consumers and jobs.

### Amendment of 2026-12-09, the sentence that no longer holds

`course-worker` still serves the publish workflow and every course activity from one queue.

Why it is legacy: the workflows and activities now run in the orchestrator-worker and reach the services through internal APIs, so `course-worker` runs no Temporal worker, no longer holds the workflow's database access by design, and no longer exports the workflow counters (ADR-0039).

---

## ADR-0037 (legacy part) — Events are published by Temporal workflows; the outbox and relay are removed

**Status:** Legacy part. Superseded in part by ADR-0039 (2026-12-12): the queues, the activity caps and the worker that builds the Kafka producer moved from `course-worker` and `identity-worker` to the orchestrator-worker. What still holds is the live ADR-0037 · **Date:** 2026-12-09 · **RFC:** §6, §7

### Decision (the superseded part)

- **One queue per service.** `TEMPORAL_COURSE_TASK_QUEUE` (`course-flows`) and `TEMPORAL_IDENTITY_TASK_QUEUE` (`identity-flows`). `identity-api` and `identity-worker` now use Temporal, so Temporal moves into the `core` compose profile.
- **Capacity.** Each worker caps concurrent activities (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, default 16, below the default Postgres pool of 20).

### Consequences (the superseded part)

- **A worker starts while Kafka is down (resolved 2026-12-10).** Start-up used to provision the topics and check the Schema Registry, and failed when it could not, so restarting `course-worker` during a Kafka outage blocked every course write until Kafka returned. Both workers now build their producer on the first publish (`eventbus.LazyPublisher`): a failed build is a transient publish failure that the workflow retries, and the next attempt builds again. E2E scenario F6 restarts `course-worker` with Kafka stopped and shows it stays up, keeps the publish pending and delivers the event once, after Kafka is back. `identity-worker` already worked this way. `analytics-worker` and `notification-worker` still provision topics at start; they are pure consumers and no write path depends on them.

Why it is legacy: the workflows, their activity pools and the Kafka producer are now in the orchestrator-worker (ADR-0039); `course-worker` and `identity-worker` run no Temporal worker and build no producer. The detached publish workflow, the idempotent step, event ids and ordering, and the alerts stay in the live ADR-0037.

---

## Appendix — Template for new records

```markdown
## ADR-NNNN — <Title>

**Status:** Proposed | Accepted | Superseded by ADR-NNNN · **Date:** YYYY-MM-DD · **RFC:** §N

### Context
What situation forces a decision. Constraints and requirements in play.
State the problem, not the preferred answer.

### Options
Each genuinely considered option, with its merits. A rejected option
described fairly is what makes this record useful later.

### Decision
What was chosen and why. Address the strongest counter-argument directly.

### Consequences
**Positive.** What this buys.
**Negative.** What it costs. An ADR with no negative consequences is incomplete.

### Reversal trigger
The observable condition that should prompt revisiting this.
"None anticipated" is acceptable when true, with a reason.
```

### Note (2026-11-30): counts in this record

The counts in this record are dated and differ because the provisioning grew; they are not contradictions. Current facts, verified 2026-11-30 in `observability/`: **10 alert rules** (`prometheus/rules/smartcourse.yml`) and **13 dashboard panels** (`grafana/dashboards/smartcourse-overview.json`). "Eight alert rules and one 12-panel dashboard" in the Implementation notes is the count at 2026-11-25. The 2026-11-24 live verification says "13 panels"; that figure was not re-derived for that date and is superseded by the current count above.

---

*End of decision register.*
