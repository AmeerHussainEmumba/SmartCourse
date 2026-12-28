# PRD-001 — SmartCourse Backend

| Field | Value |
|---|---|
| Status | Final: delivered with Week 3 (2026-11-29), accepted at the final code review (2026-12-01). All milestones M0 to M4 are built except the items §11 lists as not built (milestone status is in §11) |
| Version | 0.2 |
| Last updated | 2026-12-01 |
| Source of truth for scope | `docs/baseline/SmartCourse.md` (frozen — this PRD may not contradict it, only elaborate it) |
| Source of truth for architecture | `docs/rfc/smartcourse-rfc.md`, `docs/adr/smartcourse-adr.md` |
| Divergences from the baseline | `docs/rfc/differences-from-requirements.md` |
| Audience | Anyone who needs to know what the platform is for and what it must do: the supervisor, product and delivery staff, and engineers before they read the RFC. It uses no implementation detail beyond what a requirement needs |

> This document did not exist in the original brief. `docs/baseline/SmartCourse.md` is the commissioning problem statement; it lists "PRD Requirement — key use-cases, functional and non-functional requirements, timeline/milestones, traceability" as an expected outcome without itself being structured that way. This PRD fills that gap (logged as DR-005). It restates and elaborates the frozen brief; it does not add scope the brief didn't ask for. Where a requirement here needs architectural detail, it links to the RFC rather than duplicating it — the RFC is authoritative on *how*, this document is authoritative on *what* and *why it matters to the product*.

---

## 1. Problem statement

EduCorp's SmartCourse platform is growing faster than its current backend can support. Four symptoms, as stated in the brief:

1. Publishing a course is slow and manual.
2. Students can't find relevant courses.
3. Course, enrollment, and analytics data disagree with each other.
4. The system doesn't hold up under traffic spikes, and background processing isn't reliable.

This PRD scopes the backend rebuild that addresses those four symptoms. See `docs/baseline/SmartCourse.md` for EduCorp's full framing.

## 2. Goals

Restated from the brief in outcome terms — each goal is something a reviewer can check for, not just an intention:

| Goal | What "done" looks like |
|---|---|
| G1 | An instructor can publish a course and, without manual intervention, see it become searchable, cached, and analytics-tracked |
| G2 | Two students racing for the last seat in a capped course never both get in, and never both get rejected when a seat is free |
| G3 | A student's enrollment, progress, and certificate are never lost, even if the process crashes mid-request |
| G4 | Dashboard numbers (enrollments, completions, popular courses) always agree with what the database actually contains, within a stated staleness window |
| G5 | Any request or background job's outcome can be explained by looking at traces and metrics, not by reading logs line by line |
| G6 | A new contributor can run the system locally and make a safe first change without asking the original author |

*Numbering note (2026-11-30): the goals in this table are the PRD's own. The RFC numbers its goals separately: RFC G4 (diagnosability) is PRD G5, RFC G5 (contributor accessibility) is PRD G6, and RFC G6 (scale headroom) has no PRD goal; the scalability row below cites RFC G6. Other numbers do not correspond, so a bare "G5" is always ambiguous: write "PRD G5" or "RFC G5".*

G6 exists because of a decision made explicit during scoping: **the team is one person today and is expected to grow.** Documentation and test coverage are treated as first-class deliverables, not polish, specifically so growth doesn't create a bottleneck on the original author. See §7 (Non-functional requirements) and §9 (Documentation and test requirements).

## 3. Actors

| Actor | Description |
|---|---|
| **Student** | Browses, enrolls, tracks progress, completes lessons, earns certificates |
| **Instructor** | Authors courses, modules, and lessons; publishes and updates them; views their course roster and stats *(roster endpoint rejected as not needed and not built, DR-028; a published course gets a new draft through `POST /courses/{id}/draft`, DR-029)* |
| **Admin** | Manages user roles, investigates audit and failure data, has platform-wide visibility |

A user holds exactly one role (RFC assumption A6). Reversal trigger, per the RFC: if a user ever needs more than one role, the enum becomes a role/permission table.

## 4. Key use cases

Each use case names the actor, the trigger, the expected outcome, and the requirement(s) it exercises. These are the scenarios integration and end-to-end tests should be built around (see §9).

### UC-1 — Instructor authors and publishes a course

An instructor creates a course, adds modules and lessons (including uploaded assets), and requests publication. The system validates metadata, verifies assets, makes the course searchable in the same commit that makes it live, refreshes the outline cache right after, and initializes analytics (see the status note below) — all without the instructor needing to trigger or babysit each step individually. The course becomes visible to students only once every step succeeds; if any step fails, the course they already published (if any) is untouched, and the instructor is told what went wrong. *(FR-1, FR-2)*

*Status (2026-11-30): analytics is initialised by the analytics service when it consumes `course.course_published`, not by a workflow step; the outcome is the same (DR-027).*

### UC-2 — Instructor updates an already-published course

An instructor edits a live course (adds a lesson, fixes a typo) and republishes. Currently-enrolled students see no interruption and no broken state while the update processes. Their existing progress is not lost, even though the update creates new content rows internally. *(FR-2)*

*Status (2026-12-01): the promotion mechanism (immutable versions, blue-green, no broken in-between state) is built and tested, and `POST /courses/{id}/draft` creates the second draft of a published course, so edit-and-republish works through the API (DR-029).*

### UC-3 — Student discovers and enrolls in a course

A student searches or browses the catalogue, filters by category/level, and enrolls in a course. If the course has a seat limit, enrollment is rejected once the limit is reached — correctly, even when many students attempt to enroll in the same near-full course at the same moment. A student cannot enroll in the same course twice while already enrolled, but can re-enroll after withdrawing. *(FR-1, FR-3, FR-7)*

### UC-4 — Student progresses through a course and earns a certificate

A student marks lessons complete as they go. Progress is visible immediately. Once every lesson in the currently published version is complete, the course is marked complete and a certificate is issued. The certificate is independently verifiable by a third party without authentication. *(FR-1, FR-3)*

### UC-5 — Platform reacts to activity without blocking the user

Enrolling, publishing, and completing a lesson all trigger downstream work — analytics updates, notifications, cache/search updates. None of that work makes the user wait, none of it is lost if a downstream system is temporarily unavailable, and none of it double-processes if the same event is delivered twice. *(FR-3, FR-4)*

### UC-6 — Admin diagnoses a problem

An admin (or, operationally, the on-call engineer) needs to know why a course failed to publish, why a notification wasn't delivered, or why a dashboard number looks wrong — and needs to answer that from traces, metrics, and an audit/event trail, not by asking the original author or reading raw logs end to end. *(FR-6)*

### UC-7 — Platform reports on its own health

Anyone with access to the analytics endpoints can see total students, instructors, published courses, enrollment trends, completion rates, average time to complete, popular courses, average courses per student, and failed-event counts — and those numbers are trustworthy because they self-correct on a schedule rather than drifting silently. *(FR-5)*

## 5. Functional requirements

Numbered to match the brief's own FR groupings (`docs/baseline/SmartCourse.md` §"Core Functional Requirements").

### FR-1 — Course & user management

- Users cannot choose their role at registration. Everyone registers as a student through the email-first flow (`POST /auth/register` takes the email only). Only an admin makes someone an instructor or an admin (`PATCH /admin/users/{id}/role`). Owner's decision (2026-12-28): people must not register as whoever they please. See DR-043.
- Instructors create and update courses, modules, and learning assets (uploaded, not just referenced).
- Students enroll in courses, subject to: no duplicate active enrollment, an optional seat limit, and optional prerequisites.
- Enrollment history is retained, including past withdrawals.
- Users can reset a forgotten password and verify their email address, via single-use, expiring, hashed tokens delivered by email (DR-008).
- **Acceptance criteria:** covered by UC-1, UC-3; enforced at the database layer (partial unique indexes, check constraints — RFC §5.3), not only in application code.

### FR-2 — Content publishing workflow

- Publishing validates metadata, verifies assets, updates the search index, refreshes caches, and initializes analytics. *(Analytics is initialised by the analytics consumer, DR-027.)*
- The course is marked Ready only once every step above has succeeded.
- A partial failure never corrupts the already-published version — students see either the old version or the new one, never a broken in-between state.
- **Acceptance criteria:** covered by UC-1, UC-2; the "no broken in-between state" requirement is specifically what blue-green version promotion (ADR-0010) exists to guarantee, and is verified by workflow failure-injection tests (RFC §18.6).

### FR-3 — Enrollment workflow

- Enrollment records the student, initializes their progress, updates analytics, and may trigger a notification.
- Must handle high volume, must be idempotent (retrying an enrollment request never double-enrolls), must apply backpressure rather than fail under load, must recover from mid-operation failures, and must stay correct under concurrent access.
- **Acceptance criteria:** covered by UC-3; concurrency correctness is verified by an explicit multi-goroutine test asserting a seat limit is never exceeded (RFC §18.3) — this is called out because it is the single test in the suite that catches a class of bug invisible to any functional/manual test.

### FR-4 — Distributed & event-driven behaviors

- Publishing, analytics updates, notification delivery, cache sync, and search indexing all execute asynchronously, independent of the request that triggered them.
- These flows are traceable and recoverable, handle failure gracefully, avoid duplicate processing, and support workload spikes and concurrent execution.
- **Acceptance criteria:** covered by UC-5; "avoid duplicate processing" is verified by a replay test asserting counters are unchanged when the same event is processed twice (RFC §18.3, §6.6).

### FR-5 — Analytics metrics

All nine metrics the brief names, each with a stated store and freshness target (RFC §9.1): total students, total instructors, total courses published, new enrollments over time, course completion rate, average time to complete, most popular courses, average courses per student, and failed events/workflow issues.

- **Acceptance criteria:** covered by UC-7; each metric has both an event-driven update path and a scheduled reconciliation path, and a test asserting they converge (RFC §9.2).

### FR-6 — System observability & reliability

- Clear separation of responsibilities between components.
- Monitoring and logging across all key flows.
- Ability to diagnose failures in publishing, enrollment, and background tasks specifically — not just "something went wrong somewhere."
- High consistency and accuracy across all data models.
- **Acceptance criteria:** covered by UC-6; a single trace ID must be traceable from an HTTP request through the Temporal workflow that publishes the event, Kafka, and any resulting Asynq job (RFC §12.2) — verified in Jaeger and asserted by the E2E scenario `TestE2E_E02_OneTraceAcrossPipeline`, and is the specific capability that makes this requirement checkable rather than aspirational.

### FR-7 — Concurrent processing & high-performance backend

- Course publishing runs independent steps concurrently where dependencies allow, demonstrating goroutines, WaitGroups/errgroups, channels, context propagation, and graceful error handling.
- High-volume background work (notifications, analytics aggregation, event processing, scheduled jobs, cache sync) runs through bounded worker pools with job queues, graceful shutdown, retries, and backpressure.
- Shared resources (caches, counters, popularity stats, rate-limiter state) are synchronized correctly — `sync.Mutex`/`RWMutex` for process-local state, Redis for state shared across replicas (this distinction is a named risk in RFC §10.3, because getting it backwards compiles, passes the race detector, and is still wrong).
- No race conditions, deadlocks, or goroutine leaks — enforced continuously via `-race` and `goleak` in CI (RFC §10.6), not verified once and assumed to hold.
- **Acceptance criteria:** covered by UC-1 (concurrent publishing activities), UC-3 (worker-pool-backed background processing), and the concurrency test suite in RFC §18.3.

## 6. Non-functional requirements

Full detail lives in the RFC; this section states the product-level commitment each one exists to keep.

| NFR | Commitment | RFC detail |
|---|---|---|
| Consistency | Anything a user can assert as fact about their own account is never wrong or missing | §3 |
| Latency | Users never wait for work that doesn't affect what they're told | §3.4, §13.1 |
| Scalability | Design carries no known failure mode at tens of thousands of concurrent learners, even though that load isn't generated in this phase | RFC §13.3, RFC G6 |
| Availability & degradation | Every dependency's failure mode is known in advance and is a degradation, not silent data loss, with PostgreSQL as the sole accepted exception | §13.4 |
| Security | Credential theft, token replay, privilege escalation, horizontal data access, mass assignment, injection, enumeration, and unauthorized asset access are all in scope and mitigated | §11 |
| Observability | Any request or background task is diagnosable end to end via one trace | §12 |
| Contributor accessibility | A competent engineer new to Go or this domain can run the system and make a safe change without the original author (PRD G6; RFC G5) | RFC §22 |

## 7. Non-goals

Restated from RFC §2.2 for visibility in the product document. Explicitly out of scope: payments/billing, video hosting/transcoding, quizzes/grading, live sessions/chat/forums, multi-tenancy, i18n/l10n, a recommendation engine, mobile/offline sync, production Kubernetes/IaC deployment, and measured load testing. If any of these become required later, that's new scope requiring a new PRD revision, not a silent expansion of this one.

## 8. Assumptions

Full list with impact and reversal conditions: RFC §2.3. Two are called out here because they were confirmed directly with the product owner rather than inferred:

- **A10 — Audit/event history is a genuine product requirement**, queried by administrators. Confirmed 2026-09-24.
- **A9 — The team is solo today, plural tomorrow.** Confirmed 2026-09-24; this is why §6's "contributor accessibility" row and §9 below are treated as requirements, not nice-to-haves.

## 9. Documentation and test requirements

Elevated to their own section because of A9: documentation and tests are how a one-person project stops being a one-person dependency.

**Documentation.** Every module has a README explaining what it owns and why. Every non-trivial decision gets an ADR (`docs/adr/`). Every place the design adds to or reinterprets the frozen brief gets an entry in `docs/rfc/differences-from-requirements.md`. The RFC's onboarding path (§22) is kept current as the system grows, not written once and abandoned.

**Testing.** Per RFC §18, with an explicit addition here: every test file states, in a comment or accompanying doc, *what it verifies and why that verification matters* — not just what it calls. A test suite that passes but doesn't explain what failure it would have caught is not useful to a future contributor deciding whether it's safe to change the code it covers. Coverage spans:

- Unit tests — domain logic, no database
- Integration tests — real Postgres via testcontainers, because mocks can't verify constraint or transaction behavior
- Concurrency tests — the highest-value tier; see FR-3 and FR-7 acceptance criteria above
- Security tests — auth bypass attempts, IDOR checks (a student fetching another student's resource by ID), mass-assignment attempts, injection attempts against raw-SQL paths, rate-limit and lockout behavior on login
- Contract tests — event schema compatibility against the registry
- Query-shape tests — mechanical N+1 and offset-pagination regressions

`docs/guides/testing.md` (written alongside the test suite and kept current; see also `test/README.md` for the end-to-end tier) indexes every test category: what it checks, how to run it, and what a failure means — the "how to run them" and "what they check" the product owner asked to be maintained.

## 10. Traceability matrix

Maps each functional requirement to its architecture section, its governing ADR(s), and its test tier. This is the product-facing companion to RFC Appendix A, which maps requirements to architecture only; this table adds the test-coverage column the Execution Guidelines' deliverables checklist asks for.

| Requirement | RFC section | Key ADR(s) | Test tier |
|---|---|---|---|
| FR-1 Course & user management | §5.3.1–5.3.4, §8 | ADR-0002, 0005, 0012 | Unit, Integration |
| FR-1 Duplicate/limit/prerequisite enrollment rules | §8.1 | ADR-0012 | Concurrency, Integration, E2E E09 |
| FR-2 Publishing workflow, partial-failure safety | §7 | ADR-0009, 0010, 0011, 0025, 0028, 0035 | Workflow, Integration, E2E E12 |
| FR-3 Enrollment idempotency & recovery | §5.3.5, §6.6, §8.1 | ADR-0006, 0012 | Concurrency, Integration |
| FR-4 Event-driven, no duplicate processing | §6 | ADR-0006, 0007, 0008 | Concurrency, Contract |
| FR-5 Analytics (all nine metrics) | §9 | ADR-0017 | Integration |
| FR-6 Observability & diagnosability | §12 | ADR-0032 | E2E E02 (one trace through the pipeline), Integration, Unit (`libs/telemetry`) |
| FR-7 Concurrency primitives, no races/leaks/deadlocks | §10 | ADR-0021, 0027 | Concurrency (`-race`, `goleak`), Unit |
| Security (§11 threat model) | §11 | ADR-0015, 0020 | Security, Unit, Integration, E2E E10, E14 |
| Asset upload/storage | §7.4, §11.7 | ADR-0019 | Integration |

### 10.1 Week 3 deliverables

Added 2026-11-29. Each row names where the deliverable is described, the decision that governs it, and where it is proven. The proof for every row, with its date and result, is in `docs/plans/week-3-acceptance-matrix.md`; the E2E scenarios are in `test/e2e/` (`TestE2E_E01_` to `TestE2E_E14_`).

| Week 3 deliverable | Requirement | RFC section | Key ADR(s) | Where it is tested |
|---|---|---|---|---|
| Kafka event flows: every event published by a Temporal workflow with unlimited retries (ADR-0037, as built a detached publish workflow in the orchestrator, ADR-0039; it was a transactional outbox with one publish-only relay per service), four aggregate topics, consumers per service | FR-4, UC-5 | §6, §4.4 | ADR-0037 (supersedes 0006 and 0027), 0007, 0014, 0033 (ADR-0029's in-process transport is removed) | Integration (`libs/eventflow`, `libs/kafka`, `libs/eventbus`); E2E E01, E03, E05, E06 |
| Event contracts: Protobuf, Schema Registry at BACKWARD compatibility, golden files | FR-4 | §6.4, §6.8 | ADR-0008, 0030 | Contract (`libs/events` golden and codec tests, `libs/events/cmd/register-schemas`); E2E E11 |
| Analytics metrics: all nine, event-driven with scheduled reconciliation | FR-5, UC-7 | §9 | ADR-0017 | Integration (`core/analytics/analytics`); E2E E01, E08 |
| Observability: trace context through the event envelope, Prometheus metrics, Grafana dashboard, alert rules, rate limiting | FR-6, UC-6 | §12, §11.3 | ADR-0032, 0020 | Unit and integration (`libs/telemetry`, `libs/ratelimit`); E2E E02; live checks in `scripts/verify-deliverables.sh` (TS-PROM, TS-GRAF, TS-JAEGER) |
| Audit archive, dead-letter parking and replay (failed-events list, detail and replay by republish; admin only) | FR-6, UC-6 | §5.4, §6.8, §6.9 | ADR-0004, 0031, 0034 | Unit and integration (`core/audit`, `libs/mongostore`, `libs/eventbus`); E2E E04, E13, E10 |
| Idempotency: `Idempotency-Key` on course-api writes; per-consumer `processed_events` markers so a redelivered event changes nothing | FR-3, FR-4, UC-5 | §6.6, §8.1, §15.1 | ADR-0037, 0033; DR-023 in `docs/rfc/differences-from-requirements.md` | Integration (`libs/idempotency`, `libs/eventflow`); E2E E03, E09 |
| Background jobs (Asynq): notification delivery and scheduled reconciliation | FR-4, FR-7 | §6.7, §9 | ADR-0013, 0014 | Integration (`libs/asynqx`, `libs/jobs`); E2E E05, E07 |
| Scheduled search-index and cache repair job | FR-2, UC-1 | §7 | ADR-0025 (amendment 2026-11-29) | Integration (`core/course/services/course/repair_integration_test.go`, run against real Postgres and Redis only) |

Not covered by any row, by decision or because it is not built: `GET /admin/audit` and `GET /admin/events` (listing endpoints for the audit log and the event archive), tail sampling, Alertmanager, delivery of password-reset and email-verification mail. They are listed in RFC §21.0.

## 11. Milestones

Status at 2026-11-29. The RFC owns the delivery plan and the mapping to the Execution Guidelines' weekly review cadence (RFC §21, §21.1; §21.0 holds the long status text, including what is not verified). See `docs/rfc/differences-from-requirements.md` (DR-006) for why our build order departs from a literal weekly reading of the Execution Guidelines. Test evidence per item is in `docs/plans/week-3-acceptance-matrix.md`.

| Milestone | Scope | Week (RFC §21.1) | Status at 2026-11-29 |
|---|---|---|---|
| M0 Foundations | Repository layout, Compose profiles, fail-fast config, logging, health endpoints, migrations, CI; the complete schema; RFC, PRD, initial ADRs | 1 | Built. The outbox, `processed_events` and idempotency tables started in a shared `platform` schema and now live in each service's own schema (ADR-0033); the outbox itself was later replaced by `flow_results` and workflow-first publication (ADR-0037) |
| M1 Core services | Identity, course/module/lesson CRUD with versioning, enrollment with row locking, progress, catalogue | 1 | Built. Certificates were added in M3 |
| M2 Workflows | Temporal publishing workflow, concurrent activities, blue-green promotion, failure handling, publish-status endpoint | 2 | Built: workflow and activities both ran in `course-worker` (ADR-0036; ADR-0035 had a separate `publishing-worker`); as built since 2026-12-13 every workflow and activity runs in the `orchestrator-worker`, whose activities call the services' internal HTTP APIs (ADR-0039). `POST /courses/{id}/draft` creates a second draft of a published course (2026-12-01, DR-029) |
| M3 Events | Protobuf schemas and registry, event publication (outbox relay, then Temporal workflows, ADR-0037), Kafka topics and consumers, Asynq pools, scheduled reconciliation, dead-letter handling, certificates | 3 | Built in Week 3 and split into independent services (ADR-0033 to ADR-0035; five services after ADR-0036). The search indexer and cache invalidator stay inside the publish workflow (DR-018). The search-index and cache repair job was added on 2026-11-29 and is tested against Postgres and Redis containers only |
| M4 Observability and hardening | OpenTelemetry with trace context through the envelope, Prometheus metrics, Grafana dashboard as code, Jaeger, rate limiting, admin and audit endpoints, onboarding guide, final documentation | 3 | Built, with the exceptions listed here (status at 2026-11-29; was "In progress" earlier the same week). Built: tracing, metrics, dashboard, alert rules, rate limiting, the failed-event admin endpoints (list, detail, replay), the onboarding guide and the final documentation (matrix rows EG-G-2 and DOC-2 are `proven`). Not built: `GET /admin/audit` and `GET /admin/events`, tail sampling, Alertmanager |

One item is a deliberate non-build, not a delay: a multi-stage fan-out/fan-in channel pipeline (SmartCourse.md §7 asks for pipelines "where appropriate"). The production fan-outs are the Temporal activity pairs of the publish workflow and the channel-fed pool of 8 goroutines in `VerifyAssets` (DR-045). Owner decision of 2026-11-29, matrix row B-7.4.

## 12. Open questions

Tracked as they arise; resolved items move to §8 (Assumptions) with a confirmation date, or trigger a new entry in `differences-from-requirements.md` if resolving them changes scope. Open as of 2026-11-30:

- Whether one Go module per library package is acceptable in place of a single `libs/common` (DR-020): accepted; the supervisor's confirmation is attested by the owner (matrix SR-3), with no written reply in the repository (RFC §21.0).
- ~~Whether a plain SQL seed script is required in place of the HTTP-driven seed tool (DR-012).~~ Closed 2026-12-01: DR-012 accepted, the HTTP-driven seed tool stands.
- ~~Owner confirmation of the choices in DR-023 to DR-026 (`Idempotency-Key` edges, analytics ownership, certificates and notifications, the Workflow Issues source).~~ Closed 2026-12-01: accepted by the project owner at the final review.

---

*End of PRD-001.*
