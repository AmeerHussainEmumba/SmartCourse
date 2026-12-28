# RFC — Differences from Requirements

| Field | Value |
|---|---|
| Status | Living document; reviewed in full at the final code review (2026-12-01): every record is Accepted or Resolved except DR-028, which was proposed and rejected as not needed (not built, by decision) |
| Last updated | 2026-12-28 |
| Related | `smartcourse-rfc.md`, `smartcourse-adr.md`, `docs/baseline/SmartCourse.md`, `docs/baseline/Execution Guidelines.md` |
| Audience | The supervisor and reviewers who judge the project against the baseline documents, and engineers who need to know where and why the build departs from them |

> **Update 2026-12-18 (schema redesign, ADR-0040 to ADR-0047).** There is no `processed_events`, `token_version`, `course_stats`, `platform_snapshot`, `daily_enrollments`, `course_search_index`, per-minute reconciler or notification titles table any more: consumers are idempotent by their own keys, every request reads the user's role and status from the auth Redis, analytics figures are counted on read and a twice-daily stats check repairs the copies. Records below that name those mechanisms describe the system when they were written; dated updates in DR-014, DR-018, DR-022, DR-024, DR-026, DR-027 and DR-028 say what changed. DR-031 to DR-038 record the redesign's own departures.

> **Update 2026-12-09 (ADR-0037).** The records below were written while every producing service had a transactional outbox and a relay. Events are now published by Temporal workflows (RFC §6.2) and the outbox tables, `libs/outbox` and the relay engine are gone (`libs/relay` is now `libs/eventing`, `outbox_id` is `event_seq`). Where a record below says "outbox", "relay" or "`outbox.Write`", it describes the design at the date of the record, not the current code. The decisions themselves (per-service ownership of the data, idempotent consumers, the event catalogue) are unchanged.

## Purpose

`docs/baseline/SmartCourse.md` and `docs/baseline/Execution Guidelines.md` are frozen. They are not edited as the design evolves, and they are the documents this project is judged against. Whenever our design adds something they don't ask for, interprets something they leave silent, or deliberately reads a section of theirs differently from its literal wording, that decision is logged here — what changed, why, and why it was justified rather than simply avoided.

An entry here is not an admission of a mistake. It's the record that lets a reviewer — or a future contributor — tell a deliberate, reasoned divergence apart from an accidental one, the same distinction `smartcourse-adr.md` draws for internal design decisions. If an entry's reasoning turns out to be wrong, the fix is a new entry that supersedes it, not a silent edit.

**Rules for this document**, mirroring the ADR register:

- An entry is never edited to reflect a reversal. It is marked `Superseded` and a new entry is appended.
- Entries are categorized: **Addition** (we added something the baseline doesn't mention), **Interpretation** (the baseline is silent or ambiguous and we made a judgment call), **Correction** (we found and fixed an error in our own prior documentation, not in the baseline), or **Clarification** (the RFC or the brief names a behaviour but not its edges, and we recorded the edges we chose, for example DR-022 to DR-026).

---

## Index

| # | Title | Category | Status |
|---|---|---|---|
| [DR-001](#dr-001--minio-for-object-storage) | MinIO for object storage | Addition | Accepted |
| [DR-002](#dr-002--authentication-mechanism-is-unspecified-in-the-brief) | Authentication mechanism is unspecified in the brief | Interpretation | Accepted |
| [DR-003](#dr-003--mongodbs-purpose-is-unstated-in-the-brief) | MongoDB's purpose is unstated in the brief | Interpretation | Accepted |
| [DR-004](#dr-004--gorm-is-bounded-to-simple-crud-raw-sql-elsewhere) | GORM is bounded to simple CRUD; raw SQL elsewhere | Interpretation | Accepted |
| [DR-005](#dr-005--a-formal-prd-is-authored-as-a-new-document) | A formal PRD is authored as a new document | Addition | Accepted |
| [DR-006](#dr-006--weekly-milestones-are-review-checkpoints-not-a-build-order) | Weekly milestones are review checkpoints, not a build order | Interpretation | Accepted |
| [DR-008](#dr-008--password-reset-and-email-verification) | Password reset and email verification | Addition | Accepted |
| [DR-009](#dr-009--separate-api-and-worker-binaries-per-supervisor-review) | Separate API and worker binaries, per supervisor review | Addition | Accepted; the single worker superseded in part by ADR-0033 (decided 2026-11-25, applied 2026-11-26) |
| [DR-010](#dr-010--per-service-table-ownership-and-liquibase-deferred-pending-discussion) | Per-service table ownership and Liquibase — deferred pending discussion | Interpretation | Resolved — both halves confirmed by 2026-11-03 (see entry's updates; tables → DR-013, Liquibase → entry itself) |
| [DR-011](#dr-011--further-splitting-cmdapi-into-per-domain-deployable-services) | Further splitting cmd/api into per-domain deployable services | Interpretation | Accepted; four images superseded in part by ADR-0033 (decided 2026-11-25, applied 2026-11-26) |
| [DR-012](#dr-012--seed-data-created-through-the-service-layer-not-a-sql-script) | Seed data created through the service layer, not a SQL script | Interpretation | Accepted by the project owner at the final review (2026-12-01); no supervisor reply recorded; the seed tool is an HTTP client of the running APIs, built |
| [DR-013](#dr-013--schema-per-service-reverses-dr-010s-shared-schema-position) | Schema-per-service reverses DR-010's shared-schema position | Interpretation | Accepted |
| [DR-014](#dr-014--search-indexing-and-course-detail-caching-pulled-forward-into-m2) | Search indexing and course-detail caching pulled forward into M2 | Addition | Accepted |
| [DR-015](#dr-015--dr-008s-existing-asynq-notification-path-was-inaccurate) | DR-008's "existing Asynq notification path" was inaccurate | Correction | Accepted |
| [DR-016](#dr-016--syncrwmutex-required-by-the-tech-stack-not-used-not-previously-logged) | sync.RWMutex: required by the tech stack, not used, not previously logged | Interpretation | Accepted; use added 2026-11-26 |
| [DR-017](#dr-017--course_stats-and-daily_enrollments-were-computed-but-unreadable) | course_stats and daily_enrollments were computed but unreadable | Correction | Accepted |
| [DR-018](#dr-018--search-indexer-and-cache-invalidator-stay-inside-the-publish-workflow-not-rehomed-as-kafka-consumers) | search-indexer and cache-invalidator stay inside the publish workflow | Interpretation | Accepted |
| [DR-019](#dr-019--observability-stays-m4-week-3s-literal-ask-notwithstanding) | Observability stays M4, Week 3's literal ask notwithstanding | Interpretation | Superseded by ADR-0032 |
| [DR-020](#dr-020--one-go-module-per-service-and-per-shared-library-beyond-the-baselines-clear-moduleservice-separation) | One Go module per service and per shared library, beyond the baseline's "clear module/service separation" | Interpretation | Accepted; supervisor confirmation attested by the owner (matrix SR-3), no written reply in the repository |
| [DR-021](#dr-021--the-analytics-metric-count-is-nine-not-ten) | The analytics metric count is nine, not ten | Correction | Accepted |
| [DR-022](#dr-022--limits-and-behaviours-chosen-during-the-bug-fix-pass-confirmed) | Limits and behaviours chosen during the bug-fix pass, confirmed | Clarification | Accepted |
| [DR-023](#dr-023--idempotency-key-scope-and-replay-semantics) | `Idempotency-Key` scope and replay semantics | Clarification | Accepted by the project owner at the final review (2026-12-01); implemented |
| [DR-024](#dr-024--analytics-ownership-and-the-metric-count-after-week-3) | Analytics ownership and the metric count after Week 3 | Clarification | Accepted by the project owner at the final review (2026-12-01); implemented |
| [DR-025](#dr-025--certificates-and-notification-design-choices) | Certificates and notification design choices | Clarification | Accepted by the project owner at the final review (2026-12-01); implemented |
| [DR-026](#dr-026--workflow-issues-source-and-the-three-event-gaps) | Workflow Issues source, the three event-catalogue gaps, and what is not backfilled | Clarification | Accepted by the project owner at the final review (2026-12-01); implemented |
| [DR-027](#dr-027--publishing-does-not-initialise-analytics-the-analytics-consumer-creates-the-row) | Publishing does not initialise analytics; the consumer creates the row | Correction | Accepted by the project owner at the final review (2026-12-01); built (the analytics consumer creates the row) |
| [DR-028](#dr-028--the-instructor-roster-endpoint-is-not-built) | The instructor roster endpoint is not built | Correction | Proposed, rejected as not needed (project owner, final review 2026-12-01); not built (no baseline requirement names a roster; our own PRD wording) ; built in the redesign, 2026-12-18 (`GET /courses/{id}/students`) |
| [DR-029](#dr-029--a-published-course-cannot-be-edited-and-republished-through-the-api) | A published course cannot be edited and republished through the API | Correction | Accepted; implemented 2026-12-01 (`POST /courses/{id}/draft`); the original entry is kept |
| [DR-030](#dr-030--enrollment-history-is-kept-for-every-course-that-is-not-deleted) | Enrollment history is kept for every course that is not deleted | Interpretation | Accepted by the project owner (2026-12-15); built in the schema redesign (course delete, PR 6) |
| [DR-031](#dr-031--category-deletes-are-not-audited) | Category deletes are not audited | Interpretation | Resolved by the project owner (2026-12-18): option A, built (`course.category_deleted` is audited) |
| [DR-032](#dr-032--analytics-copies-can-be-wrong-for-up-to-12-hours) | Analytics copies can be wrong for up to 12 hours | Interpretation | Accepted by the project owner (2026-12-17) |
| [DR-033](#dr-033--user-copies-are-compared-by-totals-only) | User copies are compared by totals only | Interpretation | Accepted as designed (2026-12-18); course and notification copies compared row by row since 2026-12-20 (see update) |
| [DR-034](#dr-034--audit-and-event-history-are-kept-120-and-90-days) | Audit and event history are kept 120 and 90 days | Interpretation | Accepted by the project owner (2026-12-15) |
| [DR-035](#dr-035--certificate-verification-shows-a-suspended-or-deleted-users-name) | Certificate verification shows a suspended or deleted user's name | Interpretation | Accepted by the project owner (2026-12-18) |
| [DR-036](#dr-036--an-instructor-demoted-while-active-keeps-live-courses) | An instructor demoted while active keeps live courses | Interpretation | Resolved by the project owner (2026-12-18): demotion archives, re-promotion unarchives; built |
| [DR-037](#dr-037--a-slow-enroll-answers-202-without-a-status-url) | A slow enroll answers 202 without a status URL | Interpretation | Accepted by the project owner (2026-12-18) |
| [DR-038](#dr-038--two-refusals-the-design-does-not-list) | Two refusals the design does not list | Clarification | Accepted by the project owner (2026-12-18) |
| [DR-039](#dr-039--a-delete-run-stopped-after-the-course-row-is-gone-does-not-re-send-course_deleted) | A delete run stopped after the course row is gone does not re-send course_deleted | Known gap | Accepted by the project owner (2026-12-22): the twice-daily stats reconciliation is the repair; no tombstone |
| [DR-040](#dr-040--a-role-change-that-cannot-start-its-course-side-parks-it-a-lost-user_role_changed-is-only-logged) | A role change that cannot start its course side parks it; a lost user_role_changed is only logged | Interpretation | Accepted by the project owner (2026-12-22) |
| [DR-041](#dr-041--a-suspension-inside-the-last-smtp-exchange-does-not-stop-that-mail) | A suspension inside the last SMTP exchange does not stop that mail | Clarification | Accepted by the project owner (2026-12-22): a very rare case; no row lock |
| [DR-042](#dr-042--failed-events-expire-replayed-after-7-days-parked-after-89) | Failed events expire: replayed after 7 days, parked after 89 | Interpretation | Accepted by the project owner (2026-12-22); built as described |
| [DR-043](#dr-043--users-cannot-choose-their-role-at-registration) | Users cannot choose their role at registration | Interpretation | Accepted by the project owner (2026-12-28) |
| [DR-044](#dr-044--completion-rate-time-to-complete-and-new-enrollments-are-per-course-only) | Completion rate, time to complete and new enrollments are per course only | Interpretation | Accepted by the project owner (2026-12-28) |
| [DR-045](#dr-045--go-concurrency-is-used-where-it-is-the-appropriate-tool) | Go concurrency is used where it is the appropriate tool | Interpretation | Accepted by the project owner (2026-12-28) |

---

## DR-001 — MinIO for object storage

**Category:** Addition · **Date:** 2026-09-24 · **Related:** ADR-0019

### What differs

The SmartCourse.md tech stack lists no object/blob storage technology. We added **MinIO**, an S3-compatible self-hosted store, as a new Compose service.

### Why

SmartCourse.md requires instructors to "upload learning materials" and requires asset verification as a publishing step. There is no functional path to satisfying that requirement with the listed stack — PostgreSQL, MongoDB, and Redis are all poor fits for arbitrary-size binary assets, for reasons detailed in ADR-0019. Some store for asset bytes is not optional; the brief simply doesn't name one.

MinIO is chosen over a real cloud provider's object storage to keep local development and CI free of external credentials and network dependencies, and over storing bytes in PostgreSQL or on the API's local filesystem for the reasons ADR-0019 details in full.

**This addition is called out explicitly, twice: once here, once in ADR-0019, and a third time in the RFC's technology allocation table (§4.7) — because it is the one component in this system that is not permission granted by the tech stack, but a gap the tech stack left for us to fill.** We want it kept, not quietly folded into the stack list as if it had always been there.

### If this turns out to be wrong

Reversal trigger matches ADR-0019: a real cloud deployment target is chosen, at which point MinIO is swapped for the provider's object storage via configuration, not a rewrite, because the client speaks the S3 API either way.

**Note 2026-11-25.** The Compose image is now the community fork `pgsty/minio` (client `pgsty/mc`), pinned by tag and digest, because the official `minio/minio` and `minio/mc` images can no longer be pulled on a fresh machine. It is a third-party fork under AGPLv3 (as seen in the image's `--version` output and bundled licence file); the application is unchanged (S3 API only). Details, risk and revert steps: ADR-0019 amendment.

---

## DR-002 — Authentication mechanism is unspecified in the brief

**Category:** Interpretation · **Date:** 2026-09-24 · **Related:** ADR-0015

### What differs

Neither SmartCourse.md nor the Execution Guidelines specifies an authentication mechanism, despite both documents assuming distinct user roles (student/instructor/admin) throughout. We chose JWT access tokens with rotating, hash-stored refresh tokens.

### Why

Some authentication scheme is required for role-based access to function at all; the brief is silent on which. ADR-0015 gives the full reasoning (statelessness at the stated concurrency target, argon2id over bcrypt, rotation with reuse detection). This entry exists so the *absence* of a specified mechanism — and the fact that a real choice was made to fill it — is visible in one place, rather than only discoverable by reading ADR-0015 in isolation.

### If this turns out to be wrong

Matches ADR-0015: a requirement for immediate global token revocation would force session-based auth or a denylist instead.

---

## DR-003 — MongoDB's purpose is unstated in the brief

**Category:** Interpretation · **Date:** 2026-09-24 · **Related:** ADR-0004

### What differs

SmartCourse.md lists MongoDB in the tech stack with no stated purpose or role. We scoped it narrowly to event archive, audit log, and failure forensics — and explicitly excluded it from the synchronous request path and from analytics aggregates.

### Why

"Presence in the stack is permission, not obligation" (ADR-0004) is the governing principle applied here: MongoDB being listed does not by itself justify any particular use of it. The one textual anchor in SmartCourse.md is a single passing phrase — operational data "not being efficiently processed for reporting, **auditing**, or platform insights." That is real but thin, so this is logged as an interpretation rather than treated as if the brief had specified an audit subsystem in detail. Confirmed as intended scope by the product owner on 2026-09-24 (see RFC assumption A10).

### If this turns out to be wrong

Matches ADR-0004: audit ceasing to be a requirement, or event volume proving low enough that a partitioned PostgreSQL table suffices.

---

## DR-004 — GORM is bounded to simple CRUD; raw SQL elsewhere

**Category:** Interpretation · **Date:** 2026-09-24 · **Related:** RFC §5.9

### What differs

SmartCourse.md's tech stack names GORM as the data-access technology. Our design uses GORM only for single-entity CRUD and simple associations, and uses raw parameterised SQL for the catalogue query, search, analytics aggregation, and any query with a non-trivial join or window function.

### Why

This is not a rejection of GORM — it is used, as specified, for what it does well. The boundary exists because GORM's `Preload` issues a second query per association, which is both a common source of N+1 regressions and, more importantly, hides the generated SQL on exactly the paths (§13.2's keyset-pagination and no-N+1 rules) where the generated SQL must be known, not inferred. Repository methods return the same domain types regardless of which path served them, so the boundary is invisible outside `repository.go` files. Logged here because "GORM" in the stack list could be read as "GORM everywhere," and that reading is deliberately not what we built.

### If this turns out to be wrong

No reversal trigger anticipated; this is a code-organization boundary, not a bet on future information.

### Update (2026-12-18): GORM runs transactions only

The schema redesign went further than this entry says. Every query in `core/` is hand-written SQL through `tx.Raw` / `tx.Exec` inside GORM transactions (`db.Transaction`); no service uses GORM's model CRUD (`Create`, `First`, `Save`, `Updates`, `Delete`) or associations, single-entity writes included. GORM provides the connection pool, the transactions, context propagation and the query logger (`libs/db`). The reason is the redesign's locking rules: each lock is taken in its own statement in one fixed order (`SELECT ... FOR UPDATE`, then the writes), and seat and budget checks run before any write, which is easiest to read and review when the SQL is written out. The original text above is kept as written; the `libs/db` package comment now says the same as this update.

---

## DR-005 — A formal PRD is authored as a new document

**Category:** Addition · **Date:** 2026-09-24 · **Related:** `docs/prd/smartcourse-prd.md`

### What differs

`docs/baseline/SmartCourse.md` is the commissioning brief — problem statement, business goals, functional requirements, tech stack. It is not itself structured as a PRD (no formal use-cases, no requirements traceability matrix, no explicit non-functional requirements section), yet its own "Expected Outcomes" section lists a "PRD Requirement" with exactly those sub-items, and RFC Appendix A already points to `docs/prd/smartcourse-prd.md` as a deliverable. We are authoring that document as new work, derived from the frozen brief.

### Why

The brief asks for a PRD-shaped deliverable without being one itself. Rather than retrofit PRD structure into a document we're not permitted to edit, we write a separate PRD that cites `SmartCourse.md` as its source of truth for scope. Confirmed with the product owner on 2026-09-24: `SmartCourse.md` and `Execution Guidelines.md` stay frozen; the PRD is new.

### If this turns out to be wrong

Not applicable — this is fulfilling a stated deliverable, not a bet.

---

## DR-006 — Weekly milestones are review checkpoints, not a build order

**Category:** Interpretation · **Date:** 2026-09-24 · **Related:** RFC §21, §21.1

### What differs

The Execution Guidelines lay out a three-week, module-by-module execution plan (Week 1: foundation and CRUD; Week 2: enrollment and publishing; Week 3: events and observability) and frame it as the assignment's structure. Our actual delivery plan (RFC §21, milestones M0–M4) does not build the system in that order — most notably, the complete database schema (including the outbox, idempotency tables, and `lesson_key`) is created in M0, and enrollment is implemented in M1 alongside course CRUD, both ahead of where the weekly plan would introduce them.

### Why

Retrofitting the outbox, idempotency keys, and `lesson_key` after other write paths already exist means touching every one of those paths a second time — which is exactly the class of inconsistency this project exists to eliminate, reintroduced by our own build order. The weekly plan is a review and feedback cadence ("share progress with your mentor," Execution Guidelines §2), which we follow; it is not, on our reading, a claim that these specific tables or flows must not exist before a given week. Per direction from the product owner: the weekly checkpoints are honored as checkpoints, but do not dictate the technical build sequence. RFC §21.1 states this mapping explicitly and shows what is additionally delivered ahead of schedule at each checkpoint, so a reviewer comparing our progress against the weekly plan can see the mapping rather than a mismatch.

### If this turns out to be wrong

If the mentor/reviewer intends the weekly scope as a hard technical gate rather than a review cadence, this entry is superseded and the delivery plan is resequenced to match.

---

## DR-008 — Password reset and email verification

**Category:** Addition · **Date:** 2026-09-24 · **Related:** RFC §5.3.1, §15.2

### What differs

Neither `SmartCourse.md` nor the Execution Guidelines mentions password reset or email verification. Since authentication itself was already an interpretation (DR-002), the original identity endpoint list (register, login, refresh, logout, profile) simply carried that silence forward — a real gap, not a deliberate scoping choice. We added both flows: `POST /auth/password-reset/request`, `POST /auth/password-reset/confirm`, `POST /auth/verify-email/resend`, `GET /auth/verify-email/confirm`, backed by single-use hashed tokens (`password_reset_tokens`, `email_verification_tokens`), delivered by email through the existing Asynq notification path.

### Why

An authentication system without a password-reset path isn't a smaller version of a real auth system — it's an incomplete one; a locked-out user has no recovery route. Confirmed with the product owner on 2026-09-24 as in-scope. No new infrastructure: both flows reuse the token-hashing pattern already established for refresh tokens (ADR-0015) and the notification delivery path already established for other emails (ADR-0014).

### If this turns out to be wrong

Not applicable — this closes a gap rather than making a bet; no condition would make removing it correct short of dropping password-based auth entirely.

---

## DR-009 — Separate API and worker binaries, per supervisor review

**Category:** Addition · **Date:** 2026-10-19 · **Related:** ADR-0022

### What differs

Supervisor review of PR #1 asked for independently deployable API and worker services, each with its own `main`, Dockerfile, and Compose entry — not what the original brief or RFC specified (one binary, `--mode` flag, RFC §4.2).

### Why

A fair request on its own terms: one binary with a mode flag genuinely doesn't give independent build/deploy/restart/scale, which "separate services" reasonably implies. Implemented as `cmd/api` and `cmd/worker`, both sharing the existing modular-monolith codebase and database (ADR-0001 unaffected) via a new `internal/platform/bootstrap` composition root. Full reasoning: ADR-0022.

### If this turns out to be wrong

Not applicable — this is a deployment-artifact change with no architectural downside identified; reversing it would mean returning to one binary, which no one has asked for.

### Update 2026-11-26 — the single worker is superseded by per-service workers

Superseded in part by the microservices split (ADR-0033 to ADR-0035, `docs/plans/microservices-split.md`): there is no longer one shared `worker` binary. Each service has its own API and/or worker binary (`identity-api`/`identity-worker`, `course-api`/`course-worker`, `analytics-api`/`analytics-worker`, `notification-worker`, `publishing-worker`, `audit-api`/`audit-worker`; 11 binaries with the `identity-admin` CLI), and `services/worker` was deleted. The principle of this entry, separate API and worker artifacts, now applies per service. *Update 2026-12-09 (ADR-0036): `publishing-worker` was folded into `course-worker`, so the count is now nine long-running binaries, ten with the `identity-admin` CLI.* *Update 2026-12-13 (ADR-0039): the `orchestrator-worker` (`core/orchestrator`) was added; it hosts every Temporal workflow and is the only Kafka event publisher, so the count is now ten long-running binaries, eleven with the `identity-admin` CLI. `course-worker` and `identity-worker` run only Kafka consumers and scheduled jobs.*

---

## DR-010 — Per-service table ownership and Liquibase — deferred pending discussion

**Category:** Interpretation · **Date:** 2026-10-19 · **Related:** `docs/for-the-devs/` pushback document (hosted on Claude — see that doc for the full case), ADR-0001, ADR-0012

### What differs

The same review asked for two further changes we have not implemented: (1) each service owning its own database tables, with no cross-service reads/writes — cited specifically against `enrollment` locking the `courses` row during enrollment; and (2) replacing `golang-migrate` with Liquibase, changelog-per-service.

### Why this is logged as "proposed," not "accepted"

Both reverse specific, reasoned ADRs rather than filling a gap the brief left open — (1) reverses ADR-0001's modular-monolith decision and breaks ADR-0012's row-lock mechanism for the enrollment seat-limit guarantee (proven by `TestEnroll_SeatLimit_NeverExceededUnderConcurrency`); (2) adds a JVM dependency to an all-Go stack for a capability (`golang-migrate` already has tested down-migrations for every change) we don't have a confirmed gap in. Neither the original brief nor the RFC names a technical problem these solve that our current design doesn't already address — see the pushback document for the point-by-point case, built from `docs/baseline/SmartCourse.md` and `docs/baseline/Execution Guidelines.md` directly. This is deliberately NOT resolved unilaterally: both are flagged for direct discussion with the supervisor before any implementation decision, which is why this entry's status is `Proposed`, not `Accepted` — unlike every other entry in this register, this one doesn't yet represent a settled position.

### If this turns out to be wrong

If the supervisor confirms either requirement after discussion (e.g., an org-wide Liquibase standard we're not aware of, or a grading rubric that specifically requires per-service databases), this entry is superseded by a new one recording the implementation, with a new ADR superseding ADR-0001/ADR-0012 as applicable.

### Update — 2026-10-26: per-service tables half resolved, in our favor

The direct conversation this entry was waiting on happened. The supervisor's per-service table ask was about matching Emumba's own company convention for a later review, not a rejection of the reasoning above — she explicitly understands and accepts the shared-database case. The Liquibase half of this entry wasn't revisited and remains open as originally written. See DR-011 for what the conversation did ask for instead, and ADR-0023 for the resulting decision.

### Update — 2026-11-03: Liquibase half now resolved too

A later written review asked for Liquibase again ("own Liquibase changelog" per service). Asked directly, the supervisor confirmed: "Liquibase not a hard requirement for you. You're on golang-migrate just we need to make sure each service has its own migrations folder." Both halves of this entry are now resolved — neither in the direction the original review asked for, but both by direct confirmation rather than this project's own unilateral case. `golang-migrate` stays (`libs/db`, `Makefile`), reorganized into one independent migration sequence per service (`migrations/{platform,identity,course,analytics}/`) rather than Liquibase changelogs. See DR-013 and ADR-0024 for what that same conversation asked for on data ownership, which this register's original per-service-table reasoning did not survive unchanged.

### Update 2026-11-26 — per-service tables carried through to the outbox

The per-service data ownership direction confirmed in DR-013 was completed by the microservices split (ADR-0033): the shared `platform` schema (outbox, `processed_events`, `idempotency_keys`) is removed, each service owns those tables in its own schema, and each service connects with its own Postgres role. One database remains. The migration sets are now `migrations/{platform,identity,course,analytics,notification,cutover}/`; `platform` keeps only the extensions. Liquibase is unaffected.

### Status (2026-11-30)

Resolved, as the index says: both halves were confirmed by the supervisor (updates of 2026-10-26 and 2026-11-03). The sections above, including "logged as proposed", are the original 2026-10-19 reasoning and are kept as written. The `docs/for-the-devs/` pushback document cited in the header was hosted on Claude and is not in this repository (`docs/for-the-devs/` holds only `GETTING_STARTED.md`); its case is summarised in the sections above, which are the record in the repository.

---

## DR-011 — Further splitting cmd/api into per-domain deployable services

**Category:** Interpretation · **Date:** 2026-10-26 · **Related:** ADR-0022, ADR-0023, DR-010

### What differs

The brief doesn't ask for more than an API service and a worker service (the ADR-0022/DR-009 request). A follow-up conversation with the supervisor, after she clarified the DR-010 per-service-table ask was about company convention rather than a correctness concern, raised a further request: split the application into 4-5 separately deployable Docker images while keeping the core architecture (shared database, shared transactions) intact — her own example was "separating out the APIs into a different service."

### Why this is logged as "accepted," not "proposed"

Unlike DR-010, this doesn't reverse any existing ADR — it's an extension of ADR-0022's own reasoning, applied with finer granularity, and the supervisor's own framing already excludes the part (per-service data ownership) that would have reversed ADR-0001/ADR-0012. `cmd/api` split three ways — `cmd/identity-api`, `cmd/course-api` (bundling `course`, `enrollment`, `progress` to preserve ADR-0012's same-transaction seat-limit lock), `cmd/analytics-api` — alongside the unchanged `cmd/worker`, for four deployable images total. See ADR-0023 for the full decision record, including the options considered and rejected (one binary per module, which would have broken the seat-limit transaction).

### If this turns out to be wrong

If a five-image split (splitting `enrollment` out of `course-api` too) turns out to be what's actually expected, that requires accepting a real architectural cost — the seat-limit lock becoming a network call or distributed transaction — not just another `cmd/` directory. That tradeoff isn't decided here and would need its own ADR superseding ADR-0023's grouping decision specifically, not a silent code change.

### Update 2026-11-26 — four images became eleven binaries

Superseded in part by the microservices split (ADR-0033 to ADR-0035): the "four deployable images" (three APIs plus `cmd/worker`) became eleven binaries in six services, each with its own `Dockerfile.<binary>`, and the shared `cmd/worker` no longer exists (ten binaries in five services since 2026-12-09, when ADR-0036 folded `publishing-worker` into `course-worker`). `course-api` still bundles `course`, `enrollment`, `progress` and `certificate` in one process for ADR-0012; the "shared database, shared transactions" framing of this entry now means one database with per-service schemas and roles, and shared transactions only within a service. *Update 2026-12-13 (ADR-0039): with the `orchestrator-worker` added (a sixth module, no database) there are eleven binaries in six modules again: five services plus the orchestrator.*

---

## DR-012 — Seed data created through the service layer, not a SQL script

**Category:** Interpretation · **Date:** 2026-10-26 · **Related:** `cmd/seed/main.go`, DR-004

### What differs

Feedback received was that `cmd/seed/main.go` — the `make seed` dev-dataset generator — "needs to be done" as a SQL script. What exists instead is a Go program that creates instructors, courses, students, and progress by calling the real `identity`/`course`/`enrollment`/`progress` service layer, not raw `INSERT` statements.

### Why this is logged as "proposed," not "accepted"

This wasn't received as a specific, detailed ask (unlike DR-009/DR-011) — it's a short note whose exact intent (and whether it's a hard requirement, a convention preference, or a misreading of what `cmd/seed` does) isn't yet confirmed. The case for the current approach: going through the service layer means every seeded row passes the same validation and transactional invariants a real request would (e.g., Argon2 password hashing, the enrollment seat-limit check), and the sentinel-admin idempotency check makes `make seed` safe to re-run — properties a hand-written `.sql` file would have to reimplement and keep in sync by hand as the schema evolves. It also means the seed script doubles as a lightweight end-to-end smoke test of the four core modules wired together. No technical gap in the current approach has been identified; this entry exists to flag the feedback rather than resolve it unilaterally, pending direct confirmation of what was meant.

### If this turns out to be wrong

If a plain SQL seed script is actually required (e.g., to match a company convention, or because the service-layer approach is unacceptable for some reason not yet stated), `cmd/seed/main.go` would be replaced by a `.sql` file (or a `golang-migrate`-style seed migration) populating the same dataset directly, accepting the loss of validation-by-construction and the idempotency behavior unless reimplemented separately.

### Update 2026-11-30 — where the seed tool lives now

The seed tool is `tools/seed` (`make seed`), not `cmd/seed/main.go`, and it no longer calls the service layer: it is an HTTP client of the running APIs, after `identity-admin` creates the first admin (see `tools/seed/README.md` and the DR-020 update). It still goes through validation and transactions, now those of the real HTTP routes. Accepted by the project owner at the final review (2026-12-01). No supervisor reply on the SQL-script question is recorded in this repository.

---

## DR-013 — Schema-per-service reverses DR-010's shared-schema position

**Category:** Interpretation · **Date:** 2026-11-03 · **Related:** DR-010, DR-011, ADR-0001, ADR-0012, ADR-0023, ADR-0024

### What differs

DR-010 logged this project's reasoned case against per-service data ownership, and recorded the supervisor's agreement with it ("she explicitly accepts the shared-database reasoning," per that entry's 2026-10-26 update). A later written review asked again, more specifically: "The direction is independent services that each own their code and their data... no foreign keys or joins across services." Asked directly, the supervisor confirmed and narrowed it: identity and analytics each get their own schema, course/enrollment/progress stay together (the seat-limit transaction case was accepted again), and it's "not one schema per table, it's one schema per service." Each service now has its own Postgres schema, with no foreign key crossing a schema boundary, implemented as ADR-0024.

### Why this is logged as "accepted," not treated as settling DR-010

This is a genuine reversal of DR-010's shared-*schema* position, not an extension of it the way DR-011 extended ADR-0022 — DR-010's own case (built from `docs/baseline/SmartCourse.md` and `docs/baseline/Execution Guidelines.md` directly) is **not retracted**: nothing in the original brief required this, and no new technical finding makes it necessary for correctness, performance, or anything the brief asks for. It's implemented because it was given as a direct, confirmed requirement, which is a different and sufficient reason on its own — matching the supervisor's stated direction for this engagement takes precedence over the team's own architectural preference here. DR-010's shared-*database* case (one Postgres instance, one set of credentials, transactions that can still span what are now schema boundaries) is unaffected and remains accepted; only the "one schema" half of DR-010 is reversed. The seat-limit transaction reasoning DR-010 led with is explicitly still intact — course, enrollment, and progress share one schema specifically so that guarantee never had to be touched.

### If this turns out to be wrong

If the schema split ever needs reversing (e.g., it turns out to add operational cost — migration-tooling surface, `search_path` misconfiguration risk — without a corresponding benefit the supervisor confirms she still wants), the fix is a new entry superseding this one and ADR-0024, collapsing back toward DR-010's original shared-schema position, not a silent revert.

### Update 2026-11-26 — the split extended to outbox tables and roles

ADR-0033 extended this entry's schema-per-service position: the `platform` schema is removed (each service owns its outbox, `processed_events` and `idempotency_keys` in its own schema), and each service connects with its own Postgres role (`svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`) so the schema boundary is enforced by the database. The `search_path` misconfiguration risk named above is addressed by per-service roles and one `search_path` per binary; `migrations/README.md` records the name-collision hazard that remains for a connection with a combined path.

---

## DR-014 — Search indexing and course-detail caching pulled forward into M2

**Category:** Addition · **Date:** 2026-11-05 · **Related:** DR-006, ADR-0021, ADR-0025

### What differs

RFC §21.1 maps "Week 2" to M2 (the publishing workflow) and scopes search indexing and caching to M3 ("Kafka events, background workers, analytics, observability"). M2's actual implementation includes a working `IndexSearch` activity (a real `course_search_index` upsert plus a live `GET /courses/search` endpoint) and a working `WarmCache` activity (a real version-scoped Redis cache, read through by `GET /courses/{id}`) — both nominally M3 scope, built as real, working pieces rather than left for later or stubbed out to match the RFC's §7.4 diagram literally.

### Why

The same reasoning DR-006 already established and ADR-0021 already acted on: the weekly/milestone breakdown is a review checkpoint, not a build order, and a design audit that finds a gap between the documented plan and what's actually buildable right now should close that gap rather than wait on a calendar date. Here, the alternative to building these for real was a workflow with two of its seven activities as literal no-ops (rejected directly — see ADR-0025's Option B) or silently dropped (leaves RFC §7.4's own diagram unfulfilled for no forcing reason, when `course_search_index`'s schema and `libs/cache`'s Redis client both already existed from M0/M1). Full reasoning and the real bugs found building this: ADR-0025.

### If this turns out to be wrong

If `internal/search` lands in M3 as its own module with its own schema and ranking strategy (the same way `core/analytics/analytics` was rebuilt rather than merely relocated when ADR-0024 landed), this entry's `IndexSearch` write path is superseded by that module's own relay-driven handler — not a reversal, an upgrade path already anticipated in ADR-0025's reversal trigger.

### Update 2026-12-18 (ADR-0040)

The search index is no longer a separate table written by the publish workflow: `course_versions.search_vector` is a generated column, searched on the live version only, so search is current the moment Promote commits. The outline cache is still written by the publish workflow (`RefreshCache`, after Promote, since 2026-12-28; `BuildOutline` before that).

---

## DR-015 — DR-008's "existing Asynq notification path" was inaccurate

**Category:** Correction · **Date:** 2026-11-06 · **Related:** DR-008, `core/identity/clients/email/email_interface.go`

### What was wrongly asserted

DR-008 (password reset and email verification) states both flows are "delivered by email through the existing Asynq notification path." No such path exists, today or at any point this register can verify: Asynq is not a dependency (absent from `go.mod`), and email delivery is `identity.LoggingEmailSender` — a stand-in that logs `"would send email verification email"` and sends nothing (its own doc comment: "the M0/M1 placeholder... until it does," swappable behind the `EmailSender` interface it's declared against). A baseline-compliance audit comparing claims across this project's own documentation against actual running code found the mismatch.

### Why this is logged

Not a deviation from the baseline, a correction to our own prior documentation, which asserted something false about implementation state. DR-008's underlying decision (add password reset/email verification, reusing the token-hashing pattern already built for refresh tokens) is unaffected and stands — only the "through the existing Asynq notification path" clause was wrong; it should have said "through `LoggingEmailSender`, a stand-in pending real delivery (Asynq, M3)." Left uncorrected, a reviewer reading DR-008 alone would believe background email delivery is built; it isn't.

### If this turns out to be wrong

Not applicable — this entry itself is the correction. DR-008 is not edited, per this register's own rule against editing an entry to reflect a reversal.

---

## DR-016 — `sync.RWMutex`: required by the tech stack, not used, not previously logged

**Category:** Interpretation · **Date:** 2026-11-06 · **Related:** RFC §21.0, ADR-0021

### What differs

`SmartCourse.md`'s Tech Stack section lists `sync.RWMutex` by name among the concurrency primitives "the implementation must demonstrate practical usage of" — the same list `sync.Mutex`, `sync/atomic`, `sync.WaitGroup`, and `context.Context` appear in, all of which are used in real production code. `sync.RWMutex` has zero uses anywhere in this codebase outside test files, confirmed by a baseline-compliance audit.

### Why

RFC §21.0 already states this plainly in its own status prose: "`sync.RWMutex` has no forced-fit use — the one candidate pattern RFC §10.3 names (a read-heavy/write-rare in-process config cache) doesn't exist as a real need yet, and adding one only to use the primitive would be exactly the anti-pattern ADR-0021 was written to avoid." That's a defensible reading of an ambiguous instruction — "demonstrate practical usage" read as "use it where a real need exists," not "manufacture one" — but it was never logged in this register the way every other baseline departure was, so a reviewer checking this register specifically for unmet tech-stack items wouldn't find it. Logged now for exactly that reason: the gap itself isn't new; its absence from this document was.

### Update (2026-11-26)

The statement above that `sync.RWMutex` has zero production uses was true when written and is no longer. It now guards read-heavy, write-rare shared state in three places: the producer in `libs/kafka` (`producer.go`), the process-wide observability settings in `libs/temporal` (`observability.go`) and the connected-client state of the Temporal worker (written in `publishing-worker`, `cmd/publishing-worker/wire.go`; since ADR-0036 in `course-worker`, `cmd/course-worker/temporal.go`). The original text is left as written.

### If this turns out to be wrong

If a genuine read-heavy/write-rare shared-state need emerges (the in-process config cache RFC §10.3 names is still the most likely candidate), this is superseded by a new entry recording where `sync.RWMutex` was added and why that specific case earned it. If the reviewer intends literal, forced demonstration of every named primitive regardless of organic need, this entry is superseded and one is added for its own sake, with that tradeoff stated plainly rather than hidden.

---

## DR-017 — `course_stats` and `daily_enrollments` were computed but unreadable

**Category:** Correction · **Date:** 2026-11-06 · **Related:** ADR-0024, DR-014, `core/analytics/analytics`

### What was wrongly asserted

RFC §21.0 and `core/analytics/analytics/README.md` both claimed analytics closed "5 of 10" SmartCourse.md FR-5 metrics, counting per-course completion rate, average time to complete, and new enrollments over time among them. `course_stats` and `daily_enrollments` were genuinely written by the relay's handlers (since ADR-0024) — but neither had a repository read method, a `Service` method, or an HTTP route. "Computed and stored" was reported as "live"; a baseline-compliance audit comparing the brief's metric list against what's actually reachable by a client found the three metrics above were not.

### Why this is logged, and what changed

Same category as DR-015: a correction to our own status claims, not a baseline deviation. Fixed in the same pass this was found, rather than left open: `Repository.GetCourseStats`/`ListDailyEnrollments`, `Service` wrappers, and two new routes (`GET /analytics/courses/{id}`, `GET /analytics/courses/{id}/daily-enrollments`) now give both tables a real read path, with integration and HTTP-level test coverage (`service_integration_test.go`, `analytics_http_test.go`). FR-5 is now honestly 7 of 10 — the remaining two ("Most Popular Courses," "Failed Events / Workflow Issues") are genuinely not built yet, not merely unexposed.

### If this turns out to be wrong

Not applicable — this closes a gap between documentation and reality rather than making a bet.

---

## DR-018 — search-indexer and cache-invalidator stay inside the publish workflow, not rehomed as Kafka consumers

**Category:** Interpretation · **Date:** 2026-11-06 · **Related:** RFC §6.5, ADR-0025, M3 planning

### What differs

RFC §6.5's consumer table lists `search-indexer` (subscribes `course.events`, upserts/removes `course_search_index`) and `cache-invalidator` (subscribes `course.events`, swaps the outline pointer, evicts stale keys) as standalone Kafka consumers, alongside `analytics-aggregator`, `notification-dispatcher`, and `audit-archiver`. Both pieces of functionality already exist — `IndexSearch` and `WarmCache`, activities inside `internal/workflows.PublishCourseWorkflow` (ADR-0025) — but as synchronous steps in the publish workflow, not as independent event-driven consumers reacting to a `CoursePublished` message on a topic.

### Why

As M3 (Kafka, the remaining consumers) was being scoped, rebuilding these two as literal Kafka consumers would be rework on something that already works correctly, and would weaken a property the current design deliberately has: `WarmCache` runs as the second-to-last activity in the workflow, before `PromoteAndPublish`, specifically so the cache is already warm the instant a course goes live (ADR-0025's own reasoning). Moving it behind a Kafka hop reintroduces exactly the staleness window — a published course briefly uncached — the current design avoids by construction. The same logic applies to `IndexSearch`. Both stay where they are; M3's Kafka-migration effort goes to the two consumers that are genuinely unbuilt — `notification-dispatcher` and `audit-archiver` — plus cutting `analytics-aggregator` (and the relay's other existing in-process handlers) over to real Kafka consumption per ADR-0021's already-committed migration path.

### Status (2026-11-26)

Restored to the register: this entry was written on 2026-11-06 and was missing from the file. Still in force. `IndexSearch` and `WarmCache` remain activities of the publish workflow (Week 3 plan decision D8).

### If this turns out to be wrong

If a real need emerges for `course.events` to be consumed by something other than the publish workflow itself (e.g. a downstream system this project doesn't yet know about), `IndexSearch`/`WarmCache` are rebuilt as Kafka consumers at that point — this entry is superseded, not the workflow's existing activities broken apart speculatively now.

### Update 2026-12-18 (ADR-0040)

There is no search-indexer step any more (the search vector is generated in the row); the outline cache write stays inside the publish workflow.

---

## DR-019 — Observability stays M4, Week 3's literal ask notwithstanding

**Category:** Interpretation · **Date:** 2026-11-06 · **Status:** Superseded by ADR-0032 (2026-11-26) · **Related:** DR-006, RFC §21, ADR-0032

### What differs

The Execution Guidelines' Week 3 scope lists "Observability setup (logs, tracing, metrics)" alongside Kafka integration and background workers. RFC §21 scopes OpenTelemetry, Prometheus, Grafana, and Jaeger entirely to M4, after events (M3). M3 work proceeds without pulling tracing/metrics forward.

### Why

Same precedent as DR-006: the weekly plan is a review cadence, not a hard technical gate on build order, and this project's actual delivery plan has never matched it week-for-week — Week 1 already included the full schema and enrollment, Week 2 already pulled search/caching forward from M3 (DR-014). Structured JSON logging (`internal/platform/logging`) has existed since M0 and already satisfies "logs" in Week 3's literal list; full distributed tracing through the Kafka event envelope is a materially larger piece of work than "basic... tracing" suggests, and RFC §6.4's event envelope already reserves `trace_id`/`span_id` fields for exactly this, so nothing about doing it in M4 instead requires a schema change later. Logged explicitly, rather than silently deferred, so a reviewer checking Week 3's checklist against this register finds the reasoning rather than an unexplained gap.

### Superseded

The condition below came true: the Week 3 plan (decision D1) put observability in Week 3, and ADR-0032 records the decision (OpenTelemetry tracing across the Kafka envelope, Prometheus, Grafana, Jaeger). The text above is the original entry and is left as written. Restored to the register on 2026-11-26; it was missing from the file.

### If this turns out to be wrong

If the reviewer intends Week 3's observability line as a hard requirement rather than a checkpoint goal, this entry is superseded and a thin tracing slice (trace context propagation through the new Kafka consumers specifically, not the full M4 stack) is pulled forward instead.

---

---

## DR-020 — One Go module per service and per shared library, beyond the baseline's "clear module/service separation"

**Category:** Interpretation · **Date:** 2026-11-17 · **Related:** DR-009, DR-011, DR-013, ADR-0001, ADR-0022, ADR-0023, ADR-0024, ADR-0026

### What the baseline says, and what we did

The baseline asks for structure and separation only in general terms: `docs/baseline/Execution Guidelines.md` §3 — "Organized project structure", "Clear module/service separation"; `docs/baseline/SmartCourse.md` §6 — "Clear separation of responsibilities between components"; and, as an expected outcome, "High-quality architecture and maintainability". It does not say how services are packaged, whether the repository is one Go module or many, or where shared code lives.

The Week 2 review of PR #11 read that separation more strictly: the services were independently deployable and owned their own schemas (ADR-0022/0023/0024), but every binary still built every module through one shared composition root and one `go.mod`. It asked for each service in its own folder with its own `go.mod`, shared code in `libs/common`, and each service wired in its own `main.go`. This is implemented as ADR-0026.

Two parts go **beyond** what the review literally named, and are logged here so they are not mistaken for something the review or the baseline required:

1. **Shared code is split into one module per package** (13 library modules plus `libs/testenv`), not the single `libs/common` module named in the review. The reason is an expectation on the project side that on a real project different people will own different modules. With one team today this is mostly overhead (19 `go.mod` files for roughly 1,800 lines of shared code); ADR-0026 states the cost and the fallback (three grouped modules, or one `libs/common`).
2. **Domain packages are exported, not under `internal/`**, because the worker and the seed tool must import them. Boundaries between services are enforced by the module graph and two CI guards rather than by Go's `internal/` rule.

### Why this is logged as "accepted," not treated as a requirement of the brief

Like DR-013, this is adopted because it was given as a direct requirement after review, not because the baseline needs it — nothing in the brief requires separate `go.mod` files, and DR-010's engineering case for a single shared codebase and database is not retracted. What the baseline does reward ("clarity of architecture", "code quality and structure", Execution Guidelines §7) is served by the change: each binary now links only what it runs (`identity-api`: 388 packages and no Temporal SDK, from 589 and 61), and the boundary between services is enforced by the compiler.

**Not yet confirmed with the supervisor:** that one module per library package is acceptable in place of `libs/common`, and that the worker importing the `course` and `analytics` handler packages is acceptable until M3's per-consumer event delivery removes the need.

### If this turns out to be wrong

If the per-package library split proves to be overhead without a second owner, collapse to three grouped modules (`core`, `web`, `data`) or one `libs/common` — the layout allows it and ADR-0026's reversal trigger says when. If the module split as a whole is rejected, ADR-0026 is superseded by a new record; the per-service wiring change that came first (no shared `bootstrap`) stands on its own.

### Update 2026-11-26 — module counts and the worker's imports

The counts in this entry are historical (13 library modules, 19 `go.mod` files, `identity-api` at 388 packages). The repository now has 31 Go modules: five services, 23 libraries (`libs/*`, including `libs/eventbus` and `libs/runtime`), `test/e2e`, `tools/seed` and `tools/guardcheck`. The "not yet confirmed" point about the worker importing the `course` and `analytics` handler packages is moot: `services/worker` was deleted, and no service imports another service (ADR-0033; `scripts/check-module-graph.sh` enforces it). The seed tool now drives the HTTP APIs and requires no service module.

---

## DR-021 — The analytics metric count is nine, not ten

**Category:** Correction · **Date:** 2026-11-17 · **Related:** DR-017, `docs/baseline/SmartCourse.md` FR-5

### What was wrongly asserted

The PRD (FR-5 and its traceability row), RFC §21.0 and §A, `core/analytics/analytics/README.md` and `core/README.md` all described SmartCourse.md FR-5 as "ten metrics" and reported progress as "7 of 10". The baseline names **nine** metrics (total students, total instructors, total courses published, new enrollments over time, course completion rate, average time to complete, most popular courses, average courses per student, failed events / workflow issues) followed by an empty tenth bullet. The PRD's own enumeration and RFC §9.1's table both list nine; only the prose count said ten. DR-017's earlier "5 of 10" carried the same miscount and is left as written, since entries are never edited.

### Why this is logged, and what changed

Same category as DR-015 and DR-017: a correction to our own status claims, not a baseline deviation. The count is now "nine" in the documents above, and progress was **7 of 9** on 2026-11-17 (8 of 9 after Week 3, see DR-024). Verified against the code on 2026-11-17: total students, total instructors, total courses published and average courses per student are in `platform_snapshot`; completion rate and average completion time are in `course_stats`; new enrollments over time are in `daily_enrollments`. **Most popular courses** and **failed events / workflow issues** are not implemented.

### If this turns out to be wrong

If the brief's empty tenth bullet was meant to carry a metric, the right fix is to ask the reviewer what it was and log the answer here as a new entry.

---

## DR-022 — Limits and behaviours chosen during the bug-fix pass, confirmed

**Category:** Clarification · **Date:** 2026-11-18 · **Related:** `docs/plans/module-split-findings.md` (F-17, F-18, F-02, F-26, F-29, F-33, F-36)

### What was chosen

The 38-defect fix pass (module-split-findings.md) left several values and behaviours that the requirements documents do not specify. The people who wrote the fixes chose them; the project owner reviewed them on 2026-11-18 and accepted them. They are recorded here so a later reader knows they are decisions, not accidents, and where to change them.

| Area | Choice |
|---|---|
| Input bounds (F-17) | `enrollment_limit` 1,000,000; `position` 100,000; `duration_s` 86,400; category 100 chars; tag 50 chars; `asset_key` 500 chars; lesson content depth 32; lesson content 65,536 bytes |
| Login limits (F-15) | Failures only: 5 per minute per account+IP, 20 per minute per account |
| Route limits (F-15) | 5 per minute: register, password-reset request, verification resend. 20: login. 30: password-reset confirm, verification confirm. 60: refresh, logout |
| HTTP hardening (F-29) | `MAX_BODY_BYTES` 1 MiB; read timeout 15 s, write timeout 30 s, idle timeout 120 s; all overridable by environment variable |
| Argon2 (F-26) | Defaults 64 MiB, 3 iterations, parallelism 2; values outside the validated range stop the service starting |
| Analytics (F-18) | Any authenticated user reads platform totals; a student reads per-course stats only for a course they are actively or completed-enrolled in, and a withdrawn student gets 404; instructors may read any course (ownership not enforced, see the assessment) | **Superseded in Week 3 for instructors by DR-024:** an instructor now reads only the courses they own.
| Admin-only reads after a Redis flush (E10, 2026-11-25; **Proposed** on 2026-11-25; accepted by the project owner at the final review 2026-12-01) | The admin failed-event API and `GET /analytics/issues` cannot read identity's tables (ADR-0022 to 0024), so a missing token-version key in Redis fails closed there (401 `token_stale`) instead of reading as version 1. After a flush an admin is locked out of those two surfaces until identity's re-seeder (15 s tick, versions above 1; it now runs in `identity-worker`) or a login, refresh or identity `/me` or admin call rewrites the key. The instructor routes in course-api keep "miss means version 1" (F-38) so a flush does not lock out instructors. Decision rationale in `libs/auth/README.md`. *Update 2026-11-26: the "worker admin API" is now `audit-api` (ADR-0034), with the same fail-closed rule.* |
| Admin role (F-33) | An admin may demote themselves when another active admin exists; otherwise 409 `last_admin` |
| Ownership (F-36) | A non-owner of an existing course gets 404 `not_found`, identical to an unknown id (an API contract change from 403 `not_owner`) |

### Why this is logged

None of these contradict the baseline; they fill gaps in it. They are numbers and edge-case behaviours a reviewer may reasonably want different.

### If this turns out to be wrong

Each value is a constant or an environment variable in the file named in the findings register. Changing one is a one-line edit plus the test that pins it.

### Update 2026-12-18 (ADR-0042)

The Redis-flush row above no longer applies: there is no token-version check. After a flush of the auth Redis every authenticated request answers 401 until the client refreshes, which rewrites the entries; nobody is over-permitted. The route limits stand, and the limits live in the queues Redis (ADR-0045).

---

## DR-023 — `Idempotency-Key` scope and replay semantics

**Category:** Clarification · **Date:** 2026-11-18 · **Related:** RFC §8.1 step 2, §15.1, §15.2; `libs/idempotency`; Week 3 plan Phase 1

### What was chosen

RFC §15.1 says the header is "honoured on all non-idempotent writes" and §8.1 says a completed request's stored response is replayed. It does not say which routes, which responses are stored, or what a conflicting retry gets. The implementation chose:

| Area | Choice |
|---|---|
| Routes | The `POST` routes in course-api: create course, add module, add lesson, publish, archive, `POST /assets/upload-url`, and `POST /enrollments`. `PATCH`, `PUT` and `DELETE` are idempotent by construction and are not wrapped. Identity routes are not wrapped: `register` and `login` have no authenticated user to scope a key to, and the authenticated identity writes are `PATCH` |
| Stored responses | Only 2xx responses with a JSON body up to 1 MiB. A 4xx, a 5xx, a panic or a larger response releases the key, so the retry runs again as it would without a key |
| Same key, different request | 422 `idempotency_key_reused` (the RFC's "rejected as a client error"). The comparison covers method, path, query and body |
| Retry while the first request runs | 409 `idempotency_request_in_progress` with `Retry-After: 1` |
| Replay | Stored status and body, with `Idempotent-Replayed: true`. The body is kept byte-for-byte (`response_raw`, migration `course/000009`, 2026-11-26), so a replay is identical to the first response; the original text of this row said JSONB |
| Scope and lifetime | Per authenticated user and route pattern; 24 hours (RFC §15.2). An `in_progress` row older than 3 minutes is treated as abandoned and can be claimed |
| Cleanup | `PruneExpired` exists; the scheduled job that calls it belongs to the worker wiring (Phase 5) and is not scheduled yet. *Update 2026-11-26: it is scheduled hourly by `course-worker`, over `course.idempotency_keys` (the table moved from `platform` to the `course` schema, ADR-0033).* |

### Why this is logged

The RFC names the header but not these edges. A reviewer may want 4xx responses stored too (the Stripe convention), or the identity routes covered.

### If this turns out to be wrong

Storing 4xx responses is a change to one predicate in `libs/idempotency` (`storable`). Wrapping more routes is passing the middleware to `RegisterRoutes`.

---

## DR-024 — Analytics ownership and the metric count after Week 3

**Category:** Clarification · **Date:** 2026-11-19 · **Related:** DR-017, DR-021, DR-022 (F-18), RFC §9, `core/analytics/analytics/README.md`

### What was chosen

| Area | Choice |
|---|---|
| Per-course ownership | An instructor reads per-course analytics only for courses they own, using `instructor_id` from `course.course_published` (admins read any course; students keep the DR-022 enrollment rule). Any other caller gets 404, identical to an unknown course (F-36). This replaces the earlier "instructors may read any course" rule |
| Courses published before the migration | `course_mirror.instructor_id` is nullable and analytics cannot read the course schema (ADR-0024), so there is no backfill. Such a course is readable by admins only until its next `course_published` event fills the owner. An event without `instructor_id` never erases a recorded owner |
| Behaviour change | An instructor asking about a course analytics has not seen now gets 404 instead of zeros |
| Most Popular Courses | `GET /analytics/popular-courses`: ranks published courses by active plus completed enrollments, served from a Redis sorted set that the reconciler rebuilds, falling back to Postgres when Redis is absent, down, slow or empty. Any authenticated user may read it; it returns course ids and counts only (no title, because the mirror holds none). Archived courses stay in the ranking, because `course_mirror.published` is never cleared |
| Reconciliation | `analytics.NewReconciler(db, rdb).Run` recomputes the platform snapshot, every course's stats and the daily buckets from the mirrors; `analytics-worker` runs it every 60 s (it was the shared worker when this was written). `daily_enrollments` is now rebuilt by it as well as counted on events |
| Metric count | 8 of the 9 FR-5 metrics were live when this was written. The ninth, Failed Events / Workflow Issues, had an admin-only route that answered 503 until a source was attached. **Superseded by DR-026: 9 of 9 now have a source** |

### Why this is logged

The baseline names the metrics but not who may see per-course figures, and the owner cannot be backfilled across a schema boundary. A reviewer may prefer a one-off republish to fill owners sooner, or a different fallback for ownerless rows.

### If this turns out to be wrong

The ownership rule is one predicate in the service; a republish of existing courses fills the owner column.

### Update 2026-12-18 (ADR-0044)

Most Popular Courses is counted on read from analytics' mirrors (live courses by enrollments not withdrawn), cached 10 seconds with the other figures; there is no sorted set and no reconciler. Course figures are for the course's owner or an admin; students no longer read them.

---

## DR-025 — Certificates and notification design choices

**Category:** Clarification · **Date:** 2026-11-19 · **Related:** RFC §8.3, §8.4, ADR-0014, DR-008, DR-015, `core/course/services/certificate/README.md`, `core/notification/README.md` (was `services/worker/notification/README.md` when written)

### What was chosen

| Area | Choice |
|---|---|
| Certificate table | The `certificates` table already existed (migration 000003) and was unused; migration 000007 alters it: adds `student_id`, `course_id` and a nullable `course_version_id`, a CHECK on the verification code format, two indexes, and backfills the ids from enrollments. The RFC's column list had none of these; they make "my certificates" and the owner check single indexed reads |
| Issuing | One certificate per enrollment (`UNIQUE(enrollment_id)`, `ON CONFLICT DO NOTHING`), idempotent under duplicate and concurrent delivery. The student's name comes from `instructor_mirror`; if it is not mirrored yet the handler errors so the consumer retries rather than issuing a nameless certificate (a relay handler when written; since ADR-0033 the `certificate-issuer` Kafka consumer in `course-worker`) |
| Revocation | None. An issued certificate survives a completed enrollment returning to `active` (RFC §8.3/§8.4). Today nothing moves `completed` back to `active` |
| Unknown or withdrawn enrollment | The completion event is acknowledged with a logged warning, because a retry cannot help and an error would only cycle the record until the consumer's retries give up. This is a stopgap until the dead-letter store parks such events (the store now exists, ADR-0031 and ADR-0034; whether this handler should error instead is not re-decided here) |
| Public verification | `GET /certificates/verify/{code}` is unauthenticated, rate-limited (30 per minute per IP), and returns only course title, student name and issue date. A malformed code is a 400 with no database read |
| Notification enqueue | Notification handlers only write delivery rows; they do not enqueue. (Written for the in-process relay; the reasoning holds for the Kafka consumer in `notification-worker`, which commits the handler transaction before the offset.) The relay commits a handler's transaction after the handler returns and has no after-commit hook, so an enqueue inside a handler could fire for a rolled-back transaction. A sweeper (`EnqueuePending`) is the single enqueue path and also repairs a crash between commit and enqueue. A row can be enqueued twice; the delivery claim makes that harmless |
| Duplicate sends | A small duplicate-send window remains by design: the send succeeded but marking it sent failed, a send outlived its lease, or the connection dropped after DATA. It is documented, not denied |
| Mail provider | A local SMTP sink (Mailpit) only. No real mail provider is integrated (DR-008, DR-015, plan section 9) |

### Why this is logged

None of these are specified by the baseline. They are choices a reviewer may reasonably want different, especially the certificate columns and the sweeper-only enqueue path.

### If this turns out to be wrong

Each choice is local: the certificate columns are one migration, the enqueue path is one package, and the unknown-enrollment behaviour is a branch in `IssueForCompletion`.

---

## DR-026 — Workflow Issues source and the three event-catalogue gaps

**Category:** Clarification · **Date:** 2026-11-24 · **Related:** DR-024, DR-025, RFC §4.6, §6.5, §7.4, §9, ADR-0024, ADR-0030, ADR-0031, `libs/events/README.md`, `core/analytics/analytics/README.md`

### What was chosen

| Area | Choice |
|---|---|
| Missing events | The E2E run found that RFC §6.5's `LessonCompleted`, `CertificateIssued` and `CoursePublishFailed` were never emitted. They are now: `progress.lesson_completed` (once per lesson completion, not on an idempotent repeat), `progress.certificate_issued` (in the transaction that inserts the certificate, on the inserting path only) and `course.publish_failed` (in the transaction that moves a version to `publish_failed`, from the workflow's failure step and from the stale-publish reconciler, once per failure). Schemas are BACKWARD-compatible additions; the catalogue is 11 events and 15 registry subjects. `CourseCreated`, `CourseVersionCreated` and `CoursePublishRequested` remain unemitted: the RFC's consumer table gives them no consumer |
| What "Workflow Issues" counts | The number of course publishes that ended in `publish_failed`, from `course.publish_failed` events, shown as `workflow_issues.failed` and `by_workflow` (`PublishCourseWorkflow`) on `GET /analytics/issues`. It is a cumulative count of failures, not of versions currently failing: a version that failed twice counts twice and one that later published still counts. It is not a count of failed Temporal workflows of any other type (publishing is the only workflow) |
| Where the count lives | `analytics.publish_failures` (one row per event, keyed by event id) and `analytics.workflow_issue_stats` (the count), migration 000004. The handler recomputes the count under a row lock and the 60 s reconciler recomputes it from the mirror. Analytics still reads no other schema (ADR-0024) |
| Metric count | **9 of the 9 FR-5 metrics have a source.** The failed-events half still needs MongoDB: without it the route answers 503, as before. `workflow_issues` is now always an object, never null |
| Notifications | A certificate-issued mail to the student and a publish-failed mail to the instructor (the RFC's §4.6 table asks for both). The certificate's verification code is in neither the event nor the mail |
| Audit log | The RFC's §4.6 table says `CoursePublishFailed` and `CertificateIssued` are "archive + audit". Both are archived (the archiver subscribes to every catalogue type); neither is in the archiver's `audit_log` list yet, which is unchanged here |

### Not backfilled, and what that means

- **Outbox rows written before this change** are not rewritten. Nothing emitted `lesson_completed`, `certificate_issued` or `publish_failed` before, so there is nothing to replay: only new events exist. Certificates issued before this change have no `certificate_issued` event and their students were not mailed; lessons completed earlier have no `lesson_completed` event.
- **Publish failures that happened before this change are not counted** in Workflow Issues, and their instructors were not mailed. The only record is `course_versions.publish_error` in the course schema, which analytics may not read. The metric starts at zero and so understates history; it is a count since the event existed.
- **In-flight publish workflows at deploy time** were scheduled with the two-argument `MarkPublishFailed`; the activity now takes the failed activity's name as a third argument. Whether a workflow already past `ValidateMetadata` fails cleanly on that mismatch was not tested; drain or let publishes finish before deploying.

### Why this is logged

The baseline names the metric but not its source, and the RFC lists events the code did not emit. A reviewer may want the count to mean open failures rather than total failures, or an `audit_log` entry for both new events.

### If this turns out to be wrong

The count's definition is one query in `analytics/workflow_issues.go`; the event was one `outbox.Write` in each producer (now a workflow step, RFC §6.2); the migration has a tested down path that drops both tables.

### Update 2026-12-18 (ADR-0040)

`publish_failures` and `workflow_issue_stats` are replaced by `analytics.workflow_failures` (one row per failed workflow with its step and reason, keyed by event id); the issues figure is counted on read. Without MongoDB the failed-event part answers null and the workflow failures still answer.

---

## DR-027 — Publishing does not initialise analytics; the analytics consumer creates the row

**Category:** Correction · **Date:** 2026-11-30 · **Related:** PRD UC-1 and FR-2, RFC §7.4, ADR-0025, ADR-0035, ADR-0036

### What differs

The PRD says publishing "initializes analytics" (UC-1, FR-2). The original workflow design had a seventh activity, `InitAnalytics`, that created the `course_stats` row. It was not built as a workflow step (RFC §7.4, ADR-0025 and ADR-0035 record this): the publish workflow (a separate service under ADR-0035, part of `course` since ADR-0036) does not touch analytics tables. The analytics service creates the `course_stats` row when it consumes `course.course_published`.

### Why

Per-service ownership (ADR-0033): `course_stats` belongs to analytics, which is fed by events only. The outcome the PRD wants (the stats row exists once a course is published) is delivered, by a consumer instead of a workflow step. E2E E01 asserts the `course_stats` row after a publish.

### If this turns out to be wrong

If publish must not complete before analytics is ready, a workflow step that waits for the consumer's effect would be needed; it would reintroduce a cross-service wait that ADR-0033 avoided.

### Update 2026-12-18 (ADR-0044)

There is no `course_stats` row to create: a course's figures are counted on read from the mirrors once `course.course_published` has filled `course_mirror`. The outcome the PRD asks for (a published course has analytics) holds as before.

---

## DR-028 — The instructor roster endpoint is not built

**Category:** Correction · **Date:** 2026-11-30 · **Status:** Proposed, then rejected as not needed by the project owner at the final review (2026-12-01); not built, by decision · **Related:** PRD §3 (Instructor actor), RFC §21.0

### What differs

The PRD lists "views their course roster and stats" among what an instructor does. Course stats exist (`GET /analytics/...`, per-instructor ownership, S-07 accepted limitation). A roster, the list of students enrolled in an instructor's course, has no endpoint: RFC §21.0 lists it as not built.

### Why

No baseline requirement names a roster; it came from our own PRD wording and was not scheduled. The enrollment data to build it exists (`course.enrollments`).

### Decision (2026-12-01)

Rejected as not needed: the brief does not ask for it, and instructors get per-course statistics, which is what the analytics requirement asks for. The route is not built and no work is scheduled.

### If this turns out to be wrong

If reviewers read the actor description as a requirement, a read-only `GET /courses/{id}/enrollments` for the owning instructor (and admin) is a small addition on the course service; it needs an authorisation test like the other instructor-owned routes.

### Update 2026-12-18: built in the redesign

`GET /courses/{id}/students` (owner only, paged) lists the course's active students, so the instructor can choose whom to remove (`DELETE /courses/{id}/students/{studentId}`). The S-07 limitation mentioned above is closed (ADR-0042): a suspended instructor is refused on the next request.

---

## DR-029 — A published course cannot be edited and republished through the API

**Category:** Correction · **Date:** 2026-11-30 · **Related:** PRD UC-2 and FR-2, RFC §7 and §21.0, ADR-0010

### What differs

PRD UC-2 describes an instructor editing a live course and republishing it, with blue-green promotion keeping students undisturbed. The mechanism is built and tested: immutable versions, promotion under a row lock, readers never see a half-published version (ADR-0010; publish adversarial tests; E12). What is missing is the entry point: promotion clears the course's draft version, and no API route creates a second draft, so editing a published course answers 409 `no_draft` (`errNoDraft`, `core/course/services/course/service.go`).

### Why

The first delivery covered the publish path (draft to ready, failure leaves nothing live) and the promotion mechanics. A "start a new draft from the live version" operation (copy modules and lessons, keeping `lesson_key` stable per ADR-0011) was not scheduled.

### If this turns out to be wrong

If UC-2 must be demonstrable end to end, the missing piece is one operation that copies the live version into a new draft, plus its tests (progress is keyed by `lesson_key`, so existing progress survives). Until then UC-2 is "mechanism built and tested, no API entry point".

### Update (2026-12-01): the entry point is built

The supervisor's Week 3 review asked for this gap to close. `POST /courses/{id}/draft` (`Service.CreateDraft`, instructor and owner only) now creates the next draft of a published course: it copies the live version's metadata, modules and lessons with the same `module_key` and `lesson_key`, leaves the live version untouched, and answers `201` with the new draft. It refuses with `409 draft_exists` (a draft already exists), `409 not_published` (no live version) or `409 course_archived`; a non-owner and an unknown id both get `404`. It writes no outbox event. The original reasoning above is kept as written. Proof: `core/course/services/course/new_draft_integration_test.go` (copy and key stability, the live version unchanged for readers, publish of the copy, refusals, ownership, 12 concurrent calls making one draft, HTTP). Not run: the end-to-end suite, whose scenario E12 still creates its second draft through SQL. *(Update 2026-12-18: E12 now creates its second draft through `POST /courses/{id}/draft` and retitles it with `PATCH /courses/{id}/draft`.)*


---

## DR-030 — Enrollment history is kept for every course that is not deleted

**Category:** Interpretation · **Date:** 2026-12-17 · **Related:** PRD FR-1, the schema redesign of 2026-12-15 (hosted schema, system and sequence documents)

### What differs

PRD FR-1 says "Enrollment history is retained, including past withdrawals." The redesign keeps that history for every live and archived course: withdrawn and completed enrollments, with their progress, stay in the course schema. It adds one exception the PRD does not mention: when the owning instructor deletes a course, its enrollments and progress are deleted with it, and analytics removes its copies of that course's data. Certificates are the one record that survives, because they hold their own copy of the student's name and the course title and have no foreign keys.

### Why

Deleting a course is a deliberate, owner-only action that the redesign adds (archive remains the reversible option). Keeping enrollments for a course that no longer exists would keep rows nothing can read, which the examiner review of 2026-12-15 asked the design to avoid. FR-1 is read as applying to courses that exist; the certificate keeps the one fact a student needs after a delete.

### If this turns out to be wrong

If enrollment history must outlive a deleted course, the delete would keep the enrollment and progress rows (with the course row reduced to a tombstone) instead of removing them, and analytics would keep its copies. The schema allows that without new tables.

---

## DR-031 — Category deletes are not audited

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Resolved by the project owner (2026-12-18): option A, built · **Related:** PRD A10, ADR-0047, RFC §5.4

### What differs

The public API design listed category deletes among what `GET /admin/audit-log` shows. They are not audited: deleting a category (`DELETE /admin/categories/{id}`) is a plain transaction with no event, the audit log is fed only by events, and only the orchestrator publishes events.

### Why

Category changes were designed as direct transactions (sequence doc, flow 9), and adding an event would need a workflow.

### If this turns out to be wrong

Either a small workflow for category delete that publishes `course.category_deleted` (audited like the other admin actions), or drop category deletes from the audit list.

### Owner decision (2026-12-18)

Option A. Deleting a category is now a workflow like the other admin actions: `DELETE /admin/categories/{id}` runs `DeleteCategoryWorkflow` in the orchestrator, whose deciding step in course-api re-reads the admin's entry, moves the category's courses to Misc, deletes the category and describes `course.category_deleted` (the category id; the admin is the envelope's `actor_id`). The audit log records it. *(Changed 2026-12-28, ADR-0048: the delete answers 202 `deleting` at once with `Location: GET /admin/categories/{id}`; 404 and 409 `fallback_category` answer at once, and a `not_authorized` refusal is `last_request` on the status read.)* The entry above describes the build before this decision.


---

## DR-032 — Analytics copies can be wrong for up to 12 hours

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Accepted by the project owner (2026-12-17) · **Related:** baseline "Data inconsistency across course, enrollment, and analytics systems", ADR-0043, ADR-0044, RFC §9.2

### What differs

The baseline names dashboards disagreeing with platform state as a core problem. Figures are counted on read from analytics' own copies and follow events within seconds, but a copy that missed or misapplied an event is found only by the stats check at 07:00 and 19:00 Asia/Karachi, and repaired only when it differs at both checks of a run. Until then the dashboard can be wrong for up to 12 hours. The earlier design repaired drift every 60 seconds.

### Why

The reconcilers recomputed stored totals that no longer exist (ADR-0044); the remaining check reads every owner over internal APIs, which the owner chose to run twice a day instead of every 15 minutes (2026-12-17). Consumers are idempotent and ordered by `event_seq`, so a difference is a bug or an outage, not normal operation.

### If this turns out to be wrong

Shorten the schedule of `stats-check` (one cron expression in `orchestrator-worker`); the workflow does not change.

---

## DR-033 — User copies are compared by totals only

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Accepted as designed (sequence doc, flow 21); logged · **Related:** ADR-0043

### What differs

The 07:00 stats check compares the user copies (`analytics.user_mirror`, `course.user_directory`, `notification.recipients`) with identity by count only. A lost name or email change, or an extra row in a copy, keeps the totals equal and is not found; rows a copy has that identity lacks are never deleted. When the totals differ at both checks, identity re-sends every user.

### Why

Comparing every user's content on every run would read every user twice a day from four services; counts are cheap and catch lost activations and status changes, the case that matters most.

### If this turns out to be wrong

Compare a per-page hash of (id, role, status, name) instead of a count, like the course compare does row by row.

### Update (2026-12-20, pre-merge review of PR #69)

Done for the course and notification copies. The 07:00 check now compares `course.user_directory` and `notification.recipients` with identity row by row: each page of 1,000 non-pending identity users is compared, in its own child workflow, against the copies' rows in the same id range, by salted digests (8 bytes of SHA-256 salted with the run's workflow id; the directory digest covers the name, the recipient digest email, name and status; a deleted user's directory row by presence only). After the 5-minute recheck only the users that still differ are re-sent; more than 5,000 (`MaxUserRepairs`) re-sends every user. A copy row with no identity user is logged with an alert, not deleted. A re-sent deleted user carries no email or name. Analytics' `user_mirror` is still compared by counts per role and status. No email or name enters Temporal history; the digests are pseudonymous.

### Owner decision (2026-12-22)

The project owner accepted the stats-check choices above:

- A copy row with no identity user is logged with an alert. It is not deleted.
- The salted digests stay in Temporal history. The payload codec encrypts them, and the namespace keeps history 7 days.

---

## DR-034 — Audit and event history are kept 120 and 90 days

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Accepted by the project owner (2026-12-15) · **Related:** PRD A10, ADR-0047, RFC §5.4, §16

### What differs

PRD A10 makes audit and event history a product requirement queried by admins, with no period. The audit log is kept 120 days and the event archive 90 days (TTL indexes); a replay of an event older than 89 days is refused. Audit entries keep no email or name.

### Why

Both stores held personal data indefinitely, and a replay older than the consumers' 90-day tombstones could recreate deleted rows.

### If this turns out to be wrong

Raise `AuditRetention` and `EventRetention` in `libs/mongostore`; the replay limit must stay below the consumers' tombstone age.

---

## DR-035 — Certificate verification shows a suspended or deleted user's name

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Accepted by the project owner (2026-12-18) · **Related:** PRD UC-4, RFC §8.4, §16.1

### What differs

`GET /certificates/verify/{code}` is public and keeps showing the student's name after the student is suspended or deleted, because the certificate is a permanent copy and `course.user_directory` keeps the name.

### Why

A certificate that cannot show its holder cannot be verified (RFC §16.1).

### If this turns out to be wrong

Hide the name, or refuse verification, for a user whose status is not active; the certificate row would need the status or a lookup.

### Owner decision (2026-12-18)

Accepted. A certificate is a historical record and is never voided; showing the holder's name after a suspension or deletion is intended.


---

## DR-036 — An instructor demoted while active keeps live courses

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Resolved by the project owner (2026-12-18): demotion archives, re-promotion unarchives; built · **Related:** ADR-0040, the sequence doc's role-change flow

### What differs

Suspending or deleting an instructor archives their live courses. An instructor demoted to student or admin while active keeps their live courses, and nobody can archive them, because the deciding steps of archive and delete refuse a caller who is not an instructor.

### Why

The design covers only suspended and deleted. The refusal is also at the route: `POST /courses/{id}/archive` and `DELETE /courses/{id}` sit behind `RequireRole("instructor")` (`core/course/controllers/v1/course/routes.go`), so a demoted user's request never reaches the deciding step.

### If this turns out to be wrong

Archive the courses as the system when the previous role is instructor and the new one is not, as suspension does.

### Owner decision (2026-12-18)

Option (b), built. When an active instructor's role changes to student or admin, the system archives their live courses through the normal archive flow (students withdrawn with reason `archived`), as a suspension does, and marks those courses `archive_cause = demoted` (`migrations/course/000002_archive_cause`). If the user becomes an active instructor again, only the courses archived by the demotion are unarchived; withdrawn students stay withdrawn. Courses the instructor archived, or that a suspension or deletion archived, stay archived. Changes are applied in event order. Admins cannot archive a course: archive is the owner's action in the design. This departs from the sequence doc's flow 15, which archives only on suspension or deletion. The entry above describes the build before this decision.



### Update (2026-12-19): an hour of retries, then park for an admin

Owner decision. The course side of a role change (a suspension's, deletion's or demotion's archives, and a re-promotion's unarchive) no longer retries a held course without end, and no longer just fails: each waiting step tries 60 times, one a minute; a course still held after that hour parks the course side. The orchestrator worker writes a `failed_events` record (consumer `workflow:RoleChangeCourseStepsWorkflow`, the workflow input as payload) and an `audit_log` entry (`course_steps_parked`, actor `system`, resource the user), and the run ends without failing. An admin replays the record (`POST /api/v1/admin/failed-events/{event_id}/replay`): audit-api starts the course side again (`role-change-courses-<user>`) with the stored input, then marks the record; while a run is still open under that id nothing starts (`409 replay_workflow_running`). A replay of an older change stops at its first step (`course.role_change_seqs`), so it never undoes a newer one. Until the replay, a held course stays live (archive side) or archived (unarchive side). This goes beyond the design (which has no replay of workflows and no Temporal client in audit-api): audit-api now links the Temporal SDK and needs `TEMPORAL_PAYLOAD_KEY`. Code: `core/orchestrator/workflows/identity/park.go`, `core/audit/replay/replay.go`, `core/audit/cmd/audit-api/starter.go`.

---

## DR-037 — A slow enroll answers 202 without a status URL

**Category:** Interpretation · **Date:** 2026-12-18 · **Status:** Accepted by the project owner (2026-12-18) · **Related:** ADR-0040, ADR-0038, the design's public API (`POST /enrollments`)

### What differs

The design's API list says `POST /enrollments` answers "202 with a status URL if it takes longer than about 5 seconds". The build answers 202 with no status URL: the client repeats the same `POST /enrollments` with the same `Idempotency-Key`, and the repeat answers 201 with the enrollment (or the refusal) once the workflow has decided (ADR-0040).

### Why

ADR-0040 has the client read the answer by repeating the request with the same `Idempotency-Key`: the repeat reaches the same workflow, so a status resource and route would only duplicate that answer.

### If this turns out to be wrong

Add a status URL (a `Location` header naming a status route) to the 202 answer; the route would read the workflow's outcome, as ADR-0038's status read did.

### Update (2026-12-28): closed by ADR-0048

Owner decision. This difference no longer exists. `POST /enrollments` answers 202 at once with the enrollment id and `Location: /api/v1/enrollments/{id}`; that status read answers pending, active, or rejected with the reason. It never waits and never answers 201. Every other call that starts a workflow follows the same rule (ADR-0048).

### Owner decision (2026-12-18)

Accepted. The client follows a 202 by repeating the request with the same `Idempotency-Key` or by reading `GET /enrollments` until the enrollment appears; the frontend will show a loader until then.


---

## DR-038 — Two refusals the design does not list

**Category:** Clarification · **Date:** 2026-12-18 · **Status:** Accepted by the project owner (2026-12-18) · **Related:** the design's public API (`POST /courses/{id}/prerequisites`, `POST /courses/{id}/publish`)

### What differs

- Adding a prerequisite that is not published answers 404 (as an unknown course), not only an archived one 409 (`prerequisite_archived`), which is the refusal the design lists.
- Publishing an archived course is refused (409 `course_archived`), checked when the publish is requested and again in the Promote step (`core/course/services/course/publish.go`). The design lists no refusal for it.

### Why

A course that is not in the catalogue cannot be picked as a prerequisite (the design says the id comes "from the catalogue"), and answering as for an unknown course does not reveal another instructor's drafts. An archived course is hidden and its students withdrawn; publishing it would bring it back without the unarchive flow, which is the design's way back.

### If this turns out to be wrong

Prerequisites: accept any existing course and check publication at enroll time. Publish: let a publish of an archived course unarchive it, which means running the unarchive step inside the publish workflow.

### Owner decision (2026-12-18)

Both accepted. An unpublished prerequisite answers 404 (the frontend will only offer published courses), and publishing an archived course is refused with 409 `course_archived`; unarchive is the way back.

---

## DR-039 — A delete run stopped after the course row is gone does not re-send course_deleted

**Category:** Known gap · **Date:** 2026-12-20 · **Status:** Accepted by the project owner (2026-12-22). The twice-daily stats reconciliation (rd-09b) is the accepted repair; no tombstone is added. · **Related:** sequence doc flows 8 and 17, PR #65 review (finding A2), DR-030

### What differs

The sequence doc says a stopped archive or delete is restarted and finishes. Since the PR 6 review fix, the archive, withdraw, enrollment-delete and course-delete steps store their results per workflow id, so a run started again by its id replays what a stopped run committed and hands its events off again. The restart job finds a stopped run by the course's lifecycle claim, which lives on the course row. Once the course-delete step has committed, that row is gone: if the run then stops before it hands `course.course_deleted` off (a terminated run; a hand-off error), nothing starts it again, and the event is not published by this run.

### Why

The window is one hand-off on a disconnected context with no execution timeout, so only an operator's terminate or a Temporal failure can open it. Closing it fully needs a record that outlives the course row (a tombstone row, or a pending-hand-off table) and a job to sweep it: one more table and job for a single event. The consumers that care are covered elsewhere: analytics and the stats reconciliation (rd-09b) compare course state with the course service, and the course's MinIO files are removed by the hourly cleanup.

### If this turns out to be wrong

Keep a tombstone (course id and delete workflow id) written in the course-delete step's transaction and deleted after the hand-off, and let the restart job start the delete workflow again for a tombstone older than 10 minutes; the stored course-delete result then re-hands-off `course_deleted` with the same event id.

---

## DR-040 — A role change that cannot start its course side parks it; a lost user_role_changed is only logged

**Category:** Interpretation · **Date:** 2026-12-20 · **Status:** Accepted by the project owner (2026-12-22) · **Related:** sequence doc flow 3, the owner's park decision of 2026-12-19 (course side: an hour of retries, then `failed_events` + `audit_log` for an admin's replay), PR 7 review (2026-12-20)

### What differs

Once `ChangeRoleWorkflow` has committed the role, nothing after it fails the workflow. Before, a failed event handoff, a failed start of the course side or five start-or-signal rounds that all lost the race made the workflow fail, and the admin's retry found the same state and did nothing, so the course side never ran. Now the rest runs on a context a cancellation does not stop; the course side is started (or signalled) up to five rounds, waiting 5 s × the round after a failed start, and if every round fails it is parked exactly like a course side whose courses stay held: a `failed_events` record (`workflow:RoleChangeCourseStepsWorkflow`, payload the change's `CourseStepsInput`) and a `course_steps_parked` `audit_log` entry, which an admin replays from audit-api. The event handoff is tried five rounds too, and the course side is no longer gated on it; if it still fails, the workflow logs an alert (`alert=true`) and answers the committed change.

### Why

The owner chose bounded retries then parking over retrying without end. The course side already has a replay path, so the role change reuses it. `user_role_changed` has none: audit-api replays Kafka records to a consumer's retry topic and parked workflows, not a lost handoff. A handoff only fails when Temporal refuses to start a child with a deterministic id (an already-started child counts as success), so this path is not expected in practice.

### If this turns out to be wrong

If a lost `user_role_changed` must be recoverable, `ChangeRoleWorkflow` would park a second workflow record (a `PublishEventWorkflow` with the event as its payload) and audit-api would gain a replay spec for it (`replay.CourseStepsReplay`'s map, rd-10). Until then the 07:00 stats check (rd-09b) is the repair: it compares identity's users with the course and notification copies row by row (salted digests per page of 1,000 users) and re-sends the users that still differ, so a copy that missed a lost `user_role_changed` is found and repaired within a day. Analytics' user counts are compared by role and status, and a difference at both checks re-sends every user.

---

## DR-041 — A suspension inside the last SMTP exchange does not stop that mail

**Category:** Clarification · **Date:** 2026-12-20 · **Status:** Accepted by the project owner (2026-12-22). It is a very rare case: the one mail already handed to the SMTP server is accepted, and no row lock is added. · **Related:** the zero-privacy-window rule of the schema redesign, PR #67 review, `core/notification/services/delivery/service.go`, `libs/smtp` (`Message.BeforeSend`)

### What differs

The redesign asks for no privacy window: a user who is suspended or deleted gets no further mail. Notification meets that up to one SMTP exchange. `Send` reads the recipient after its claim, and the SMTP client reads it again through `Message.BeforeSend` once it holds a pool slot and a live connection, just before `MAIL`. A suspension or deletion committed after that second read and before the server's reply to the final `.` of `DATA` (the `MAIL`, `RCPT` and `DATA` exchange: milliseconds against Mailpit, bounded by `SMTP_SEND_TIMEOUT`, 30 s by default) does not stop that one mail. The suspension's own transaction has already deleted the pending row, so `MarkSent` matches no row; the worker logs a warning ("delivery row was gone") with the kind, recipient and event ids. Nothing stays stored: the row, its params and the address went with the suspension.

### Why

Closing the window entirely means holding a row lock on the recipient (`SELECT ... FOR SHARE`) in a transaction kept open across the network send, so the suspension waits until the mail is out. That costs one open Postgres transaction and connection per send in flight (up to `SMTP_POOL_SIZE`, 4 by default, per worker) for as long as the SMTP server takes to answer, up to the send timeout, and it makes identity's suspension consumer wait on a third-party server. It would also only reorder the race: a mail whose `DATA` was accepted cannot be recalled, so the suspension would still land after a mail the user was sent. The re-read before `MAIL` removes the long part of the window (the pool-slot wait, the dial, the handshake); what is left is the time an SMTP server takes to accept one message.

### If this turns out to be wrong

Hold the recipient row `FOR SHARE` in a transaction from the `BeforeSend` read until `MarkSent`, in the delivery service only; `Apply` then waits for in-flight sends of that user. The send timeout must then stay well below the Postgres statement and idle-in-transaction timeouts.

---

## DR-042 — Failed events expire: replayed after 7 days, parked after 89

**Category:** Interpretation · **Date:** 2026-12-20 · **Status:** Accepted by the project owner (2026-12-22); built as described (pre-merge review of PR #70, finding B1) · **Related:** PRD A10, RFC §5.4, §6.9, DR-034, the zero-privacy-window rule

### What differs

The design gave `failed_events` no retention: a parked record stayed until an admin replayed it, and a replayed one stayed forever. Its payload is the event or workflow input (email, full name), and a replay older than 89 days is refused, so an unreplayable record kept personal data with no way to remove it. Now no record is kept forever:

- **Replayed records** expire 7 days after the replay (`mongostore.ReplayedRetention`, a TTL index on `replayed_at`, partial on `status=replayed`). The replay itself is in `audit_log` (120 days). Parking a record again unsets `replayed_at`, so a re-parked record is not removed.
- **Parked records** expire when they can no longer be replayed (`mongostore.FailedEvent.ExpiresAt`): a consumer or job record 89 days after its event occurred (after its first failure when the event time is missing; `ReplayLimit`), a workflow record (`workflow:<type>`) 89 days after it last parked (`WorkflowParkRetention`). `audit-worker` deletes them at start and hourly (`ExpireFailedEvents`), each after an `audit_log` entry (actor `system`, action `failed_event_expired`, resource the event id; consumer, event type, attempts and failure times, never the payload). A TTL index is not used for these because it cannot write the audit entry.
- **Workflow records are not bound by the event age.** A replay starts the workflow again on the current state, and no consumer tombstone judges it, so the 89-day event limit does not apply; the expiry rule above (89 days from the last parking) does, and replay answers `409 replay_too_old` past it.

No admin discard endpoint was added: expiry closes the gap without a new write route.

### Why

Zero privacy window: no stored copy of personal data without an end date. An expired parked record could not be replayed anyway, so deleting it loses nothing an operator can act on, and the audit entry keeps the fact that it existed.

### If this turns out to be wrong

Change `ReplayedRetention` or `WorkflowParkRetention` in `libs/mongostore` (the consumer limit must stay below the consumers' 90-day tombstones). If operators need to remove a record sooner, add `DELETE /api/v1/admin/failed-events/{event_id}` (admin, audited) over the same delete.

---

## DR-043 — Users cannot choose their role at registration

**Category:** Interpretation · **Date:** 2026-12-28 · **Status:** Accepted by the project owner (2026-12-28) · **Related:** `docs/baseline/SmartCourse.md` line 66, PRD section 5, `core/identity/README.md` (signup, role change)

### What differs

The brief asks for "User registration with appropriate roles (student/instructor/admin)". Registration does not take a role. Everyone registers as a student through the email-first flow: `POST /auth/register` takes the email only, and the link activates a student. Only an admin makes someone an instructor or an admin, with `PATCH /admin/users/{id}/role`. The first admin is created by `identity-admin` (the bootstrap).

### Why

The owner's choice: people must not register as whoever they please. A self-chosen role would let anyone become an instructor or an admin. Every role still exists; an admin assigns it.

### If this turns out to be wrong

Add an instructor application: a student asks, an admin approves through the existing role change. Do not add a role field to signup.

---

## DR-044 — Completion rate, time to complete and new enrollments are per course only

**Category:** Interpretation · **Date:** 2026-12-28 · **Status:** Accepted by the project owner (2026-12-28) · **Related:** `docs/baseline/SmartCourse.md` line 123 (metric list), DR-017 (the per-course routes), DR-021 (the nine metrics), DR-024 (who reads per-course figures), PRD FR-5

### What differs

The brief lists Course Completion Rate, Average Time to Complete a Course and New Enrollments Over Time with the platform metrics. They are served per course only: `GET /analytics/courses/{id}` (completion rate, average time to complete) and `GET /analytics/courses/{id}/daily-enrollments` (new enrollments per day). There is no platform-wide version of these three. DR-017 added the routes and DR-024 says who may read them; neither recorded that the three stay per course.

### Why

The owner's view: platform-wide versions add little value. A completion rate or an average time mixed over every course says little about any one course.

### If this turns out to be wrong

Add the three to `GET /analytics/platform`, counted on read from the same analytics copies as the per-course figures.

---

## DR-045 — Go concurrency is used where it is the appropriate tool

**Category:** Interpretation · **Date:** 2026-12-28 · **Status:** Accepted by the project owner (2026-12-28) · **Related:** SmartCourse.md §7, RFC §7.4, §10.1, §10.2, DR-016, DR-018, ADR-0040, ADR-0044

### What differs

SmartCourse.md §7 asks for goroutines, channels, worker pools, shared-state synchronization and channel pipelines across publishing, background work and shared counters. The build uses Go's primitives where the work runs inside one process and must end with it. Where state is shared by several replicas, or work must survive a crash, it uses Postgres, Redis, Temporal or Asynq instead. Each item of §7:

| §7 item | Where it is handled | Why there |
|---|---|---|
| Concurrent course publishing | Temporal activity pairs in `core/orchestrator/workflows/publish/workflow.go`: VerifyAssets beside BuildOutline before Promote, RefreshCache beside the hand-off of `course_published` after it. Inside VerifyAssets, `CheckAssets` in `core/course/services/course/publish.go` checks the assets with a pool of 8 goroutines fed by a channel. | The steps must survive a crash and be retried one by one, so they are Temporal activities; workflow code must be deterministic, so it uses futures, not goroutines. The asset checks are short calls inside one step, so a goroutine pool is the right tool there. Search is not a step: Promote's commit updates it (ADR-0040). |
| Goroutines, WaitGroups, channels | `libs/kafka/consumer.go` (one worker per partition, a `MaxInFlight` channel semaphore, stop and wake channels, a WaitGroup drain); `CheckAssets` (channel feed, WaitGroup, cancel on first failure); `libs/smtp/smtp_client.go` (a channel of connection slots); `libs/auth/argon_gate.go` (a channel semaphore). | Each bounds work inside one process. |
| Fixed-size worker pools, job queues | Kafka consumers (`MaxInFlight`, default 10, below the DB pool); Asynq servers in `libs/asynqx/server.go` and `servers.go` (`ASYNQ_CRITICAL_CONCURRENCY`, `ASYNQ_DEFAULT_CONCURRENCY`, `ASYNQ_LOW_CONCURRENCY`) for notification mail and scheduled jobs (`libs/asynqx/scheduler.go`); Temporal workers (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`); the VerifyAssets pool. | The queues live in Kafka, Redis and Temporal, so a job is not lost when a process dies. A queue in process memory would lose it. |
| Graceful worker shutdown | `libs/runtime/runtime.go` (`signal.NotifyContext` on SIGINT and SIGTERM, then servers and workers stop); the Kafka consumer drains its handlers before it commits and returns. | One shutdown path for every binary. |
| Retry mechanisms | Kafka handler retry budget (`MaxAttempts`, then parked in `failed_events`); Asynq retries with backoff (`libs/asynqx/backoff.go`); Temporal retry policies per step. | The retry state must survive a restart, so it lives in the broker or Temporal, not in a goroutine. |
| Backpressure | `libs/auth/argon_gate.go` (a full gate answers 503 instead of queueing password hashes); `MaxInFlight` holds Kafka partitions instead of reading ahead; the SMTP slot pool makes a sender wait for a connection; Temporal and Asynq hold extra work in their queues. | Each refuses or waits at the edge, so memory stays bounded. |
| In-memory caches | Not in memory. The outline cache is the shared cache Redis (`core/course/clients/outlinecache`), read through by version id. | With 2 or more API replicas an in-process layer would need invalidation and could serve a stale outline. A cached outline is already one Redis read per request; no in-process layer was measured or needed for the load-test numbers (PR #73). |
| Enrollment counters | Not in memory. Seats are counted from active enrollments in Postgres, under the course's advisory lock. | An in-memory counter is wrong as soon as there are 2 replicas. |
| Analytics counters, course popularity | Not in memory. Postgres aggregates, written by idempotent consumers and counted on read (ADR-0044). | They must survive restarts and agree across replicas. |
| Rate limiter state | Redis (`libs/ratelimit/ratelimit.go`). `libs/ratelimit/local.go` is only a fallback while Redis is down, a mutex-guarded table with a key bound. | A per-process limit multiplies by the number of replicas. |
| `sync.Mutex`, `sync.RWMutex`, `sync/atomic` | `libs/kafka/producer.go` (the producer handle), `libs/temporal/observability.go` (observability settings), `libs/ratelimit/local.go`, `libs/smtp/smtp_client.go`, `libs/telemetry/gauges.go`; atomic counters where one number is shared (DR-016). | Used only for state that really is per process. |
| Channel pipelines, fan-out and fan-in | The VerifyAssets pool (fan-out of checks, first result back); the Kafka consumer (producer-consumer between the poll loop and partition workers); the publish activity pairs. No multi-stage in-process pipeline. | No workload here has stages at different rates inside one process. A multi-stage pipeline would add code with no gain. |
| Context propagation | Every request, consumer handler, job and activity takes a `context.Context`; the VerifyAssets pool cancels its other calls on the first failure; the shutdown context of `libs/runtime` stops everything. | Cancellation and deadlines reach every call. |

### Why

A goroutine dies with its process, and an in-memory value is per replica. Work that must not be lost goes to Temporal or Asynq, and shared numbers go to Postgres or Redis. Go concurrency is used inside one process, where a pool, a semaphore or a WaitGroup is the simplest correct tool.

### If this turns out to be wrong

If a profile shows a hot path that Redis or Postgres cannot serve, add an in-process layer for that path only, with a version-scoped key, so no invalidation is needed.

---

*End of differences register.*
