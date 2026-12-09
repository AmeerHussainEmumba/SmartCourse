# Week 3 final assessment

> **Note 2026-12-09 (ADR-0037):** this record is history. It describes the transactional outbox and the relay (`libs/outbox`, `libs/relay`, `outbox_id`, `RELAY_WORKERS`, `OUTBOX_RETENTION`), which no longer exist: events are published by Temporal workflows (RFC §6.2), `libs/relay` is now `libs/eventing` and the header is `event_seq`.

**Date:** 2026-11-29 · **Branch:** `week3/microservices` / `week3/start-now` (PR #20) · **Source:** `docs/plans/week-3-acceptance-matrix.md` (122 rows). Every count below is read from that file's Status column; each rating has an evidence entry in its row.

This replaces nothing: `docs/plans/module-split-assessment.md` stays as the 2026-11-17 point-in-time record. This document re-rates the project against the baseline, the Execution Guidelines and the supervisor's reviews as of the date above. It was confirmed by the project owner at the final code review (2026-12-01); ratings are the author's reading of the matrix evidence, not an audit by a third party.

## Result

| Rating | Meaning | Rows |
|---|---|---|
| Met | `proven` or `proven (existing)`: a command or test was run and passed, with the evidence in the row | 114 |
| Partial | part of the proof ran; the row says which part is missing | 2 |
| Attested | the project owner states it is addressed; the evidence is not in the repository | 5 |
| Pending | not run | 0 |
| Not built | deliberately or otherwise not built | 1 |
| Total | | 122 |

Met includes 108 `proven` and 6 `proven (existing)` (as of 2026-11-29). "Met" means the check passed when it was run (mostly 2026-11-26 on commits f7e9927 and fdac50c, and 2026-11-29 for the repair job); it is not a statement about later commits.

By section of the matrix:

| Section | Met | Partial | Attested | Pending | Not built |
|---|---|---|---|---|---|
| 1. Execution Guidelines, Week 3 deliverables | 3 | 0 | 0 | 0 | 0 |
| 2. Execution Guidelines, Weeks 1 and 2 | 8 | 0 | 0 | 0 | 0 |
| 3. Execution Guidelines, general asks | 5 | 1 | 1 | 0 | 0 |
| 4. Baseline functional and non-functional rows | 32 | 0 | 0 | 0 | 1 |
| 5. Baseline tech stack | 8 | 0 | 0 | 0 | 0 |
| 6. Supervisor reviews and assessment section C | 8 | 0 | 4 | 0 | 0 |
| 7. ADR commitments Week 3 closes | 14 | 0 | 0 | 0 | 0 |
| 8. Phase 1 rough edges | 9 | 1 | 0 | 0 | 0 |
| 9. Cross-cutting sweep and documentation | 13 | 0 | 0 | 0 | 0 |
| 10. End-to-end scenarios E01 to E14 | 14 | 0 | 0 | 0 | 0 |

(Section 3 shows EG-G-6 as Partial; section 9 counts DOC-3 as Met.)

Changes after the first version of this document, 2026-11-29 (documentation batch; commands and evidence are in the rows): AD-10, AD-12, EG-G-3, B-OUT, TS-ASYNQ and B-T2 `partial` or `pending` to `proven`; AD-11 stayed `partial` then because the identity relay's give-up path was not parked (ADR-0031 amendment). Counts before this batch: 96 Met, 17 Partial, 3 Pending. A Docker session the same day (clean clone, quick start, seed, migrations, live idempotency check) then moved EG-G-2, P1-7, EG-W1-2, P1-3 and AD-14 to `proven`: 110 Met, 6 Partial, 5 Attested, 0 Pending, 1 Not built. A last batch (INFO log lines per handled event and job, `event_id` duplicate removed, live asset upload and publish check) moved B-6.2, B-2.2 and P1-2 to `proven`: 113 Met, 3 Partial, 5 Attested, 0 Pending, 1 Not built. The CI run on PR #22 then moved P1-9 to `proven`: 114 Met, 2 Partial. Before that, a batch the same day (identity dead-letter sink, B-2.4 cache-key test, X-6-ENV script) moved AD-11, B-2.4 and X-6-ENV to `proven`: 105 Met, 9 Partial, 5 Attested, 2 Pending, 1 Not built.

## What the evidence supports

- The Week 3 deliverables (event-driven flows, analytics pipeline, monitoring and tracing) are met: E01 to E14 passed in one full `make test-e2e` run on commit fdac50c (773 s, 14 PASS, 0 FAIL), and the live checks of `scripts/verify-deliverables.sh` passed against a cold-start stack on f7e9927.
- The platform is six services, eleven binaries, 33 Go modules, with per-service schema, outbox, idempotency tables and Postgres role. Guards enforce the module and link graph. Lint (0 issues in 33 modules) and `govulncheck` (none found with the Go 1.26.11 toolchain) were clean again on 2026-11-29.
- The search-index and cache repair job (AD-4, added 2026-11-29) is met, verified with testcontainers only.
- TS-ASYNQ is met against its corrected expected result: production runs one Asynq server per queue (pools 10/5/3), not 6:3:1 weights; jobs run on `critical` and `low`, and no job uses `default`.

## Partial rows and what is missing

- **EG-G-6:** a defence brief, demo scripts and a question bank exist outside the repository by the owner's decision; the demo has not been rehearsed on a live stack.
- **P1-8:** 35 stray agent branches and worktrees were removed (every unique commit has a counterpart in `week3/start-now`); two locked worktrees remain, both clean.

## Attested (owner's statement, no evidence in the repository)

SR-3 (one module per library; the supervisor's reply on DR-020), SR-7 (Week 2 minor fixes), SR-9 (review comments on PRs #12 to #18), SR-10 (review-exposed work ordering), EG-G-4 (reviewable history). A reviewer cannot re-run these; the owner holds the evidence.

## Pending (not run)

None. EG-G-2 (README quick start), P1-7 (`make seed`) and EG-W1-2 (migrate down, up and db-roles) were run on 2026-11-29 on a clean clone of `week3/start-now` with the compose stack, together with the live P1-3 idempotency check; the matrix rows hold the commands and timings.

## Not built

- **B-7.4:** fan-out/fan-in in the audit archiver or reconciliation batch. The baseline asks for channel pipelines "where appropriate"; this was a suggestion, and the owner decided on 2026-11-29 not to build it. The one production use of the pattern is `errgroup` asset verification in `services/course/course`.

## Known product gaps (found while revising the RFC; not matrix rows)

- Password-reset and email-verification mail is only logged; no real mail provider is integrated.
- No asset download route, `/admin/audit` or `/admin/events`. The instructor roster endpoint was proposed and rejected as not needed (DR-028, 2026-12-01).
- The relay claims one row at a time.
- A refused dead-letter park holds its partition (decision recorded in the ADR-0031 amendment); a real MongoDB outage has not been run against live Prometheus.

## What was not verified

- Most ratings come from the runs of 2026-11-26 (commits f7e9927 and fdac50c). On 2026-11-29 the guards, `make test-e2e` (E01 to E14, 14 PASS, 800 s), the module suites under `-race` (one Docker start-up flake in `services/course/course`, which passed on re-run), `make lint` and `govulncheck` were re-run on the tree before the identity-sink and proof-test changes; the changed modules were re-tested after them, and the full E2E tier was not re-run on the very last commit.
- CI: run 46295702695 on draft PR #22 (base `main`, head b055d35) passed, including the E2E gate and the E2E job on a PR into main (P1-9). PR #20 run 46303315355 (head a245175) also passed (49 passed, 4 skipped); the earlier PR #20 run 46297854397 failed on one flaky test, `libs/kafka` `TestEnsure_CreatesIdempotentlyAndNeverAlters`, which listed topics once straight after creating them (the test now polls, commit 5788f14). The adversarial job passed on the push to `main` (run 46635404033, 2026-12-01). The `skip-e2e` label as the code owner is proven (throwaway PR #24 into `main`, run 46640748031, 2026-12-01: `e2e-gate` success, `E2E skipped` success, `e2e` skipped, `ci-ok` success; the label had to be created in the repository first). Not yet proven: the label applied by a non-owner (needs a second GitHub account).
- No load or throughput test exists; performance targets in the RFC are design targets.
- Behaviour on a Redis wipe, a Schema Registry outage and an object-store outage was not exercised on a live stack.
- Two worker replicas killed in turn: `TestAdversarial_TwoWorkerReplicas_KilledInTurn_KeepEveryInvariant` passed on the ten-binary harness on 2026-12-01 (246.58 s, all invariants: exact analytics counts, one certificate per student, the archive holds every event once and nothing is parked, no doubled mails beyond the documented window, no stuck delivery, one `processed_events` row per consumer and event); it also passed on the earlier four-binary harness (346 s, 2026-11-25). API replicas and publishing-worker replicas were not run. Production deployment (Kubernetes, TLS, secrets manager, Alertmanager) was not built or tested.
- The figures in `docs/plans/week-3-rework-analysis.md` are approximate.

## Supervisor review of PR #20 (received 2026-12-01)

The supervisor asked for three changes and three things to show in the final review. Each is mapped below; the work was done on `week3/microservices` and pushed to PR #20, which was then merged to `main` (next section).

| Her point | Status | Evidence |
|---|---|---|
| An Asynq job that fails all its retries should go to `failed_events` | Built 2026-12-01 | `asynqx.ExhaustedHandler`, `mongostore.JobParkInput`, a `ParkJob` on each worker's sink (course, identity, analytics, notification); `TestAsynqJobThatExhaustsItsRetriesIsParkedInFailedEvents` (real Redis, Asynq and MongoDB); ADR-0031 amendment 2026-12-01. A job record is listed by `audit-api` but a replay is refused (422): it is a job, not an event, and it runs again on its next schedule |
| Test a worker with two replicas | Run 2026-12-01 | `TestAdversarial_TwoWorkerReplicas_KilledInTurn_KeepEveryInvariant` passed on the ten-binary harness, 246.58 s. API replicas and publishing-worker replicas were not run |
| A published course can still not get a new draft | Built 2026-12-01 | `POST /courses/{id}/draft` (`Service.CreateDraft`); `services/course/course/new_draft_integration_test.go` (6 tests incl. 12 concurrent calls, one draft); DR-029 update |
| Show an event surviving a Kafka restart, one trace in Jaeger, and a bad event landing in `failed_events` | Written into the demo scripts; not yet rehearsed by the owner (EG-G-6) | the demo pages list the commands and expected output |

## Merge to main (2026-12-01)

PR #20 (`week3/start-now`, retargeted to `main`) was merged with a merge commit (6fa64c0), not squashed, so the 462-commit history is preserved. `main` was a single initial commit before. The heads of PR #1 (`feat/m0-m1-foundations`) and PR #11 (`feat/m2-publish-workflow`) are ancestors of `main`; PR #1 shows as merged and PR #11 was closed as superseded. CI on the PR against `main`: 51 jobs passed, 2 skipped, `ci-ok` and the `e2e` job passed (head 9e85f6f). The CI run triggered by the push to `main` (run 46635404033, 2026-12-01) passed: `e2e-adversarial` success in 630 s (the certificate mirror stall, MongoDB outage and two-replica tests), `e2e` success in 313 s, `ci-ok` success; this proves the adversarial job on a push to `main`. The `skip-e2e` label as the code owner is proven (throwaway PR #24 into `main`, run 46640748031, 2026-12-01: `e2e-gate` success, `E2E skipped` success, `e2e` skipped, `ci-ok` success; the label had to be created in the repository first). Not yet proven: the label applied by a non-owner (needs a second GitHub account).

## Deploy note

Run migration `course/000009` before deploying the new course binaries (idempotency responses are stored byte-for-byte).
