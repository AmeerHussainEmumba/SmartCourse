# Performance of the main flows (laptop baseline, 2026-12-20)

This page gives numbers for the main positive flows, measured through the public API on the
local Compose stack, with the bottleneck seen for each flow and **ESTIMATES** for a
modest production setup. **Laptop numbers are not production numbers.** Read
them as the relative cost of each flow and as the place where each flow breaks first.

- Harness: [`tools/loadtest`](../../tools/loadtest/README.md) (to rerun it, see the end of this page).
- Raw results: [`run1-results.json`](run1-results.json) / [`run1-summary.md`](run1-summary.md)
  (signup, login, publish, enroll) and [`run2-results.json`](run2-results.json) /
  [`run2-summary.md`](run2-summary.md) (publish at higher rates, lesson, complete).

## Machine

| | |
|---|---|
| Host | Apple M4 (10 cores: 4 performance + 6 efficiency), 16 GB RAM, macOS 26.5 |
| Docker | Docker Desktop, engine 29.5.3; VM limits **10 CPUs, 7.75 GiB** |
| Container limits | as shipped in `docker-compose.yml`: every Go binary **1.0 CPU, 512 MiB** (`GOMEMLIMIT` 450 MiB). These have no CPU limit: Postgres, PgBouncer, Temporal (`auto-setup`, one process for every role), temporal-db, Kafka (heap 512 MiB), Redis, MongoDB and Mailpit |
| Load generator | the harness ran on the same laptop, over loopback |
| Noise | another agent's test containers ran on the same Docker engine during both runs: **mean 45-67% of one core, peaks of 3-4 cores** (sampled with `docker stats`). Load average peaked around 15 |

## Method

- **Public API only.** The harness calls identity-api (`:8090`) and course-api (`:8091`)
  as a client would. It reads two things from Mailpit: the signup link, which signup cannot finish
  without, and, for 20% of operations, the notification mail that closes the event path.
- **Open-model ramp.** Each flow runs stages of target operations per minute, 30 s each.
  An operation starts every `1/rate` whatever the earlier ones are doing, so a saturated stack shows up as
  latency, errors and dropped arrivals, not as a lower request rate. At most 400 operations
  are in flight; arrivals beyond that are dropped and counted. Each stage drains before the next starts.
  A stage with more than 10% errors or drops is the last one for that flow.
- **When an async flow counts as done.** Status is polled every 100 ms, so add up to 100 ms.
  - Signup: from the register call until the first successful login.
  - Publish: from `POST /publish` (202) until `publish-status` says `live`.
  - Enroll: until `POST /enrollments` answers 201. While it answers 202 or 503, the harness repeats it with the same key.
  - Complete: until the last lesson answers `course_completed: true`. On a 503 the call is repeated.
- **Knee rule.** A stage passes when all of these hold:
  - errors are below 1%;
  - nothing was dropped or left unfinished;
  - the served rate is at least 90% of the target;
  - the p95 is at most max(2 x the first stage's p95, first p95 + 250 ms).

  *Sustainable* is the highest stage of the unbroken passing run from the bottom. The *knee* is the first stage that fails.
- **Rate limits.** `tools/loadtest/compose.perf.yml` sets `TRUSTED_PROXIES` on the two
  public APIs, and the harness sends a new `X-Forwarded-For` per request. Without this, the per-IP limits
  (5 registrations and 20 logins a minute, DR-022) would be all the run measures. Per-account limits, argon2
  slots and container limits stay as shipped. Mailpit keeps every message (`MP_MAX_MESSAGES=0`).
- **Finding the bottleneck.** `docker stats` was sampled about every 8 s during both runs. The CPU
  figures below are per container; 100% is one core.
- **Setup (untimed).** All through the API: 4 instructors, 150 students in run 1 and 220 in run 2, 40 login-only users,
  and 20 courses of 6 text lessons. The lesson and complete flows prepare their
  enrollments and earlier lessons before their stages start.

## Results

Latencies are in ms as p50 / p95 / p99, and throughput is in ops/min. "API" is the first HTTP call of the flow;
"E2E" is the time until the work is done as the public API shows it. Values are taken at the
sustainable stage.

| Flow | API latency (ms) | E2E (ms) | Sustainable (ops/min) | Most served before collapse | Knee (first failing stage) |
|---|---|---|---|---|---|
| Sign-up incl. activation | register 8 / 112 / 298; confirm 297 / 498 / 499 | **1,098 / 1,897 / 2,384** | **60** | 137/min at the 240 target, 17% errors (503) | 120/min: E2E p95 6.9 s (confirm p95 4.2 s) |
| Login | **91 / 266 / 507** | (sync) | **120** | 164/min at the 240 target, 23% errors (503) | 240/min: 503 `temporarily_unavailable`, p50 5.2 s |
| Course publishing | 7 / 30 / 104 | **112 / 352 / 567** | **192** | 746/min (p95 1.2 s, no errors) | 384/min by the p95 rule (834 ms); collapses at 1,536/min (served 665, E2E p50 19 s, drops) |
| Enrollment | 136 / 496 / 777 | **137 / 497 / 778** | **480** | 955/min (p95 2.25 s, no errors) | 960/min by the p95 rule; collapses at 1,920/min (served 709, E2E p50 18 s, 2,002 replies of 202 pending, drops) |
| Complete a lesson (not the last) | **2 / 63 / 216** | (sync) | **at least 15,360** (highest stage tested) | not reached | not reached; course-api was at about 94% of its 1 CPU at 15,360/min |
| Complete a course (last lesson) | 261 / 402 / 713 | **261 / 402 / 713** | **960** | 1,161/min at the 1,920 target | 1,920/min: 843 replies of 503, 41 of 409 (see the bug below), E2E p95 16.6 s |

The same flows at light load (the lowest stage):

| Flow | Lowest stage (ops/min) | API (ms) | E2E (ms) |
|---|---|---|---|
| Sign-up | 30 | register 6 / 35 / 35; confirm 228 / 401 / 401 | 1,218 / 1,991 / 1,991 |
| Login | 60 | 171 / 293 / 296 | - |
| Publishing | 6 | 25 / 43 / 43 | 129 / 250 / 250 |
| Enrollment | 60 | 89 / 519 / 749 | 89 / 519 / 752 |
| Lesson | 120 | 6 / 12 / 33 | - |
| Course completion | 60 | 66 / 177 / 184 | 66 / 177 / 184 |

Side effects that close the event path. Sampled for 20% of operations; each figure is the time from the request until the notification mail can be found in Mailpit:

| Mail | Light load, p50 / p95 | Highest passing stage | Under collapse |
|---|---|---|---|
| Signup link (identity-worker, Asynq, SMTP; no Temporal) | 0.8 / 1.5 s | 0.6 / 1.4 s (60/min) | 1.1 / 1.9 s (240/min) |
| Welcome mail (activation -> Kafka -> notification) | 2.5 / 2.6 s | 3.8 / 7.1 s | 10.7 / 15.9 s |
| Enrollment confirmation | 1.8 / 2.5 s | 4.4 / 6.9 s (480/min) | 49 / 62 s (1,920/min) |
| Course published | 1.2 / 1.7 s | 4.4 / 7.1 s (192/min) | 49 / 57 s (1,536/min) |
| Certificate issued | 3.8 / 7.2 s | **21 / 55 s at 960/min**; 34 sampled mails did not arrive within 60 s | over 70 s |

At 30-60/min a 30 s stage holds only 15-30 operations, so the p99 there is the maximum.

### Bottleneck per flow (observed)

- **Sign-up: identity-api CPU (argon2).**
  - `verify-email/confirm` hashes the password (argon2id, 64 MiB, t=3, p=2), and the first login hashes it again.
  - identity-api sat at 100-120% of its 1.0 CPU limit through the whole signup and login phase.
  - With 1 CPU it gets `DefaultArgon2MaxConcurrent` = 2 hash slots. A request waits up to 5 s for a slot and then gets 503.
  - Effect: the confirm p95 rose from 0.5 s to 4.2 s at 120/min, and the stage at 240/min ended in 503s.
  - identity-api memory peaked at **449 MiB of 512 MiB**: 2 slots of 64 MiB plus the heap sit close to the limit.
  - The link mail (Asynq + SMTP) stayed under 2 s, so it is not the limit.
- **Login: the same argon2 slots.** One identity-api CPU serves about 160 logins a minute. Past that, every extra
  request waits the full 5 s queue and then gets 503.
- **Publishing: Temporal, then course-api.**
  - The publish workflow has 7 steps (Start, Validate, VerifyAssets, BuildOutline, Promote, RefreshCache, Release) plus the event hand-off. (RefreshCache was added on 2026-12-28, after these runs.)
  - At 384-768/min, Temporal ran at 100-190% CPU and temporal-db at about 95%.
  - At 1,536/min, course-api reached its 1 CPU limit. Each operation also authors a course (8 calls) before
    it publishes, and the authoring p95 rose to 1.5 s.
  - Real publish volumes are orders of magnitude below these rates.
- **Enrollment: the Temporal server and its database.**
  - Each enrollment is two workflow executions (`EnrollWorkflow` and its detached `PublishEventWorkflow`) and two activities.
  - At 960-1,920/min, Temporal ran at 200-340% CPU and temporal-db at 100-150%.
  - course-api (60-80%) and orchestrator-worker (under 40%) were not the limit.
  - Past the knee, course-api's 5 s wait for the workflow (`ResultTimeout`) runs out and the client gets 202 `pending`.
    That is why, at 1,920/min, the E2E time (18 s) is far above the API time (5 s).
- **Lesson completion: course-api CPU, then Postgres.** One transaction, with no workflow and no event.
  At 15,360/min (256/s), course-api was at 94% of its CPU, Postgres at 84% and PgBouncer at 56%, with no errors.
  The laptop ceiling is probably near that rate, but it was not measured.
- **Course completion: Temporal.** It has the same shape as enrollment: one workflow and one step, then
  `course_completed` and `certificate_issued` in one detached publish. At 1,920/min, Temporal ran at 240% and
  temporal-db at about 150%. course-api's 5 s wait ran out (843 replies of 503).
- **Notification path, shared by all flows.** Mail goes sweeper (every 2 s) -> Asynq -> SMTP -> Mailpit.
  - Mails take 2-6 s at light load and fall behind under heavy event load.
  - Mailpit sat near 100% CPU from 960 enrollments/min up. Part of that is the harness's own searches,
    so the mail times under load are an upper bound.
  - In production, a real SMTP provider replaces this sink.
- **Kafka.** Kafka showed periodic CPU bursts of 100-170%, even between stages. The cause is unverified
  (possibly JVM work under the 512 MiB heap). No flow waits on Kafka: events are handed off after the request answers.

### Bug found (now fixed): retrying the last lesson after a 503 answered 409

The API and `tools/seed` both treat a 503 on the last lesson the same way: repeat the same call, and it joins
the completion workflow. Once that workflow has finished, the retry fails instead. In run 2, complete
stage 6 made 843 retries after a 503. **41 of them ended in `409 enrollment_not_active`** even though
the course had completed.

The cause is in `CompleteLesson` (`core/course/services/enrollment/service.go`):
1. The first call finds that the lesson is the last one and runs `CompleteCourseWorkflow`.
2. course-api's 5 s `ResultTimeout` runs out, so the caller gets 503. The workflow keeps running and completes
   the enrollment.
3. The retry opens the transaction again. It checks `cur.Status() != EnrollmentActive` **before**
   it would join the workflow by its id (`CompleteWorkflowID(e.ID, lessonKey)`). The enrollment is now
   `completed`, so the retry gets 409 instead of `course_completed: true` and the certificate.

This is a real bug in the retry contract, though no data is lost: the enrollment is completed and the
certificate issued. But a client that follows the documented retry gets an error, and
`make seed` would fail the same way. It needs about 5 s of Temporal backlog to appear.

**Fixed** in commit e5e20cd4 (PR #64, rd-05-enrollment, merged into `refactor/code-organization` on
2026-12-20). `CompleteLesson` now checks the case first: when the caller's enrollment is already
completed and the lesson is recorded for it, the call answers `course_completed: true` with the
existing certificate, starts no workflow and publishes no events. A completed enrollment whose lesson
is not recorded still answers 409. The ownership check still runs first. `TestCompleteLessonsAndCertificate`
and `TestCompletion_DoubleClickIsHarmless` cover it. The numbers in this document were measured before
the fix; the 41 replies of 409 would now be answers with the certificate.

## ESTIMATES for a modest production setup

**ESTIMATE, not measured.** The estimates assume this setup:
- 2 replicas each of identity-api and course-api, 2 vCPU each;
- 2 orchestrator-workers;
- Temporal split into its services, about 4 vCPU in total, with its own Postgres (4 vCPU);
- the app Postgres on 4 vCPU / 16 GB behind PgBouncer;
- 3 Kafka brokers and a real SMTP provider.

They also assume these conversion factors:
- 1 cloud vCPU (a hyperthread) does about 0.6 of what an M4 performance core does;
- a real network adds 1-3 ms per hop and 2-5 ms per Temporal persistence write.

| Flow | Laptop sustainable | ESTIMATE sustainable | ESTIMATE E2E p50 / p95 | Reasoning |
|---|---|---|---|---|
| Login | 120/min | **300-400/min** | 150 / 400 ms | Argon2-bound: about 160 per M4 core x 4 vCPU x 0.6 ≈ 380/min. Each 2-vCPU replica still has 2 slots (4 in total) |
| Sign-up | 60/min | **150-200/min** | 3-10 s | About 2 argon2 hashes per signup (confirm, first login), so about half the login rate. E2E is dominated by the user and by mail delivery (1-5 s), not by the system |
| Enrollment | 480/min | **800-1,500/min** | 150 / 500 ms | Temporal-bound. On the laptop, about 2.5 Temporal cores + 1.2 temporal-db cores served about 16/s. 4 vCPU x 0.6 ≈ 2.4 core equivalents ≈ 15/s ≈ 900/min. Remote persistence (10-20 writes x 2-5 ms per workflow) costs latency more than throughput. A larger history service scales roughly linearly |
| Course completion | 960/min | **800-1,500/min** | 150 / 500 ms | Same workflow shape as enrollment, on the same Temporal capacity: **enrollments + completions per minute** should stay within this range |
| Lesson completion | at least 15,360/min | **15,000-25,000/min** | 5 / 30 ms | course-api CPU: about 256/s per M4 core x 4 vCPU x 0.6 ≈ 36k/min in theory. Postgres single-row inserts and the 20-connection PgBouncer pool per service come next. Not the first thing to break |
| Course publishing | 192/min | **150-400/min** | 0.3 / 1 s | 6 Temporal steps per publish, about 3x the Temporal work of an enrollment. Real demand is a few per hour |
| Notification mail | - | - | 3-10 s | 2 s sweeper + Asynq + provider delivery. Watch Kafka consumer lag and the Asynq queue above about 500 enrollments/min |

Scale these first, in this order:
1. Temporal history and its database: enrollment, completion and publishing all share it.
2. identity-api CPU for argon2. Give it more than 512 MiB too: 2 slots of 64 MiB already reach 449 MiB.
3. course-api replicas.

## Caveats

- **Single runs.** Each flow ran once, with 30 s stages, and the noise between stages is visible: in run 1, publishing failed
  the p95 rule at 96/min (674 ms) and then passed at 192/min. Treat each knee as a range, not a point.
- **Shared machine.** Another agent's containers shared the Docker engine (see Machine), and the harness ran on the same laptop.
- **Run 1 is partly invalid.** Its lesson stages 5-6 and its complete flow failed because the 15-minute access tokens
  expired mid-run (401s). Run 2 is the source for lesson and completion.
  - The harness now logs accounts in again in the background (`keepTokensFresh`).
  - In run 2 those logins pushed identity-api to 100% between 02:49 and 02:50. identity-api is not on the lesson path.
- **Small, fresh data.** Every account and course was new, and the data stayed small: under 1,000 users and under
  2,000 courses per run, and a few thousand enrollments. Index and cache effects at production volume are not seen.
- **Measurement resolution.** E2E times are polled every 100 ms, and the mail times include Mailpit search time.
- **Test-only overlay.** The `TRUSTED_PROXIES` overlay exists for load generation and must never be used in production.

## Health of the stack used (requested in review)

On the `scperf` stack, after `make loadtest-up`:
- **PgBouncer** was `healthy`. Every service DSN points at it. At lesson stage 8 it ran at 56% CPU, and clients saw no
  database errors.
- **MinIO** was `healthy`, and `minio-init` exited 0. Its log shows:
  - bucket `smartcourse-assets` set to private;
  - policy `smartcourse-assets` created;
  - user `svc-assets` added with the policy attached ("scoped account ready").

  course-api and course-worker started with the `svc-assets` credentials. None of the measured flows uploads a file
  (text lessons only), so no request exercised the scoped account.
- **Smoke test through PgBouncer.** Before the main run, 2 logins and 2 enrollments passed, and the enrollment mail
  was delivered. The runs then made hundreds of logins and thousands of enrollments.

## Rerun

```
make loadtest-up                      # project scperf: build, migrate, register schemas, first admin
make loadtest                         # every flow, default stages
make loadtest LOADTEST_ARGS='-flows publish,lesson,complete -students 220 -stages-publish 192,384,768,1536 -stages-lesson 120,240,480,960,1920,3840,7680,15360'
docker compose -p scperf down -v      # or: make loadtest-down
```

`go run ./tools/loadtest -h` lists every flag. A full default run takes about 30 minutes, including
2-3 minutes of setup. Take the shared Docker lock first if other agents use the engine.
