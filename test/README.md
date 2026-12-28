# test/

Cross-service test material that doesn't belong to any one service. Most tests live *inside* each module (`core/<service>/<role>/<subject>/*_test.go`, e.g. `core/course/services/enrollment/`, and `libs/<lib>/`, right next to the code they test) — see `docs/guides/testing.md` for the full picture of what's tested and why.

## Where the shared test infrastructure is

**`libs/testenv/`** (it used to be `test/integration/testenv/`) spins up real, disposable Postgres and Redis containers via `testcontainers-go`, applies every service's migrations from `migrations/`, and hands back connected clients. Every `*_integration_test.go` file calls `testenv.Setup(t)` rather than hand-rolling container setup, so container lifecycle and migration order are written once. It finds `migrations/` relative to its own source file, so it must stay two directories below the repo root.

## Running tests

`go test ./...` does not cross Go module boundaries, so run tests through the repo's targets, which run the command in every module with `GOWORK=off`:

```
make test               # unit tests, every module
make test-integration   # race detector + integration tag (needs Docker)
```

## Why integration tests live in their service, not here

A test for `core/course/services/enrollment`'s seat-limit logic belongs next to that code, not in a parallel directory tree kept in sync by hand. This directory holds only what genuinely spans services.

## Cross-service tests: `test/e2e`

`test/e2e` is its own Go module and requires **no service module** (`scripts/check-module-graph.sh`; only `libs/*`). It builds the service binaries with `go build`, runs them as processes and talks to them over HTTP, Kafka, Postgres, MongoDB, Redis, Mailpit and Temporal. It never imports service code.

### Tiers and how pending specs are tracked

1. **Unit and integration tests** live in each service and lib (`make test`, `make test-integration`, Docker for the latter).
2. **Container tier** (`test/e2e`, build tag `e2e`): the scenarios `TestE2E_E01_` to `TestE2E_E16_` (E16: DR-036, a demotion archives an instructor's live courses and a promotion back unarchives them; an admin's replay reruns a parked course side), the workflow-first flow scenarios `TestE2E_F1_` to `TestE2E_F12_` (`scenarios_flows_e2e_test.go`: actor kept, Temporal down, worker killed, repeated request, concurrent enroll and withdraw, dead worker, rejected requests, failed-publish cleanup, students-only enrolment, the 202 enrollment status lifecycle, and F12: every call that starts a workflow answers 202 with a Location), the schema redesign's race scenarios `TestE2E_R01_` to `TestE2E_R07_` and surface scenarios `TestE2E_S01_` to `TestE2E_S04_`, the Redis-flush test `TestE2E_RedisFlush_EntriesComeBackThroughIdentityOnly` (F-38: the authorization entries come back only through identity) and `TestE2E_DataIndependence_RolesAndEventTables`, against the ten-process topology (the ten long-running binaries, including `orchestrator-worker`, plus `identity-admin`). Own CI job (`e2e` in `.github/workflows/ci.yml`), not part of `make test-integration`; it runs on every push to `main` and every PR into `main` (which scenarios: "Scenario map and CI selection" below; a code owner can waive it with the `skip-e2e` label, `docs/guides/ci.md`). See "The container harness".
3. **Compose tier**: `scripts/verify-deliverables.sh` against a stack started from the built images. `--list` shows the rows, `--only <id>` runs one.

**Ported.** Wave C3a ported E01 and E03 to E07, the F-38 test (`redis_flush_e2e_test.go`) and added the data-independence test; Wave C3b ported E02 (`scenarios_trace_e2e_test.go`), E08 and E09 (`scenarios_correctness_e2e_test.go`), E10 (`redis_flush_scenarios_e2e_test.go`), E11 (`scenarios_schema_e2e_test.go`), E12 (`scenarios_publish_e2e_test.go`), E13 (`scenarios_archive_e2e_test.go`) and E14 (`scenarios_access_e2e_test.go`), and the adversarial scenarios (`adversarial_*_e2e_test.go`: surface, certificate mirror stall, two replicas; the MongoDB-outage test, `adversarial_mongo_e2e_test.go`, is built with the `e2e` tag only; an earlier version of this text said `bugrepro`; the file's build constraint is `e2e` only, B-06 and B-07). No spec is pending: the allowlist of `scripts/check-pending-e2e.sh` is empty. A SKIP is not proof: a matrix row closes only when the test runs and passes. `scripts/check-pending-e2e.sh` (`make check-pending-e2e`, a step of the `guards` CI job) fails when a spec is pending and not allowlisted, when an allowlisted spec was implemented, or when a spec function is missing or duplicated.

## Scenario map and CI selection

`test/e2e/scenario-map.json` maps every `e2e`-tagged test function to the services it exercises. `scripts/ci-select.sh` uses it to run only the scenarios of the changed services on a service-only PR (a `libs/**`, `test/e2e` or shared-file change runs all). **When you add, rename or delete a scenario, edit the map in the same change:** `make check-e2e-map` (`scripts/check-e2e-map.sh`, a CI guard) fails on an e2e test with no entry and on an entry naming a missing test. List every service the scenario drives or asserts on; when in doubt, list it. Try the selection locally with `git diff --name-only origin/main... | scripts/ci-select.sh --files -`; its unit tests are `make test-ci-select`. Note `make test-e2e` selects `TestE2E_` by default, so the three `TestAdversarial_*` tests are mapped but not run by it. Details: `docs/guides/ci.md`.

## The container harness (`test/e2e/harness`)

`harness.Start(t, harness.Options{})` brings up a whole system for a test and returns a `*Stack`; its cleanup stops everything and, if the test failed, prints the output of every process.

```
make test-e2e                                  # every scenario, tag e2e
make test-e2e E2E_RUN=TestE2E_E05             # one scenario
cd test/e2e && GOWORK=off go test -tags=e2e -count=1 -v -run 'TestE2E_E01_' .
cd test/e2e && GOWORK=off go vet -tags=e2e ./... && golangci-lint run --build-tags e2e ./...
```

Docker is required. Use a private `TMPDIR` if two checkouts run the suite at once (the binaries are built into `$TMPDIR/smartcourse-e2e-bin-<hash of the checkout>`, so checkouts do not overwrite each other, but go build caches and containers are shared).

**What runs.** Per scenario (fresh, so no state leaks): Postgres with the real `scripts/db-roles.sh` and every migration (`libs/testenv`: roles `svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`, owner connection `Env.DB` with search path `public`), Redis, a Kafka broker (`libs/testenv`), MongoDB (a harness container on a fixed host port), Mailpit, Jaeger when `Options{Tracing: true}`, then the ten long-running binaries (including `orchestrator-worker`, which hosts every Temporal workflow) as subprocesses (`identity-admin` is run once for the first admin). Shared by the whole test binary and started on first use, stopped by `TestMain` (`harness.Main`): a real Confluent Schema Registry with a Kafka of its own, the schemas registered by the built `register-schemas` tool, and Temporal (`auto-setup`). Each stack uses its own set of four Temporal task queues, one per flow set (`courseQueue`, `identityQueue`, `publishFlowQueue`, `publishQueue`). Every write that publishes an event is a Temporal workflow run by `orchestrator-worker` (ADR-0037, ADR-0039), so the orchestrator needs Temporal; the services' workers only start workflows as clients.

**The binaries and their environment** (`topology.go`). `build.go` runs `go build` in each module directory once per test process (`identity-api`, `identity-worker`, `identity-admin`, `course-api`, `course-worker`, `orchestrator-worker`, `analytics-api`, `analytics-worker`, `notification-worker`, `audit-api`, `audit-worker`, `register-schemas`). Each process gets exactly the variables of its configuration table (`env.example` section 2 and its cmd README), from a `spec` of flags: its own Postgres role DSN and `POSTGRES_SEARCH_PATH=<schema>,public`, an internal listener `METRICS_HTTP_ADDR` on a port the harness picked, Kafka brokers, `SCHEMA_REGISTRY_URL` where the binary reads it (not the audit binaries), `MONGO_URI`, SMTP to Mailpit for notification-worker, Temporal host and the queue, JWT for the APIs, `TRUSTED_PROXIES=127.0.0.1` on the APIs. A variable a binary does not read is never set. The first admin is created by running the built `identity-admin` (`IDENTITY_ADMIN_EMAIL`/`PASSWORD`), not by SQL. Readiness waits on each binary's internal `/health/ready` (and the number of `kafka consumer started` log lines for a binary with consumers).

**Controls and readers** (all on `*Stack`):

| Need | Use |
|---|---|
| Start, stop, crash a binary | `Start(t, name)` (waits ready), `Stop(name)` (SIGTERM), `Kill(name)` (kill -9); names `harness.IdentityAPI`, `CourseWorker`, ... (`Binaries`); `Proc(name)` for its log (`LogCount`, `LogContains`); `NewProc(t, name, env)` a second, not started process of a binary (its `Exited(timeout)`) |
| Dependencies down and up | `StopKafka(t)`/`StartKafka(t)`, `StopSMTP(t)`/`StartSMTP(t)`, `StopMongo(t)`/`StartMongo(t)` (same address, data kept), `FlushRedis(t)` |
| Stop a handler mid-transaction without a hook in the product | `HoldRowLock(t, "SELECT 1 ... FOR UPDATE", args...)`, `WaitBlockedOn`, `WaitNoBlockedBackends` |
| Users and the API | `NewStudent`, `NewInstructor`, `AdminToken`, `NewCourse`, `PublishedCourse`, `Enroll`, `Withdraw`, `CompleteLesson`, `CompleteAll`, `RemoveStudent`, `Unarchive`, `DeleteCategory`, `ChangeRole`, `NewStudents`, `Certificates`, `PlatformStats`, `CourseStatsFor`, `PopularCourses`, `DailyEnrollments`, `Issues`; `harness.Do` and `harness.DoFull` for anything else; public URLs `IdentityURL`, `CourseURL`, `AnalyticsURL`, `AuditURL` |
| Calls that answer 202 (see "The async contract") | Follow to the end: `TryEnroll`, `TryWithdraw`, `TryChangeRole`, `AwaitEnrollment`, `AwaitEnrollmentSettled`, `AwaitCourseCompleted`, `AwaitUnarchived`. Send once, no poll: `StartEnroll`, `StartWithdraw`, `TryCompleteLesson`, `StartRemoveStudent`, `StartUnarchive`, `StartDeleteCategory`, `StartRoleChange`. Reads: `EnrollmentStatus`, `ReadProgress`. Building blocks: `harness.Accepted` (checks the 202 and returns its Location), `harness.PollJSON` (GETs a status read until a predicate holds), `harness.CheckActivating`, `WaitActive` |
| Failed events (audit-api) | `ListFailedEvents`, `ReplayFailedEvent` (audit-api republishes to `retry.<consumer>`; the consumer's own group applies it afterwards, so wait for the effect), `RetryTopic(consumer)` |
| Mail | `Mailpit.Messages`, `MessagesTo`, `MessagesToWithSubject` |
| MongoDB | `Mongo.Count`, `Find`, `ArchivedEvents`, `FailedEvents` |
| Traces | `Jaeger.Trace`, `FindErrored` (with `Options{Tracing: true}`) |
| Kafka | `ReadTopic(s)`, `ConsumerLag(group)`, `NewEventProducer` with `Redeliver` and `Produce` (a new event framed with the real registry ids), `EventTopics`, `ConsumerGroups`, `ConsumerOwner` (which binary runs a group) |
| Metrics | `Metrics(binary)`, `ScrapeMetrics(url)`; `Metrics.Sum`, `SumWhere`. Metrics are per binary: `event_publish_total` and `workflow_*` on `orchestrator-worker` (the only process that runs the Temporal workflows and publishes; `course-worker` and `identity-worker` run consumers, jobs and sweepers only), `dead_letter_total` and `event_processed_total` on the consuming worker, `asynq_*` gauges only on the workers that export them (identity-worker, course-worker), labelled with the worker queue name, `critical` or with the per-service namespace `notification:critical` (match the fragment `critical"`); a scenario whose worker exports none asserts on the delivery rows instead |
| SQL (as the owner) | `DB()` (qualify tables: `course.enrollments`), `Count`, `MustCount`, `EventRows` (every event published so far, read from the Kafka topics: type, aggregate, `event_seq`), `PublishesPending` (publish workflows still running on the stack's Temporal queues), `ProcessedCount(consumer, eventID)` (the consumer's own service table; Mongo archive for `audit-archiver`), `EventIDFor` (reads the topics) |
| Waiting | `Eventually`, `WaitFor`, `Never`, `WaitEventsSent` (no publish workflow running) and `WaitSettled` (every event published and every consumer group at lag 0) |

**The async contract** (owner decision 2026-12-28; helpers in `harness/async.go` and `harness/api.go`). A call that starts a workflow answers 202 at once. It never waits for the workflow. The body names the thing being changed and its status. The `Location` header is the status read, a path on the same service. The status read answers 200 with the current state: pending (or withdrawing, completing, deleting), then the final state, or rejected or failed with a reason code. Cheap checks still answer 4xx at once (auth, ownership, input, a missing or not-live course: 409 `course_unavailable`).

| Call | 202 body | Status read (Location) and final state |
|---|---|---|
| `POST /enrollments` | `{id, course_id, status: pending}` | `GET /enrollments/{id}`: active, or rejected with `reason` (course_full, prerequisite_not_met, already_enrolled, enrollment_closed, not_authorized, course_unavailable) |
| `POST /enrollments/{id}/withdraw` | `{id, status: withdrawing}` | `GET /enrollments/{id}`: withdrawn |
| `POST /enrollments/{id}/lessons/{key}/complete` | `{enrollment_id, lesson_key, status}`: recorded, completing (last lesson) or completed (repeat) | `GET /enrollments/{id}/progress`: the lesson listed; `course_completed` true for the last lesson; the certificate is in `GET /certificates` |
| `DELETE /courses/{id}/students/{studentId}` | `{enrollment_id, course_id, student_id, status: withdrawing}` | `GET /courses/{id}/students/{studentId}`: withdrawn |
| `POST /courses/{id}/unarchive` | `{status: unarchiving, workflow_id}` | `GET /courses/{id}`: `course.archived` false |
| archive, delete, publish | unchanged | `GET /courses/{id}` (404 once deleted), `GET /courses/{id}/publish-status` |
| `DELETE /admin/categories/{id}` | `{id, status: deleting}` | `GET /admin/categories/{id}`: deleted |
| `PATCH /admin/users/{id}/role` | `{user_id, request_id, status: pending}`; a no-op is 200 with the user | `GET /admin/users/{id}/role-changes/{requestId}`: completed (with `role`, `user_status`), or rejected (last_admin, email_taken, ...) |
| `POST /auth/verify-email/confirm` | `{status: activating, message}`, no Location | the login: 401 until the account is active |

How a scenario uses it. `Enroll`, `Withdraw`, `CompleteLesson`, `RemoveStudent`, `Unarchive`, `DeleteCategory` and `ChangeRole` send the call, check the 202, poll the Location and fail the test unless the final state is the expected one. `TryEnroll` returns an `EnrollResult`: `HTTP` is the POST's status, `Status` the final state, `Code` the immediate error code or the rejection reason; `r.Active()` and `r.Rejected("course_full")` read it. A rejected enrollment writes no row, and the same Idempotency-Key always names the same enrollment id and the same outcome. `GET /enrollments/{id}` of another student is 404. A 503 (Temporal could not take the start for a moment) is sent again with the same key. Every helper polls with `harness.WaitFor` for up to `harness.StatusTimeout` (2 minutes); the ones without a `testing.TB` never fail the test, so goroutines can call them.

**Options.** `WorkerEnv` (every `*-worker`), `APIEnv` (every `*-api`), `BinaryEnv[name]` (one binary, wins), `Tracing`. A scenario tunes the process that owns the behaviour (for example `ASYNQ_BACKOFF_*` on `notification-worker`).

**Conventions.** A scenario waits on a condition with a deadline, never on a fixed sleep alone; baselines are read after `WaitSettled`, and "nothing changed" checks run after it too. Users, courses and event ids are fresh per scenario. Each request sends its own `X-Forwarded-For` and the APIs trust the loopback proxy, so per-IP rate limits do not throttle a suite. Every account signs up the way a person does: signup with the email only, the verification link read from Mailpit, the password and name posted back with the link's token (`harness.Register`); an account cannot log in until that is done.

**How to extend the harness** (Wave C3b and later). A scenario of the old four-binary harness (see git history before Wave C3b) maps onto the new one by replacing: `KillWorker`/`StartWorker` with `Kill(name)`/`Start(t, name)` on the binary that owns the behaviour; `WorkerMetrics()` with `Metrics(name)`; `WorkerAdminURL` with `AuditURL` (failed events) and `ReplayFailedEvent` semantics (republish, asynchronous apply); `platform.outbox`, `platform.processed_events` with `EventRows` (the topics) and `ProcessedCount`; `WorkerEnv` knobs with `BinaryEnv`; `EventTransport` is gone (Kafka only). Add a new control to `harness`, not to the test; add a variable a binary newly reads to its `spec` in `topology.go`. A spec that has to be skipped again needs a `t.Skip("pending: ...")` and a line in the allowlist of `scripts/check-pending-e2e.sh`.

**Run time.** Per scenario: containers ready in about 15 to 35 s, ten binaries ready 10 to 25 s later; see the acceptance matrix for each scenario's measured time. The slow ones wait on real clocks (E06 on a consumer group session). Docker Desktop needs about 8 GiB (the shared Schema Registry, its Kafka and Temporal, plus per scenario Postgres, Redis, Kafka, MongoDB, Mailpit).

Add a test here when the behaviour under test depends on two services agreeing, for example one service publishing an event that another consumes, or writing something to Redis that another reads. If it only concerns one service, put it in that service.
