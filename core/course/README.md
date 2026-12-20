# core/course

The course service: courses and their publish lifecycle, enrollment, progress and certificates. One Go module, two binaries, one Postgres schema.

| Binary | What it is |
|---|---|
| `cmd/course-api` | The public HTTP API: `/courses`, `/enrollments`, `/progress`, `/certificates`, `POST /assets/upload-url`. Starts the course workflows (publish, enroll, withdraw, lesson complete, archive) and waits for their database step; never runs them. |
| `cmd/course-worker` | The background half: the Kafka consumers and the scheduled jobs. It runs no Temporal worker and publishes no events (it only starts workflows); the workflows run in `orchestrator-worker` (ADR-0039). |

Both boot through `libs/runtime` and serve `/metrics`, `/health/live` and `/health/ready` on the INTERNAL listener (`METRICS_HTTP_ADDR`, default `:9100`). `course-api` additionally serves its public health routes on the API port, and never `/metrics`.

The design is `docs/plans/microservices-split.md`; this README is the service's own summary and states what the code does today, not what an operator has verified.

## Data and independence

Both binaries connect as the Postgres role `svc_course` (`POSTGRES_DSN`, `POSTGRES_SEARCH_PATH=course,public`). The service owns `course.*`: its domain tables, `course.flow_results`, `course.processed_events` and `course.idempotency_keys`, and the `course.event_seq` sequence. `libs/eventflow`, `libs/idempotency` and `libs/eventbus` use unqualified names, so that search path is what selects the course schema's own tables. The schema has no foreign key into another schema: the instructor's display name comes from `course.instructor_mirror`, fed by identity's events. The service imports no other service, only `libs/*` (`scripts/check-module-graph.sh`).

## Events

| Direction | Event | Where |
|---|---|---|
| produces | `course.*` (`course_published`, `course_archived`, `publish_failed`, ...), `enrollment.*`, `progress.*` (`lesson_completed`, `course_completed`, `certificate_issued`) | described in the workflow's database step (one transaction with the state change, which takes the `event_seq` ordering number) and published by the workflow's detached publish step (`libs/eventflow`, ADR-0037); no outbox |
| consumes | `identity.user_activated`, `identity.user_role_changed` (full-state) | consumer `course-instructor-mirror`: keeps `instructor_mirror` current |
| consumes | `course.course_archived` | consumer `enrollment-course-archival`: withdraws the active enrollments of an archived course |
| consumes | `progress.course_completed` | consumer `certificate-issuer`: issues one certificate per completed enrollment |

Each consumer name is its own Kafka consumer group and also reads `retry.<consumer-name>` (replay is republish, `docs/plans/microservices-split.md` §4.1). The handler and its `course.processed_events` marker commit in one transaction before the offset is committed.

## Temporal

`course-api` starts each workflow by name through `eventflow.TemporalRunner` (the certificate-issuer consumer and the stale-publish reconciler start theirs from `course-worker`), and the orchestrator runs them: `PublishCourseWorkflow` and `ReleaseStalePublishWorkflow` (`libs/contracts/publishflow`), the request-driven flows (`libs/contracts/courseflow`: enroll, withdraw, complete lesson, archive, issue certificate). Their activities are HTTP calls to the steps in `handlers/internalapi/internal_api.go`, served by `course-api` on an internal listener that is never published to the host (ADR-0039); each step runs the service method in one transaction. Every change that publishes an event is a workflow: step 1 is the existing service transaction inside `eventflow.Run` (its result is stored in `course.flow_results`, so a Temporal retry returns the committed result instead of changing the data twice), step 2 is a detached publish with no attempt limit. A rejection ("course full") is returned to the handler with its original status and code; with Temporal unreachable a write answers 503 within 5 s. Costs: Temporal is now in the write path of enrollment and progress, and a long Kafka outage under load accumulates pending publishes in Temporal's database (not measured). ADR-0036 and ADR-0037.

## Jobs (course-worker, Asynq on the low queue)

| Job | Interval config |
|---|---|
| stale-publish reconciliation (ADR-0028) | `JOBS_RECONCILE_PUBLISHES_INTERVAL` (1 m) |
| enrollment-count reconciliation | `JOBS_ENROLLMENT_COUNT_INTERVAL` (1 h) |
| search-index and cache repair (ADR-0025 amendment): re-derives `course_search_index` rows and `course:detail:*` entries from Postgres; details in `services/course/README.md` | `JOBS_REPAIR_DERIVED_INTERVAL` (15 m) |
| idempotency-key pruning | `JOBS_IDEMPOTENCY_PRUNE_INTERVAL` (1 h) |
| `flow_results` pruning (`jobs.PruneFlowResults`) | `JOBS_PRUNE_INTERVAL` (1 h, shared); a fixed 7-day retention in `jobs/jobs.go` (`FLOW_RESULTS_RETENTION` is validated but not read yet) |
| `processed_events` pruning | `JOBS_PRUNE_INTERVAL`; `PROCESSED_EVENTS_RETENTION` (default 336h = 14 d) |

`PROCESSED_EVENTS_RETENTION` comes from `libs/config` (`cfg.Jobs.ProcessedEventsRetention`; zero, negative or unparsable stops startup). Keep it longer than the Kafka topic retention and than the longest wait before a parked event is replayed, or a late duplicate is applied twice.

## Layout

Folders are by role first, then by subject (course, enrollment, progress, certificate). Each subject has the same set of packages, so a reader finds any piece in the same place for every subject.

```
core/course/
├── cmd/course-api/, cmd/course-worker/   entry points: main.go, wiring and the Dockerfile
├── controllers/v1/<subject>/             routes: which URL, which middleware, which handler
├── handlers/v1/<subject>/                HTTP handlers: bind the request, call the service, write the response
├── handlers/internalapi/                 the internal routes the orchestrator calls (ADR-0039)
├── services/<subject>/                   business logic, one file per area (course: course, module, lesson, publish, catalogue, assets, repair, reconcile)
├── repository/<subject>/                 database access, one file per table group
├── consumers/<subject>/                  Kafka consumers (course-instructor-mirror, enrollment-course-archival, certificate-issuer)
├── jobs/                                 scheduled jobs (run by course-worker on Asynq)
├── clients/objectstore/                  S3/MinIO client for upload URLs and VerifyAssets
├── domain/                               business types and the event payloads, a file per subject
├── api/v1/                               request and response JSON types, a file per subject
├── mappers/                              domain to api/v1 conversions
└── test/                                 shared test packages: <subject>test (seed helpers, exported), flowtest (the flows in process), miniotest (MinIO container), securitytest and schemaisolation (cross-cutting suites)
```

Dependencies point one way: controllers → handlers → services → repository → domain. No subject imports another subject's packages (`.golangci.yml`, depguard). Each subject's README is in `services/<subject>/README.md`. Tests sit beside the code they test (HTTP tests in `handlers/v1/<subject>`, consumer tests in `consumers/<subject>`, the rest in `services/<subject>`); the seed and request helpers they share are exported from `test/<subject>test`.

## Run

```
go run ./core/course/cmd/course-api
go run ./core/course/cmd/course-worker
docker build -f core/course/cmd/course-api/Dockerfile .
docker build -f core/course/cmd/course-worker/Dockerfile .
```

Config is `libs/config` (see `env.example`). The worker needs Postgres, Redis and the Kafka brokers at start-up (it exits with a message naming the missing piece; it needs no Schema Registry, since it publishes nothing), and optionally MongoDB (`MONGO_URI`, dead-letter parking). Temporal is a lazily dialled client, so a Temporal outage fails only the handler or the tick that starts a workflow. MinIO (`VerifyAssets`) is `course-api`'s concern: the step runs there.

## Tests

`go test ./...` (unit) and `go test -race -tags=integration -count=1 ./...` (Docker: Postgres, Redis, Kafka, MongoDB, MinIO, all through `libs/testenv`). Service tests run as the real role: `env.DB = env.ServiceDB(t, "course")`, so a test that touched another schema, or an unqualified table of another service, would fail. The cross-service paths (events reaching notification, one trace across the pipeline, publish through a real Temporal) are container E2E tests, not in this module.
