# core/orchestrator

`orchestrator-worker` hosts every Temporal workflow and activity of the system (ADR-0039): the **publish flow**, the **course flows** (enroll, withdraw, complete lesson, archive, issue certificate) and the **identity flows** (activate user, change role, update profile, bootstrap admin). It owns no data and has **no database access**: its activities are HTTP calls to the steps the course and identity services expose on their internal APIs (`core/course/handlers/internalapi`, `core/identity/internalapi`), and it is the only process that publishes the events those steps describe to Kafka (`scripts/check-orchestrator-only.sh`).

## What runs here

- **`cmd/orchestrator-worker`**: three Temporal workers on one client.
  - *publish-flow worker* (`TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, default `publish-flows`): `PublishCourseWorkflow`, `ReleasePublishWorkflow`, the detached `PublishEventWorkflow` their events are handed to, and the steps (`activities.Publish`), each a call to `course-api`'s internal listener. Concurrency cap `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`.
  - *course-flow worker* (`TEMPORAL_COURSE_TASK_QUEUE`, default `course-flows`): `EnrollWorkflow`, `WithdrawWorkflow`, `CompleteLessonWorkflow`, `ArchiveCourseWorkflow`, `IssueCertificateWorkflow`, the detached `PublishEventWorkflow` (a child runs on its parent's queue) and the steps (`activities.Course`), each a call to `course-api`'s internal listener. `course-api` starts them, and `course-worker` starts the certificate and the stale-publish ones; neither runs a worker.
  - *publish worker* (`TEMPORAL_PUBLISH_TASK_QUEUE`, default `publish-events`): the Kafka publish activity and nothing else, with its own cap (`TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES`). A Kafka outage keeps its attempts here, so it cannot take the slots of the steps that call the services.
- **`workflows`**: the workflow definitions, one package per area: `workflows/publish` (`PublishCourseWorkflow`, `ReleasePublishWorkflow`; see its README), `workflows/course` (enroll, withdraw, complete lesson, archive, issue certificate) and `workflows/identity` (activate user, change role, update profile, bootstrap admin), each with its replay and behaviour tests. Their names, ids and input types stay in `libs/contracts`, which the services also import.
- **`activities`**: the publish steps (`Publish`) and the course flow steps (`Course`) as HTTP clients (`libs/internalapi`). The publish steps are Start, Validate, VerifyAssets, BuildOutline, Promote and Release (schema redesign); the workflows that call them are in `workflows/`. A refusal (4xx) of a step is a non-retryable rejection with its status and code; a 5xx or a network error is retried by the workflow's policy.
- **MongoDB** is used for dead-letter parking of an event that cannot be published (optional, ADR-0031). MongoDB is not Postgres; it was already where failed events are parked.

## What it must never have

No Postgres, no Redis, no driver, no connector package. `scripts/check-link-graph.sh` fails if the binary links a Postgres driver (`jackc/pgx`, `gorm.io/driver`), `libs/db`, `libs/cache`, the root of `libs/infra`, a Redis client or any service module, and `graph_test.go` fails the same way in a plain `go test`. A self-test in `scripts/test-guards.sh` proves the rule catches an import of `libs/db`.

`gorm`'s core types do reach the binary through `libs/eventing` and `libs/eventbus` (the same way they reach `audit-worker`); without a driver and the connectors above they cannot open a connection. Splitting those two libraries so no `gorm` package is linked at all is a follow-up.

## Configuration

| Variable | Meaning |
|---|---|
| `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL` | required: where events go |
| `TEMPORAL_PAYLOAD_KEY` (+ `_KEY_ID`, `_PREVIOUS_KEYS`) | required: the payload codec (ADR-0038) |
| `INTERNAL_API_<SERVICE>_SIGNING_KEY` (+ `_KEY_ID`) for `COURSE` and `IDENTITY` | required: each service's own key; the token of a call is signed with the key of the service it goes to and bound to the request (method, path, body hash, flow identity headers, actor) |
| `INTERNAL_API_COURSE_URL`, `INTERNAL_API_IDENTITY_URL` | required: the internal listeners, e.g. `http://course-api:8191`; no path, query or credentials |
| `INTERNAL_API_TIMEOUT` | one call, default `20s` (below the 30 s activity limit) |
| `TEMPORAL_COURSE_TASK_QUEUE`, `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, `TEMPORAL_PUBLISH_TASK_QUEUE`, `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, `TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES` | the three queues and the two pools (a queue must be served by a worker that registers all its workflow types) |
| `MONGO_URI` | optional: dead-letter parking |

`/metrics`, `/health/live` and `/health/ready` are on the internal listener (`METRICS_HTTP_ADDR`, host port 9117 in compose). Kafka, Temporal and the course internal API are non-fatal readiness checks.

## Tests

`go test -race ./...` needs no Docker: the activities against a fake course service, the whole publish workflow and each course flow (success, refusal, retry, event hand-off) over HTTP in Temporal's test environment, the worker registration, and the module-graph guard. The steps themselves are tested against Postgres in `core/course/services/course`.
