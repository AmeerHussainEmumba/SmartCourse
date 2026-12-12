# services/orchestrator

`orchestrator-worker` hosts the Temporal workflows and activities of the **publish flow** (ADR-0039). It owns no data and has **no database access**: its activities are HTTP calls to the steps the course service exposes on its internal API, and it publishes the events those steps describe to Kafka.

## What runs here

- **`cmd/orchestrator-worker`**: two Temporal workers on one client.
  - *publish-flow worker* (`TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, default `publish-flows`): `PublishCourseWorkflow`, `ReleaseStalePublishWorkflow`, the detached `PublishEventWorkflow` their events are handed to, and the steps (`activities.Publish`), each a call to `course-api`'s internal listener. Concurrency cap `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`.
  - *publish worker* (`TEMPORAL_PUBLISH_TASK_QUEUE`, default `publish-events`): the Kafka publish activity and nothing else, with its own cap (`TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES`). A Kafka outage keeps its attempts here, so it cannot take the slots of the steps that call the services.
- **`activities`**: the publish steps as HTTP clients (`libs/internalapi`). Same activity names and DTOs as before; the workflow code in `libs/contracts/publishflow` is unchanged.
- **MongoDB** is used for dead-letter parking of an event that cannot be published (optional, ADR-0031). MongoDB is not Postgres; it was already where failed events are parked.

## What it must never have

No Postgres, no Redis, no driver, no connector package. `scripts/check-link-graph.sh` fails if the binary links a Postgres driver (`jackc/pgx`, `gorm.io/driver`), `libs/db`, `libs/cache`, the root of `libs/infra`, a Redis client or any service module, and `graph_test.go` fails the same way in a plain `go test`. A self-test in `scripts/test-guards.sh` proves the rule catches an import of `libs/db`.

`gorm`'s core types do reach the binary through `libs/eventing` and `libs/eventbus` (the same way they reach `audit-worker`); without a driver and the connectors above they cannot open a connection. Splitting those two libraries so no `gorm` package is linked at all is a follow-up.

## Configuration

| Variable | Meaning |
|---|---|
| `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL` | required: where events go |
| `TEMPORAL_PAYLOAD_KEY` (+ `_KEY_ID`, `_PREVIOUS_KEYS`) | required: the payload codec (ADR-0038) |
| `INTERNAL_API_SIGNING_KEY` (+ `INTERNAL_API_KEY_ID`, `INTERNAL_API_PREVIOUS_KEYS`) | required: signs the service tokens |
| `INTERNAL_API_COURSE_URL` | required: the course internal listener, e.g. `http://course-api:8191` |
| `INTERNAL_API_TIMEOUT` | one call, default `20s` (below the 30 s activity limit) |
| `TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, `TEMPORAL_PUBLISH_TASK_QUEUE`, `TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES` | the two queues and the publish pool |
| `MONGO_URI` | optional: dead-letter parking |

`/metrics`, `/health/live` and `/health/ready` are on the internal listener (`METRICS_HTTP_ADDR`, host port 9117 in compose). Kafka, Temporal and the course internal API are non-fatal readiness checks.

## Tests

`go test -race ./...` needs no Docker: the activities against a fake course service, the whole publish workflow over HTTP in Temporal's test environment, the worker registration, and the module-graph guard. The steps themselves are tested against Postgres in `services/course/internalapi`.
