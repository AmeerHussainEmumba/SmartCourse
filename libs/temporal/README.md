# libs/temporal

`Connect` builds a Temporal client with `client.NewLazyClient`, not `client.Dial` — it never fails at boot because Temporal is unreachable, only an actual flow start would. Since ADR-0037 every write that publishes an event (registration, enrollment, progress, publishing) is a Temporal workflow, so "Temporal down" now means those writes answer 503 (workflow start is bounded to 5 s, `eventflow.StartTimeout`); reads and everything that does not start a flow are unaffected.

Its own package, apart from `libs/infra`, so that binaries that never touch Temporal (`analytics-api`, `analytics-worker`, `notification-worker`, `audit-*`) don't link the Temporal SDK. Importers: `services/course/cmd/course-api` and `services/identity/cmd/identity-api` (to start flows), `services/identity/cmd/identity-admin` (the bootstrap flow), and `services/course/cmd/course-worker` and `services/identity/cmd/identity-worker` (the workers that run the workflows and their activities); `test/e2e` imports it in tests. `tools/seed` does not (it drives the HTTP APIs). `scripts/check-link-graph.sh` enforces the no-Temporal rule for the other binaries.

## Testing

No dedicated test file — nothing here beyond constructing the client.

## Observability

`Observe(Observability{Tracing, Metrics})` before `Connect` adds interceptors to every client built afterwards (workers built on a client inherit them): the OpenTelemetry tracing interceptor and a counter for `workflow_started/completed/failed_total`. The counter counts a run when it first executes live on this process; replays after a restart or cache eviction are not counted, and a cancelled run counts as failed. Not verified against a real Temporal server; the tests use the SDK's test environment.

## Context propagation

`Connect` registers `eventflow.ActorPropagator` on every client it builds, so the authenticated user of the request that starts a flow (`eventflow.TemporalRunner.Actor`) reaches the flow's activities and the events keep their `actor_id` (RFC §6.4). It is a client option, so workers built on the client inherit it.

## Queues

Each service has one task queue for its workflows and their activities: `cfg.Temporal.CourseTaskQueue` (`TEMPORAL_COURSE_TASK_QUEUE`, default `course-flows`, `services/course/publishflow.TaskQueue`) and `cfg.Temporal.IdentityTaskQueue` (`TEMPORAL_IDENTITY_TASK_QUEUE`, default `identity-flows`). The API starts a workflow on its service's queue and the worker polls it; `cfg.Temporal.MaxConcurrentActivities` (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, default 16) caps the activities one worker runs at once. `Connect` builds the client only; each worker names its queue.
