# libs/temporal

`Connect` builds a Temporal client with `client.NewLazyClient`, not `client.Dial` — it never fails at boot because Temporal is unreachable, only an actual publish call would (ADR-0009: "Temporal down means publishing unavailable — though nothing else is affected").

Its own package, apart from `libs/infra`, so that binaries that never touch Temporal (for example `services/identity/cmd/identity-api` and `services/analytics/cmd/analytics-api`) don't link the Temporal SDK. Importers: `services/course/cmd/course-api` (to start the publish workflow), and `services/course/cmd/course-worker` (the worker that runs the publish workflow and its activities); `test/e2e` imports it in tests. `tools/seed` does not (it drives the HTTP APIs). `scripts/check-link-graph.sh` enforces the no-Temporal rule for the other binaries, including the identity and analytics APIs.

## Testing

No dedicated test file — nothing here beyond constructing the client.

## Observability

`Observe(Observability{Tracing, Metrics})` before `Connect` adds interceptors to every client built afterwards (workers built on a client inherit them): the OpenTelemetry tracing interceptor and a counter for `workflow_started/completed/failed_total`. The counter counts a run when it first executes live on this process; replays after a restart or cache eviction are not counted, and a cancelled run counts as failed. Not verified against a real Temporal server; the tests use the SDK's test environment.

## Queues

The publish workflow and its activities share one task queue: `cfg.Temporal.TaskQueue` (`TEMPORAL_TASK_QUEUE`, default `course-publish`, `services/course/publishflow.TaskQueue`). `course-api` starts the workflow on it and `course-worker` polls it for the workflow and its activities. `Connect` builds the client only; each worker names its queue.
