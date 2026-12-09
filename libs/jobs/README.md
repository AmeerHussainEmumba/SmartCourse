# libs/jobs

The shared plumbing for a service worker's scheduled jobs. A `Job` is a name, a cron spec and a function; `Register` schedules it on the asynqx scheduler (one task per tick across all replicas) and installs its handler on the low queue.

Housekeeping every service worker needs is here: `PruneFlowResults`, `PruneIdempotencyKeys` and `PruneProcessedEvents`. `PruneFlowResults` deletes `flow_results` rows (the stored results of workflow database steps, `libs/eventflow`) older than a retention that must exceed Temporal's workflow retention. Each prunes the table in the schema of the connection it is given, so a service passes its own connection (its own role and search path). Reconciliations that belong to one service are built by that service with `Job` and `RunnerJob`.

**Used by** the four workers that run scheduled jobs: `identity-worker` (`PruneFlowResults`), `course-worker` (`PruneFlowResults`, `PruneIdempotencyKeys`, `PruneProcessedEvents` plus its own reconciliations), `analytics-worker` and `notification-worker` (`PruneProcessedEvents` plus their own jobs). The audit binaries run none.

Every job must be safe to run twice or from two replicas at once.
