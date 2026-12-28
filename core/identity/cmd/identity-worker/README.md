# core/identity/cmd/identity-worker

Identity's background process. `main.go` is `runtime.Main("identity-worker", wire, ...)`. It hosts no Temporal worker and publishes no event: the orchestrator runs the identity workflows.

| Component | What |
|---|---|
| `jobs` | The Asynq servers and scheduler (`identity:` queues):<br>- `identity:send-link` (critical queue) sends a verification or reset mail over SMTP; a permanent SMTP refusal is not retried. A job that fails for good is deleted at once, not archived, and parked redacted (the kind of link only, no token, no address). Without `SMTP_HOST` the critical queue gets no server and the jobs wait in it;<br>- `identity:cleanup-signups` and `identity:restart-activations` (every `JOBS_PENDING_USERS_INTERVAL`; the restart sets the `identity_pending_users_stale` gauge to the users it found stuck);<br>- `identity:sweep-archived-links` (every minute) deletes archived `identity:send-link` tasks, which Asynq can still archive without the handler after a lease expiry (worker killed, Redis lost longer than the lease) or a `CancelProcessing`; other archived tasks are kept;<br>- `identity:prune-sessions`, `identity:prune-reset-links` and the `flow_results` prune (every `JOBS_PRUNE_INTERVAL`). |
| `temporal` (readiness only) | A lazily dialled client the restart job starts `ActivateUserWorkflow` with. An outage fails that job's tick; it is shown as degraded, never unready. |
| `mongo` | Optional dead-letter parking of a job that used its whole retry budget (`MONGO_URI`). |

Internal listener `METRICS_HTTP_ADDR` (`:9100`): `/metrics`, `/health/live`, `/health/ready`. Postgres and Redis are fatal; `temporal` is non-fatal. Connects as `svc_identity`.

Tests:
- `wire_test.go`: the pools, the job handlers, the link mail on the critical queue.
- `wire_integration_test.go`: real Postgres and Redis through `runtime.Run`. An enqueued cleanup deletes an expired signup, the prune runs, and an unreachable Temporal is degraded.
- `deadletter_test.go`: the parking sink.

## Configuration

**Required:** `POSTGRES_DSN` (`svc_identity`), `POSTGRES_SEARCH_PATH=identity,public`, `REDIS_AUTH_ADDR`, `REDIS_QUEUES_ADDR`, `REDIS_CACHE_ADDR`, `TEMPORAL_PAYLOAD_KEY`.

**Optional:** `SMTP_*` (without `SMTP_HOST` the link mails stay queued), `APP_PUBLIC_URL` (where the links point), `TEMPORAL_*`, `ASYNQ_*`, `JOBS_PENDING_USERS_INTERVAL`, `JOBS_PRUNE_INTERVAL`, `METRICS_HTTP_ADDR`, `OTEL_*`, `MONGO_URI`.
