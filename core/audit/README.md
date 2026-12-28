# core/audit

The audit service (`docs/plans/microservices-split.md` §2, §4.1; ADR-0031). One Go module, two binaries:

| Binary | Does | Port |
|---|---|---|
| `audit-worker` | the `audit-archiver` consumer: archives every event except `resync.*`, writes `audit_log`, parks its own failures | no API; internal listener (`METRICS_HTTP_ADDR`, host 9116) |
| `audit-api` | admin surface: failed events (list, inspect, **replay by republish**) and the audit log (list) | 8080 in the container, host 8093; internal listener host 9104 |

It owns the MongoDB store (`events` archive, `audit_log`, `failed_events`). The archive keeps 90 days (TTL index on `occurred_at`) and `audit_log` 120 days (on `at`). `failed_events` keeps nothing forever (see [Retention of failed events](#retention-of-failed-events)). It has **no Postgres tables**; Redis (the auth Redis) is used by `audit-api` only to read the caller's authorization entry (role and status) on each request (ADR-0042).

## Why it is its own service

- It is the one consumer of **every** topic (and its retry topic), so it belongs to no domain service.
- It owns the Mongo store. Other services park their failures into it through `libs/mongostore`, and nothing else writes the archive.
- **Replay must not import other services' handlers.** The old worker's `Replayer` re-invoked consumers' handlers by name, which forced the replaying binary to link `course`, `analytics` and `notification`. Replay is now a republish to `retry.<consumer>`, so the audit service needs no handler and no other service's code.

**Alternative considered and rejected: each service owns its own dead letters** (a `failed_events` store and replay endpoint per service). It would give every service a Mongo dependency and an admin surface, scatter the operator's view across five APIs, and still need a shared "audit the replay" story. One owner with one view, fed through a shared library, is smaller. The price is one more service and the dependency of every parking service on the shared Mongo; both are accepted in the design.

## Routes (`audit-api`, admin role only)

| Route | Answers |
|---|---|
| `GET /api/v1/admin/failed-events` | parked records, newest first, keyset-paged |
| `GET /api/v1/admin/failed-events/{event_id}` | every record parked for the event, with payloads |
| `POST /api/v1/admin/failed-events/{event_id}/replay` | `202` (see below) |
| `GET /api/v1/admin/audit-log` | audit records, newest first. Query: `actor` (a user id or `system`), `resource` (an id), `from` and `to` (RFC 3339 time or date; `from` inclusive, `to` exclusive), `cursor`, `limit`. Backed by `mongostore.ListAudit`; `503` while MongoDB is down |

## What is audited

`audit_log` gets: role changes, course publish, archive, unarchive and delete, publish failures, an admin's category delete (`course.category_deleted`, resource `category`), certificates issued, an instructor removing a student (`enrollment.student_withdrawn` with reason `removed`; a student's own withdrawal and the withdrawals that an archive, delete, suspension or account deletion cause are not audited, the cause is), and admin replays. `resync.*` events are not archived (they are repair copies of state the domain events already archived). A category delete runs as `DeleteCategoryWorkflow` since the owner's decision on DR-031, so its event is audited like the other admin actions.

## Replay is republish

`POST /api/v1/admin/failed-events/{event_id}/replay`, for every parked record of the event (one per consumer that parked it):

1. Load the record. Already `replayed`: a clean no-op, answered `202` with `replayed=false` and status `already_replayed`. Unknown event id: `404`. A job record, or a record for a consumer not in `libs/kafka/topics.Consumers()`, is refused (`422`, step 2) whatever its age.
2. An event older than 89 days (by its `occurred_at`, else its first failure; `mongostore.ReplayLimit`) is not replayed: `409 replay_too_old`, nothing produced, the record stays parked until it expires, because the consumers' tombstones (90 days) would be gone when it arrives. Workflow records are not judged by the event's age (see below).
3. Rebuild the event from what was stored when it was parked and **refuse** (`422 replay_refused`, nothing produced, record stays parked, audited) if it cannot be decoded or encoded for a retry: unknown or missing event type (this includes the archiver's stand-in for an undecodable Kafka record), no schema id or version, payload that does not match its schema, malformed ids, or a consumer that is not in `libs/kafka/topics.Consumers()` (nobody reads its retry topic, so producing and marking would lose the event silently). Finding B-01: a replay never applies garbage.
4. Encode with `eventbus.EncodeForRetry` and produce with `Publisher.PublishRetry` to `retry.<consumer>`; it returns after the broker's ack. A produce failure leaves the record parked and answers `503` with no detail. A successful replay answers `202` (the retry record is queued, not yet applied).
5. **Only then** `MarkReplayed` (one conditional update) and append an `audit_log` entry (`failed_event_replayed`: the admin's user id from the verified token, event id, consumer, outcome). An audit write failure does not undo the replay: it is logged at error level and counted (`admin.AuditFailures()`).

**Job records.** An Asynq job that used its retries is also parked in `failed_events` by the worker that ran it (consumer `job:<task type>`, event type `asynq.job_failed`, the task id as aggregate id; RFC §6.9, ADR-0031 amendment 2026-12-01). The list and show routes return it like any record; a replay is refused (`422 replay_refused`, record stays parked), because it is not an event and the job runs again on its next schedule.

**Workflow records** (owner decision 2026-12-19). The course side of a role change (`RoleChangeCourseStepsWorkflow`, run by the orchestrator) parks itself when a course stays held for an hour (60 tries, one a minute): the orchestrator worker writes a record with consumer `workflow:RoleChangeCourseStepsWorkflow`, event type `temporal.workflow_parked`, the task queue as topic, the user as aggregate and the workflow input as payload, plus an `audit_log` entry `course_steps_parked` (actor `system`, resource the user) that says how many courses are still live, or still archived. A replay of such a record is not a republish: audit-api starts the workflow again (`replay.WithWorkflows`, the lazy Temporal client of `libs/temporal`, payloads encrypted like every other) under the user's course-side id `role-change-courses-<user>`, on the stored queue, with the stored input; then marks the record (start, then mark; outcome `workflow_id`; Temporal unreachable is `503` with status `start_failed`, record parked; a mark failure after the start is `started_not_marked`). A replay never joins an open run: if a course side is still open under that id (the parked run still closing, a newer change's, or a concurrent replay's), nothing is started or marked and the answer is `409 replay_workflow_running` (status `already_running`); the record stays parked for a later replay. Concurrent replays share the id, so exactly one starts the run. The rerun is safe: every course step stops on a seq older than the user's newest, so it never undoes a newer change. If the rerun parks again, the same record goes back to `parked`. Any other workflow type is refused (`422`). A workflow record is not bound by the 89-day event limit (the rerun works on the current state and no tombstone judges it), but it does expire: 89 days after it last parked it is `409 replay_too_old` and is deleted (below).

The replay runs as the admin who asked for it: audit-api puts the admin's user id on the start (`eventflow.WithActor`), so the events the rerun writes carry that admin as their `actor_id`, not `system`.

**One answer per call.** An event can have several records (one per consumer). If the call replayed any of them the answer is `202` with `replayed=true` and every record's outcome (`replayed`, `already_replayed`, `refused`, `too_old`, `already_running`); `409` and `422` are only for a call that replayed nothing.

**Mail older than 29 days is not sent on replay.** `notification-dispatcher` queues no mail for an event older than its delivery retention less a day (`deliveryservice.Retention`, 30 days: past that a mail could be sent twice, and it is stale anyway). A replay of such an event still updates the recipient copy and answers `replayed`; the skipped mail is logged at warn (`mail not queued, the event is older than the delivery retention`, with the event id) and counted (`dispatcher.StaleSkipped()`).

The consuming service's own consumer group reads `retry.<consumer>` through its normal idempotent path (the handler in one transaction, idempotent by its own keys), in `libs/eventbus`.

### The ordering argument (produce, then mark)

The two writes are in different systems, so one can fail between them. Produce-then-mark makes every such failure harmless:

| Failure | State | Consequence |
|---|---|---|
| produce fails | parked, nothing sent | `503`, retry the call; nothing lost |
| crash or Mongo error after the ack, before the mark | parked although sent | a second replay produces again; the consumer's own keys absorb the duplicate; nothing lost, nothing applied twice |
| (mark-then-produce, rejected) crash after the mark | `replayed` but never sent | **silent loss** |

Guarantee under N concurrent replays of one record: exactly one caller reports `replayed` (the mark is one conditional update), the others `already_replayed`; the retry record is produced at least once and at most N times (a racing caller may produce before it learns it lost the mark); the consumer applies the event once whatever the count; a call that starts after the mark produces nothing. Tests assert exactly this (`replay/replay_test.go`, `integration/`).

## Retention of failed events

`failed_events` holds payloads with personal data (email, full name), so no record is kept forever (DR-042, accepted by the project owner on 2026-12-22, built as described):

| Record | Expires | How |
|---|---|---|
| replayed | 7 days after the replay (`mongostore.ReplayedRetention`) | TTL index on `replayed_at`, partial on `status=replayed`. Parking it again unsets `replayed_at`, so a re-parked record stays. The replay is in `audit_log` (120 days). |
| parked, consumer or job (`job:<type>`) | 89 days after the event occurred, or after its first failure when the event time is missing (`mongostore.ReplayLimit`): when it can no longer be replayed | `audit-worker` deletes it, at start and hourly |
| parked, workflow (`workflow:<type>`) | 89 days after it last parked (`mongostore.WorkflowParkRetention`) | `audit-worker` deletes it, at start and hourly |

The rule is one function, `mongostore.FailedEvent.ExpiresAt`, used by both the replay (`409 replay_too_old` past it) and the delete (`mongostore.ExpireFailedEvents`). Each deleted record first gets an `audit_log` entry: actor `system`, action `failed_event_expired`, resource type `failed_event`, resource id the event id, and the consumer, event type, attempts and failure times (never the payload). The entry is written once per record and parking (`AppendAuditOnce`), so a delete that fails after its entry is retried on the next run without a second entry. The delete only removes a record still parked with the same last failure, so a workflow record parked again meanwhile is kept. Several `audit-worker` replicas may run it at once. A record past its limit is kept at most an hour longer. There is no discard route: an operator who must remove a record sooner has no API for it (DR-042 says how to add one).

## Auth and errors

Admin role only, through `libs/auth`: the role and status are read from the auth Redis on the request; a missing entry is `401 auth_entry_missing`, a Redis error is `503`. Errors are `{code, message, details}`. Router hardening as the other services (body cap, headers, request id, no CORS). `/metrics` is never on the API port. Public `/health/live` and `/health/ready` on the API port.

## Readiness (judgement, unverified against any orchestrator)

- `audit-api`: Redis fatal (without it no token can be checked); MongoDB and Kafka non-fatal (`degraded`, 200): the routes answer 503 while MongoDB is down, replay answers 503 while Kafka is down (or, for a parked workflow, while Temporal is down: the client is lazy and is not a readiness check), nothing crashes.
- `audit-worker`: Kafka fatal (without it the service does nothing); MongoDB non-fatal (events wait in Kafka, the archiver retries then parks).
- MongoDB connects in the background with capped backoff (`store.Wiring`); neither process waits for it or exits because of it.

## Layout

`archive` (archiver handler, audit list), `deadletter` (park sink), `replay` (republish), `admin` (HTTP), `store` (lazy Mongo), `cmd/audit-api`, `cmd/audit-worker` (each loads its configuration with `config.LoadWith` in its `wire.go`), `integration` (Kafka + Mongo tests).

## Open items and known gaps

- **Configuration.** Each binary's `loadConfig` (`cmd/*/wire.go`) is one `config.LoadWith` call: `audit-api` asks for Redis, JWT, the Kafka brokers and MongoDB; `audit-worker` for the Kafka brokers and MongoDB. The brokers-only group (`KafkaBrokers`) exists because neither binary talks to the Schema Registry. No `POSTGRES_*`, `MINIO_*` or `SCHEMA_REGISTRY_URL` is needed.
- No `kafka_consumer_lag` gauge for the archiver and no Prometheus series for audit-write failures (a process counter and an error log only).
- Not verified: behaviour on a multi-broker cluster, MongoDB auth/TLS, a real Schema Registry (tests use the stand-in), orchestrator probe behaviour.

## Consumer

`audit-worker` runs `eventbus.NewStreamConsumers` over `archive.Handlers`: the mode of `libs/eventbus` with no Postgres transaction. The archiver is idempotent by event id in MongoDB (first write wins, `AppendAuditOnce`), which is what makes at-least-once delivery and a replay through `retry.audit-archiver` safe; the old `consume` package, a copy of the consumer loop, is gone.

## Tests

`go test ./...` (replay and archive unit tests, no Docker). `go test -race -tags=integration ./...` (Docker: MongoDB, Kafka, Redis, and Postgres only for the downstream consumer group in `integration/`): admin HTTP matrix and adversarial reproducers, archiver end to end (every event type, source, idempotency, restart), the archiver's own parked failure replayed through `retry.audit-archiver`, undecodable refusal, replay applied once by a real consumer group, produce failure, concurrent replay, and the two binaries wired with an unreachable MongoDB.
