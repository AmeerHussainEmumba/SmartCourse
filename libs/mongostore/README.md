# libs/mongostore

MongoDB archive, audit log and failed-event parking (ADR-0031, ADR-0004, RFC §5.4, §6.9).

Status: implemented for Week 3 (`docs/plans/week-3.md`, section 4a). ADR-0031 was accepted by the project owner on 2026-11-26. Used by the audit service (`audit-worker`: the archiver; `audit-api`: failed-event list, get and replay; packages `core/audit/{archive,deadletter,replay,admin,store}`, ADR-0034), as the dead-letter sink of the services that consume events (`course-worker`, `notification-worker`, `analytics-worker`), of `orchestrator-worker` (an event the publish step gives up on) and of `identity-worker` (an Asynq job that used its retries) and by `analytics-api` (failed-events metric). Mongo is the audit service's own store; the other services only park into `failed_events`. See ADR-0031's implementation notes and ADR-0033/0034. Phase 4 additions: replay metadata on parked events, `AppendAuditOnce`, `SummarizeFailed`.

Driver: `go.mongodb.org/mongo-driver/v2` v2.10.0 (Apache-2.0, pure Go, no cgo). Tests run against `mongo:7` through `libs/testenv.SetupMongo`.

## What is here

| API | Purpose |
|---|---|
| `Open(ctx, Config)` / `Ping` / `Close(ctx)` | Connect, verify, create indexes; health check; shutdown bounded by the caller's context |
| `ArchiveEvent`, `GetEvent` | `events`: 90-day archive (TTL on `occurred_at`), keyed by `event_id` (stored as `_id`), with `schema_id` so old events stay interpretable (RFC §6.8) |
| `ListAudit` | `audit_log` read for `GET /admin/audit-log`: filter by actor, resource, time range; newest first, keyset-paged |
| `AppendAudit` | `audit_log`: append-only, 120-day TTL on `at`; there is no update or delete in this package |
| `ParkFailedEvent` | `failed_events`: give up on an event without blocking the stream. An Asynq job that used its retries is parked the same way with `JobParkInput` (consumer `job:<task type>`; not replayable); a Temporal workflow that parked itself with `WorkflowParkInput` (consumer `workflow:<workflow type>`; audit-api replays it by starting the workflow again) |
| `ListFailedEvents`, `GetFailedEvent` | Operator views; the list omits payloads, `GetFailedEvent` returns them |
| `MarkReplayed` | `parked -> replayed`, exactly once |
| `CountFailedSince` | Feeds the "Failed Events / Workflow Issues" metric (RFC §9.1) |

## Semantics

- **Archive is idempotent, first write wins.** `ArchiveEvent` returns `inserted=false` for an id that exists and does not overwrite it. A redelivered event is harmless. The archive keeps `EventRetention` (90 days, TTL index on `occurred_at`); `audit_log` keeps `AuditRetention` (120 days, on `at`). `failed_events` keeps nothing forever (DR-042, accepted by the project owner on 2026-12-22): a replayed record expires `ReplayedRetention` (7 days) after its replay (TTL index on `replayed_at`, partial on `status=replayed`); a parked record expires at `FailedEvent.ExpiresAt` (a consumer or job record `ReplayLimit`, 89 days, after its event, else its first failure; a workflow record `WorkflowParkRetention`, 89 days, after it last parked), and `ExpireFailedEvents` deletes it after an `audit_log` entry (actor `system`, action `failed_event_expired`, no payload; once per record and parking). `audit-worker` runs it hourly.
- **Parking is idempotent per `(event_id, consumer)`**, enforced by a unique index plus an upsert. Repeated or concurrent parking appends to `errors` and adds to `attempts`; it never creates a second document. The error history keeps the newest `MaxErrorHistory` (100) entries; `attempts` stays the true total. The payload comes from the first parking.
- **`MarkReplayed` is one conditional update** (`status = parked`). Of any number of racing callers exactly one gets `true`; later callers get `false, nil`; an unknown event is `ErrNotFound`. If a replayed event fails again, `ParkFailedEvent` moves it back to `parked` and clears `replayed_at`, so it can be replayed again.
- **Replay itself is not done here.** `audit-api` replays by republishing to `retry.<consumer>` through `libs/eventbus` (produce first), then calls `MarkReplayed`: a crash in between leaves the record parked, and a second replay is absorbed by the consumer's own keys (ADR-0034).
- **Pagination is a keyset on the immutable document id**, newest created first. Pages do not skip or repeat items when documents are parked, replayed or re-parked during the walk. Events created after the walk began are newer than the cursor and are not visited.
- **Limits.** Payloads over `MaxPayloadBytes` (15 MiB) fail with `ErrPayloadTooLarge` before any I/O (MongoDB's document limit is 16 MiB). Page size defaults to 50, max 500.
- **Indexes** are created by `Open` on every start (idempotent): RFC §5.4's indexes, a unique `(event_id, consumer)` on `failed_events`, `(status, _id)` / `(status, last_failed_at)` for listing, counting and expiry, `(status, occurred_at)` for expiry, and the replayed-record TTL on `replayed_at`. Unlike RFC §5.4's `resolved_at`, the implementation uses `status` and `replayed_at` (per the Week 3 brief). Verify with the RFC owner.
- `Config.URI` may hold credentials: never log it. The package does not.

## What a MongoDB outage means for callers

Every operation takes a context and also applies `Config.OpTimeout` (default 5 s), and server selection gives up after `ServerSelectionTimeout` (default 3 s). With MongoDB down, calls return an error within those bounds, wrapped with `mongostore:` context; they do not hang and do not panic. A `nil` or closed `Store` returns `ErrClosed`.

Per ADR-0004 and ADR-0031, MongoDB is off every synchronous user path, so callers must treat these errors as degradation, not failure of the request:

- **Archiver / audit writers**: retry with backoff or leave the event unacknowledged so it is redelivered; `ArchiveEvent` is safe to repeat.
- **Consumers that cannot park**: do not drop the event. Keep it retryable (do not advance past it) or surface it loudly; parking is the only record that it was given up on. Decided (ADR-0031, amendment 2026-11-27): when the sink refuses a record, `libs/eventbus` holds that record and retries, the partition stalls behind it, and the alert `DeadLetterRecordHeld` (held for 5 minutes, severity page) makes the stall visible. Not exercised against a live Prometheus during a real MongoDB outage.
- **Admin failed-events view and the failed-events metric**: show unavailable or stale, not zero.
- **Readiness**: use `Ping` for a readiness probe if the service should report degraded; do not make API readiness depend on it unless the owner decides so.

## Not verified

- Behaviour on a replica set or sharded cluster (tests use a single standalone container; no multi-document transactions are used).
- Behaviour under MongoDB authentication and TLS (tests use an unauthenticated container).
- Throughput; no benchmarks were run.
