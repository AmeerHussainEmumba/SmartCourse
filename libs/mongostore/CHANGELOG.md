# Changelog — libs/mongostore

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Doc (2026-12-22): README records that the project owner accepted DR-042 (failed-events expiry) as built. No code change.
- `ParkFailedEvent` (2026-12-20, PR 7 review): `ParkInput.ParkID` (stored as `park_id`, read back as `FailedEvent.ParkID`) names one parking. A repeat call with the record's last `ParkID` changes nothing, so a retried park neither adds attempts nor pushes another error. A workflow record (`workflow:` consumer) parked again stores its current payload, topic (task queue) and seq instead of the first ones, because the next replay must start the current input. Event and job records are unchanged. Tests: `TestParkFailedEvent_ARepeatedParkIDCountsOnce`, `TestParkFailedEvent_AWorkflowReparkStoresTheCurrentInput`.

- `failed_events` retention (2026-12-20, pre-merge review of PR #70, DR-042): a TTL index on `replayed_at` (partial on `status=replayed`) expires a replayed record after `ReplayedRetention` (7 days); new `FailedEvent.ExpiresAt` / `Expired` (a consumer or job record `ReplayLimit` after its event, else its first failure; a workflow record `WorkflowParkRetention` after it last parked) and `ExpireFailedEvents`, which deletes expired parked records after an `audit_log` entry (`ActionFailedEventExpired`, actor `system`, no payload, once per record and parking). New index `(status, occurred_at)`. The "failed_events has no TTL" note below is superseded. Tests: `TestExpireFailedEvents_DeletesExpiredParkedRecordsWithAnAuditEntry`, `TestFailedEventExpiresAt`, `TestOpenCreatesIndexesIdempotently_WithTheRetentionTTLs`.

- `WorkflowParkInput`, `WorkflowEventID`, `WorkflowConsumerPrefix`, `WorkflowEventType`, `IsWorkflowConsumer` and `WorkflowType` (2026-12-19): record a Temporal workflow that parked itself as a failed-event record (consumer `workflow:<workflow type>`, topic the task queue, payload the workflow input, a UUID event id derived from the type and a key, so parking again updates the same record). audit-api replays it by starting the workflow again. `JobEventID` now shares the name-based UUID helper (same ids as before).

- The event archive keeps 90 days (TTL index on `occurred_at`, `EventRetention`) and `audit_log` 120 days (TTL on `at`, `AuditRetention`); `failed_events` has no TTL. New `ListAudit` with `AuditFilter`, `AuditRecord` and `AuditPage` (newest first, keyset-paged, filter by actor, resource and time range) and an index on `(resource_id, at)`.

- ADR-0037: the stored replay metadata field `OutboxID` (BSON `outbox_id`) is now `Seq` (BSON `event_seq`), the producer's ordering number carried in the `event_seq` record header. Records parked before this change carry the old `outbox_id` key; how replay treats them was not checked (the system is pre-production).
- `JobParkInput`, `JobEventID`, `JobConsumerPrefix`, `JobEventType` and `IsJobConsumer`: record an Asynq task that used its retries as a failed-event record (consumer `job:<type>`, a UUID event id derived from queue and task id). Additive. Tests: `TestJobEventID_IsADeterministicUUID`, `TestJobParkInput`.

- README: current users after the split (audit-worker, audit-api, and the consuming services' dead-letter sinks) and replay-by-republish; the stale `services/worker` references are removed. No code change.

- `Event` gains optional `Topic`, `Key`, `Partition *int32`, `Offset *int64` (the Kafka record an archived event arrived in; stored by `ArchiveEvent` only when set, so partition and offset 0 are kept). Additive. `AppendAudit` (no `event_id`, never deduplicated) is the call for per-attempt administrative records such as a failed-event replay; tests added.

- `ParkInput.History []string`: one message per attempt; when set, each becomes its own error-history entry (numbered 1..n within the parking) instead of a single entry for `Err`. Additive.
- Module created (Week 3 plan, ADR-0026).
- Added `Open`/`Ping`/`Close` with context-bounded timeouts and idempotent index creation (no TTL).
- Added the `events` archive (`ArchiveEvent`, `GetEvent`; idempotent, stores the schema id), `audit_log` (`AppendAudit`) and `failed_events` (`ParkFailedEvent`, `GetFailedEvent`, `ListFailedEvents` with keyset pagination, `MarkReplayed`, `CountFailedSince`).
- Depends on `go.mongodb.org/mongo-driver/v2` v2.10.0 (Apache-2.0).
- Added (Phase 4): `ParkInput`/`FailedEvent` carry replay metadata kept from the first parking (`OutboxID`, `SchemaID`, `SchemaVersion`, `OccurredAt`, `TraceID`, `SpanID`, `ActorID`), so a replayer can rebuild the event. `AppendAuditOnce` (idempotent per `AuditEntry.EventID`, backed by a unique partial index on `audit_log.event_id`; `AppendAudit` is unchanged). `SummarizeFailed` (counts by status, consumer and event type, oldest parked) for the Failed Events metric. Additive; documents parked before this have none of the metadata.
