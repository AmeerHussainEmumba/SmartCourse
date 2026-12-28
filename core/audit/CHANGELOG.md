# Changelog — core/audit

Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Doc (2026-12-22): README (failed-events retention) and the audit-worker README record that the project owner accepted DR-042 as built. The audit-worker README now also states the workflow-record limit, that re-parking unsets `replayed_at`, and the `409 replay_too_old` answer. No code change.
- Pre-merge review fixes (PR #70, 2026-12-20):
  - `failed_events` keeps nothing forever (DR-042). `audit-worker` runs `failed-events-expiry` at start and hourly: parked records past `mongostore.FailedEvent.ExpiresAt` (89 days after the event, or after the last parking for a workflow record) are deleted, each after an `audit_log` entry `failed_event_expired` (actor `system`, no payload). Replayed records expire 7 days after the replay (TTL index in `libs/mongostore`). Tests: `TestExpireAll_DrainsFullBatches`, and `TestExpireFailedEvents_DeletesExpiredParkedRecordsWithAnAuditEntry` in `libs/mongostore`.
  - A workflow record is not judged by the 89-day event limit; it is `too_old` only past its expiry (89 days after it last parked). Tests: `TestReplay_AWorkflowRecordIsNotBoundByTheEventAge`, `TestReplay_AWorkflowRecordPastItsExpiryIsTooOld`.
  - A job record or unknown consumer is refused (`422`) before the age gate, not answered `409 replay_too_old`. Test: `TestReplay_UnreplayableRecordIsRefusedBeforeTheAgeGate`.
  - A replay that replayed any of the event's records answers `202` with every outcome; `409` and `422` only when it replayed nothing. Test: `TestAdmin/replay:_a_partial_replay_is_202_with_every_outcome`.
  - A replayed workflow runs as the admin who replayed it (`eventflow.WithActor` on the start), so its events are not audited as `system`; `libs/eventflow` is now a direct requirement. The `WorkflowExecutionAlreadyStarted` mapping is tested at the Temporal client boundary. Tests: `TestWorkflowStarter_TheReplayingAdminIsTheActor`, `TestWorkflowStarter_MapsAlreadyStarted`.
  - The `started_not_marked` comment no longer says a second start joins the running workflow (it answers `already_running`).

- Schema redesign PR 11 review fix (2026-12-20): the runtime stage of every image in this module is Alpine 3.25.1, pinned by its multi-arch index digest (was `alpine:3.20`, past its end of life, so `apk upgrade` and Trivy's ignore-unfixed hid fixes it would never get). The build stage is unchanged.

- Owner decision (2026-12-19): a replay of a parked workflow record (consumer `workflow:<type>`, written by the orchestrator when the course side of a role change waited an hour for held courses) starts the workflow again through audit-api's new lazy Temporal client (`replay.WithWorkflows`, `replay.CourseStepsReplay`), under the user's course-side id with the stored queue and input, then marks it; outcomes gain `workflow_id` and the statuses `start_failed`, `started_not_marked` and `already_running` (a run still open under the id, the parked one possibly still closing: nothing started or marked, `409 replay_workflow_running`; review fix). audit-api now requires `TEMPORAL_PAYLOAD_KEY` (Compose passes the Temporal settings); its Dockerfiles copy `libs/contracts`, `libs/eventflow` and `libs/temporal`. Job records are still refused.

- Docs (schema redesign PR 12 wrap-up, 2026-12-18): README says a replay is refused past 89 days (`mongostore.ReplayLimit`), and that audit-api reads Redis for authorization entries (no token versions). No code change.
- Schema redesign PR 6: `course.course_unarchived` and `course.course_deleted` are audited. An admin's category delete (`course.category_deleted`, resource `category`, the admin as actor) is audited too, now that it is a workflow with an event (owner's decision on DR-031).

- Review fixes: `audit_log` records keep only ids, times, role, status, reason and titles (no email or name); the replay limit is 89 days; an event without a usable time is archived and audited as of now.

- Audit: an instructor removing a student (`enrollment.student_withdrawn`, reason `removed`) is audited; `resync.*` events are not archived; the archive keeps 90 days and `audit_log` 120 days (TTL indexes). A replay of an event older than 90 days answers `409 replay_too_old`; a successful replay answers `202` (was `200`). New `GET /api/v1/admin/audit-log` (admin only; `actor`, `resource`, `from`, `to`, `cursor`, `limit`; newest first). An admin's category delete is audited (`course.category_deleted`, owner's decision on DR-031). No `processed_events` anywhere: the archiver stays idempotent by event id.

- `replay` refuses a record whose consumer is `job:<task type>` (an Asynq job that used its retries, parked by a worker): `422 replay_refused`, the record stays parked. Test: `TestReplay_UndecodableRecordIsRefused/a_failed_Asynq_job`.

- `services/worker` no longer exists; every concern it ran now lives in the owning service's binaries (microservices split, ADR-0033). The failed-event list and replay that used to be the worker's admin HTTP surface on :8093 are `audit-api` (host port 8093); `api/openapi.yaml` lists them with their own server entry.
- Wave C5: `audit-worker` uses `eventbus.NewStreamConsumers` (new in `libs/eventbus`); the `consume` package is deleted. The `auditconfig` stopgap is deleted: both binaries load through `config.LoadWith` with only the groups they use, so no `POSTGRES_*`/`MINIO_*` placeholder is needed. The `EVENT_TRANSPORT` and `SCHEMA_REGISTRY_URL` workaround is gone: the config now has Kafka-brokers and Mongo requirement groups. The binaries pass no `WithDependencies` (they link no Postgres code through `libs/runtime`: audit-api 650 to 624 packages, audit-worker 651 to 600).

- New module (microservices split, Wave B6; `docs/plans/microservices-split.md` §2, §4.1). Lifted from `services/worker`: `archive` (archiver handler and audit list), `deadletter` (park sink), `admin` (HTTP). `services/worker` is untouched until Wave C removes it.
- `audit-worker`: the `audit-archiver` consumer on every event topic and its retry topic (`consume`, a database-less copy of the `libs/eventbus` consumer loop; see the README for why). The park path now keeps the record's topic and frame schema id so a parked archive failure can be replayed.
- `audit-api`: failed-events list, detail (new optional `consumer` filter) and replay on port 8080 (host 8093), fail-closed admin auth, `/metrics` only on the internal listener.
- **Replay is republish** (new `replay` package replacing the worker's handler-invoking `Replayer`): refuse an undecodable record or unknown consumer (422 `replay_refused`), `EncodeForRetry` and `PublishRetry` to `retry.<consumer>`, mark replayed only after the broker's ack, audit every attempt with the admin's user id; Kafka or Mongo failure is 503 with no detail. The `applied` field and the 422 `replay_failed` response of the old API are gone (no handler runs here); outcomes carry `retry_topic` and a new `refused` status appears in 422 details.
- `auditconfig`: stopgap config loader until `libs/config` has a per-service one.
