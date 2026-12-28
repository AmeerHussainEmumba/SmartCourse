# Changelog — core/notification

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- `notification-dispatcher`: a mail skipped because its event is older than the delivery retention less a day (an admin replay of an event 29 to 89 days old) is no longer silent: it is logged at warn with the event id and counted (`dispatcher.StaleSkipped()`). Test: `TestStaleMailIsSkippedAndCounted`.

- Fixed (2026-12-20, PR #67 review): `Send` re-reads the recipient through `Message.BeforeSend`, after the SMTP pool-slot wait, so a suspension or deletion during the wait stops the mail (the row is deleted). `MarkSent` reports whether a row matched and the worker logs a warning when it was gone; the remaining one-SMTP-exchange window is DR-041 (proposed). An SMTP handshake 5xx no longer fails every queued mail (`libs/smtp`). `notification-worker` applies `NOTIFICATION_REQUEUE_AFTER` to the claim lease (it was only the task-ID bucket; the lease was always 5 minutes), never below 2.5 minutes. Tests: stale-claim writes, a row inserted after the suspension, suspension during the wait and on the wire, the lease wiring. No workflow change.

- PR 9b review fix (2026-12-20): the recipients count step is replaced by recipient digests (`/internal/v1/stats/recipient-digests`, salted digests of email, name and status, by id range or ids) for the 07:00 row-by-row compare; `recipient.Repository.Page` reads them.

- Schema redesign PR 11 review fix (2026-12-20): the runtime stage of every image in this module is Alpine 3.25.1, pinned by its multi-arch index digest (was `alpine:3.20`, past its end of life, so `apk upgrade` and Trivy's ignore-unfixed hid fixes it would never get). The build stage is unchanged.

- No mail for an event older than the delivery retention less a day (its dedupe row may be pruned; a late replay or offset reset cannot mail twice).

- PR 9b: an internal listener on notification-worker (`INTERNAL_API_ADDR`, default :8193) with the recipients count of the 07:00 stats check; `resync.user_state` updates recipients and never sends mail.

- **Breaking, schema redesign PR 8:** fresh schema (`recipients` with status and `last_event_seq`, slim `deliveries` keyed by event, kind and recipient; no `processed_events`, `course_titles` or `enrollment_courses`); code in role folders (`consumers/dispatcher`, `services/delivery`, `repository/*`, `jobs`, `domain`); a keyed consumer; a withdrawal mail; no mail to a recipient who is not active (a pending row is deleted at send); 30-day delivery retention replaces the processed_events prune. The worker shares one pooled SMTP client across deliveries and closes it on shutdown.

- Doc (ADR-0037): READMEs follow `libs/eventing`, the ordering header `event_seq` and `JOBS_OUTBOX_PRUNE_INTERVAL` becoming `JOBS_PRUNE_INTERVAL`. No behaviour change in this entry.
- Changed (`notification-worker`, internal): an Asynq job that exhausts its retries is parked in `failed_events` with consumer `job:<task type>` (`asynqx.ExhaustedHandler`, `ParkJob` on the worker's dead-letter sink; `buildAsynq` takes the park function). Without `MONGO_URI` it is only logged and archived, as before.

- Asynq queues are namespaced per service: `notification-worker` prefixes its queues with `notification:` (`libs/asynqx` `Namespace`), so the workers can share one Redis database without taking each other's tasks (a worker used to archive another service's task as `handler not found`).
- `PROCESSED_EVENTS_RETENTION` (default 336h) is now a field of `libs/config` (`cfg.Jobs.ProcessedEventsRetention`; zero, negative or unparsable stops startup). The earlier entries below that say the binary reads it with `os.Getenv` describe the first version of the split.
- `services/worker` no longer exists; every concern it ran now lives in the owning service's binaries (microservices split, ADR-0033). The copy of `notification/` the entries below mention is gone from the old location.
- Added: the module, split out of `services/worker` (microservices split, wave B4). `notification/` is a copy of `services/worker/notification` (the old package stays until wave C deletes `services/worker`); its README and tests moved with it.
- Added: `cmd/notification-worker`, built with `libs/runtime`: consumers over `notification.Handlers()` through `libs/eventbus` (group `notification-dispatcher` and its retry topic), the dead-letter sink over `libs/mongostore` only when `MONGO_URI` is set, the Asynq pools, the delivery task on the critical queue, the pending-delivery sweeper, the SMTP provider from `SMTP_*`, and the `PruneProcessedEvents` job. Readiness: Postgres and Redis fatal; Kafka, Mongo and SMTP non-fatal.
- Added: `PROCESSED_EVENTS_RETENTION` (default 336h), read in the binary because `libs/config` has no field for it yet.
- Changed (tests): the package's integration tests run as `svc_notification` (`setup` helper over `env.ServiceDB`); the migration down/up tests keep the owner connection for DDL. The end-to-end mail test drives events through `relay.DeliverEvent` instead of an outbox and relay (this service has none) and asserts the `notification.processed_events` marker and a recognised redelivery.
- Added (test): `TestCleanLine_RemovesControlCharactersAndCollapsesWhitespace`. Making `cleanLine` the identity function used to leave every test green.
- Removed (tests): the cross-service tests of `services/worker/cmd/worker` (events to certificate and mail, one trace across the pipeline, metrics under a Kafka outage) are not copied; they become container E2E tests in wave C.
