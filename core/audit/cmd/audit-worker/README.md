# audit-worker

The audit-archiver: consumer group `audit-archiver` on every event topic and `retry.audit-archiver`. Each event is written to the MongoDB `events` archive (first write wins, keyed by event id) with its schema id and Kafka source (topic, partition, offset, key); audit-relevant types (`identity.user_role_changed`, `course.course_published`, `course.course_archived`, `course.course_unarchived`, `course.course_deleted`, `course.publish_failed`, `progress.certificate_issued`, and `enrollment.student_withdrawn` with reason `removed`) also get an `audit_log` entry per event id (`archive.AuditTypes`). A failure past `KAFKA_CONSUMER_MAX_ATTEMPTS` is parked in `failed_events` (with schema id and topic, so it can be replayed) and the offset advances. It consumes nothing else and has no HTTP API.

It also expires parked `failed_events` records (`failed-events-expiry`, at start and hourly; `mongostore.ExpireFailedEvents`): a record that can no longer be replayed (`FailedEvent.ExpiresAt`, 89 days) is deleted after an `audit_log` entry (`failed_event_expired`, actor `system`, no payload). A workflow record expires 89 days after it last parked. Replayed records expire 7 days after the replay, by a TTL index on `replayed_at`. Parking a record again unsets `replayed_at`, so a re-parked record is not removed. A replay past the limit answers `409 replay_too_old`. Accepted by the project owner (2026-12-22). See `core/audit/README.md`, "Retention of failed events", and DR-042.

| Variable | Use |
|---|---|
| `MONGO_URI`, `MONGO_DATABASE`, `MONGO_*_TIMEOUT` | the store (required) |
| `KAFKA_BROKERS`, `KAFKA_CONSUMER_*` | consumer tuning (brokers required) |
| `METRICS_HTTP_ADDR` | internal listener: `/metrics`, `/health/live`, `/health/ready` |

Internal listener host port 9116 in compose. Readiness: Kafka fatal, MongoDB non-fatal (`degraded`; events wait in Kafka). Postgres and Redis are not used (no `WithDependencies`; the consumer is `eventbus.NewStreamConsumers`, idempotent by event id in MongoDB). Metrics: `event_processed_total{consumer}`, `dead_letter_total{consumer}`. Built by `core/audit/cmd/audit-worker/Dockerfile`.
