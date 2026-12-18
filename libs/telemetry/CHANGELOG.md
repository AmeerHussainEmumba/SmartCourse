# Changelog — libs/telemetry

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- `activity_retries_total{activity}` (`Metrics.ActivityRetriesTotal`): Temporal activity attempts after the first; feeds the `ActivityRetrying` alert (redesign todo 0.5.4).

- `identity_pending_users_stale` gauge (`Metrics.IdentityPendingUsersStale`): users still pending after the activation grace period (ADR-0038). Schema redesign PR 2: it counts users who clicked their link but are still pending past the 2-minute restart grace; identity-worker's `identity:restart-activations` job sets it each tick.

- Added `workflow_rejected_total` (`Metrics.WorkflowRejectedTotal`): workflows that ended by rejecting the request. `workflow_failed_total` now means real failures only.

- Breaking (ADR-0037): removed the outbox gauges (`outbox_backlog`, `outbox_oldest_unpublished_seconds`, `Metrics.OutboxBacklog`, `OutboxOldestUnpublish`, `OutboxGauges`, `OutboxStats`) and `StartRelay`. Added `event_publish_total{event_type,outcome}` with `Metrics.EventPublished` and the `PublishOutcome` values `sent`, `retry`, `parked`, `failed`, fed by the publish activity in `libs/eventflow`. README updated.
- Doc: README says `course-worker`, not `publishing-worker`, feeds `workflow_*` (ADR-0036). No code change.
- Added `dead_letter_held_records{consumer}` (gauge) and `dead_letter_park_failures_total{consumer}` (counter), with `Metrics.HeldDelta` and `Metrics.ParkFailed`; fed by `libs/eventbus` while the dead-letter sink refuses a record. Sixteen metric families now.

- README corrected for the split: wiring through `libs/runtime`, per-service outbox gauges, `/metrics` only on the internal listener (`RegisterMetricsRoute` removed), the cross-binary trace test status. No code change.

- README: the internal listener (`libs/runtime`) that serves `/metrics`, `/health/live` and `/health/ready` on `METRICS_HTTP_ADDR` for every binary. No code change.

- Added `TraceparentFromIDs(traceID, spanID)` (builds a traceparent from an outbox row's two id columns, sampled flag set, empty for invalid ids), `StartRelay` (INTERNAL span for the outbox relay delivering a row) and the `TraceparentHeader` constant shared by the Kafka record header and the Asynq task header.

- Wired into identity-api, course-api, analytics-api and the worker through `libs/infra` (`Dependencies.Observe`), Phase 7.
- Added `CheckLabels`: the cardinality guard. It fails when any non-runtime metric has a label outside `route, method, status, queue, group, topic, consumer, outcome` (tests prove it rejects `user_id`, `course_id`, `path`, `url`, `request_id`, `trace_id`, `event_id`, `job_id`, `email`).
- `HTTPTracing` records `smartcourse.request_id` on the server span and does not trace `/metrics`, `/health/live` and `/health/ready`.
- The OpenTelemetry error handler logs a repeated exporter error once a minute (with a suppressed-repeats count) instead of once per failed batch while the collector is down.

- Module created (Week 3 plan, ADR-0026).
- Tracing: `Config`, `Setup` / `SetupWithExporter`, `Provider` (OTLP/HTTP to Jaeger, parent-based ratio sampling, failed spans always exported, disabled mode is a no-op).
- Event-envelope propagation: `InjectTraceContext`, `ContinueFromEvent`, `TraceIDsFromContext`; span helpers `StartProduce`, `StartConsume`, `StartEnqueue`, `StartJob`, `EndSpan`.
- Gin middleware `HTTPTracing` and `HTTPMetrics` (route-template labels, constant `unmatched`).
- Prometheus: `NewRegistry`, `NewMetrics` (the 14 catalogued metrics, idempotent), `Handler` / `GinHandler`, `RegisterDBStats`, `GaugeCollector` with `OutboxGauges`, `ConsumerLagGauges`, `QueueGauges`, `Poll` / `StartPoller`.
- Tests: propagation chain, malformed traceparent, sampling, cardinality guard, catalogue names.
