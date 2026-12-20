# Changelog — libs/eventbus

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Test (2026-12-20): the codec round trip of resync payloads with empty or null fields (a deleted course without instructor, a deleted user without email or name, an enrollment without `completed_at`).

- Schema redesign PR 5: `TopicFor` routes `progress.*` event types to `enrollment.events` (there is no `progress.events`), so a consumer of `progress.course_completed` or `progress.certificate_issued` subscribes to `enrollment.events`.

- Removed `consume.PruneProcessed` (`prune.go`) with the `processed_events` table: consumers are idempotent by their own keys, so a replay through `retry.<consumer>` is absorbed by the handler, and the `duplicate` outcome never occurs.

- ADR-0039 (O4): the consumers (`NewConsumers`, `NewStreamConsumers`, the options), `PruneProcessed` and `TopicsFor` moved to the package `libs/eventbus/consume`; the root package no longer imports gorm. `DecodeFramed`, `RecordSource` and `HeaderTraceparent` are exported from the root for it.

- `LazyPublisher`, `PublisherFactory`, `KafkaPublisherFactory`: the producer is built on the first publish (`Prepare` included), so a worker starts while Kafka or the Schema Registry is down. A failed build is `eventing.Transient`, so the publish step retries it. Moved here from `identity-worker`; `course-worker` uses it too (ADR-0037, E2E scenario F6).

- ADR-0037: follows `libs/relay` becoming `libs/eventing` (imports, `DecodedEvent.Seq`, `PublishConsumer`). The record header `outbox_id` is now `event_seq` (`HeaderEventSeq`) and the consumer's `event handled` log field is `event_seq`. `RelayObserver` is removed with the relay engine; the publisher is called by the publish activity of `libs/eventflow` instead of a relay. The relay-driven integration tests were rewritten to publish through `Publisher.Publish`. README updated.
- Logs (B-6.2): one INFO line `event handled` per event and consumer on the success path (`consumer`, `event_type`, `event_id`, `outbox_id`, `duration_ms`, plus `trace_id` and `span_id` through `logging.Correlated`); a duplicate skip logs at DEBUG; no payloads. `RelayObserver` and the consumer set `event_id` through `logging.ContextWithEventID`, and the stream-mode panic line no longer repeats `event_id` (it was logged twice). The consumer's context logger is now the `WithLogger` logger. Tests: `TestHandle_LogsOneLinePerHandledEvent`, `TestHandle_PanicLineCarriesEventIDOnce`.

- The dead-letter hold is now exported: with `WithMetrics`, `dead_letter_held_records{consumer}` (non-zero while a partition is stalled by a refusing sink) and `dead_letter_park_failures_total{consumer}` follow `HeldRecords()` and `ParkFailures()`. Tests: `TestExhausted_SinkDown_Exports*`/`HeldGaugeIsOneWhileHolding`. Decision (owner, 2026-11-26): no time limit on the hold; the alert `DeadLetterRecordHeld` is how the stall is noticed.

- Fix (B-06, B-07): a record whose dead-letter sink refuses it is now HELD instead of dropped. Before, the consumer tried the sink three times and then let the offset advance, so a MongoDB outage longer than the retry budget lost the event (the only trace was a log line). Now `OnExhausted` retries the sink with a doubling pause (200 ms to 30 s; `WithParkBackoff`) until it accepts the record or the consumer stops, and on shutdown returns an error so `libs/kafka` leaves the offset uncommitted (redelivered with a fresh budget). Observable through `ParkFailures()` (each refused try), `HeldRecords()` and an ERROR log per try with the hold time. A held record stalls its partition and keeps a `MaxInFlight` slot until the sink is back. Needs the `libs/kafka` change (`OnExhausted` returns an error). Tests: `TestExhausted_*` (no broker), `TestModes_SinkThatRefusesHoldsTheRecordUntilItRecovers`, the "a sink that refuses holds the record" case in `eventbus_integration_test.go`.
- Fix (B-04): `Codec.Encode` and `EncodeForRetry` reject a payload that sets none of the event's fields (`{}`, only nulls) as `ErrUnencodable`; before, it encoded into a message of nil ids. `TestBugrepro_Codec_EmptyPayloadIsEncodedForEveryEventType` (no longer behind the `bugrepro` tag).
- Removed `HandlerCounter` (it was the relay's handler hook for the removed in-process path). Comments and README no longer describe an in-process relay; `relay.New(db, pub, ...)` replaces `relay.New(db, relay.WithPublisher(pub), ...)`.

- README: consumers listed per binary (identity-worker, course-worker, analytics-worker, notification-worker, audit-worker, audit-api); wording from the Wave labels removed. No code change.

- `NewStreamConsumers(cfg, handlers, opts...)`: the consumer runner for a service with no Postgres. A handler is delivered without a transaction or `processed_events` marker (nil `*gorm.DB`), so it must be idempotent itself. Same group per consumer, retry topic, bounded in-flight, retry budget, parking with history, `relay.Source`, tracing and metrics as `NewConsumers`, which is now a thin wrapper over the same runner. It replaces the `core/audit/consume` copy.
- The dead-letter sink's context now carries the record's `relay.Source` (in both modes), so a sink can store topic, partition, offset and schema id as the handlers can.
- Tests: both modes covered in `modes_integration_test.go`; the Postgres stack now acts as the course service (`testenv.Env.ServiceDB`), because the owner connection no longer resolves `outbox` and `processed_events`. `go.mod`: `client_golang` and the OTel SDK are direct (test imports).

- Module created by moving `services/worker/transport` here with its tests (unit, integration against real Kafka and Postgres including the broker stop/start one, the fuzz targets and the bugrepro). Package `transport` is now `eventbus`; error messages start `eventbus:`; the registry stand-in is `eventbus/transporttest`.
- `Runner`/`RunnerConfig`/`NewRunner` became `Consumers` and `NewConsumers(cfg config.KafkaConfig, handlers []relay.Handler, db, opts...)` with options `WithSink`, `WithLogger`, `WithTracing`, `WithMetrics`: a service passes its own handlers and no `*relay.Relay`.
- Every consumer group also subscribes to `retry.<consumer-name>` and creates that topic at start; records from it go through the same `relay.DeliverEvent` path.
- Added `EncodeForRetry` and `Publisher.PublishRetry` (replay by republish), `NewPublisherFor(config.KafkaConfig, ...)`, `Consumers.Topics(group)`.
- Added `PruneProcessed` (`WithPruneBatch`): batched deletion of `processed_events` older than a retention, never a newer row.
- `Prepare` now provisions the retry topics too (via `topics.Ensure`).
