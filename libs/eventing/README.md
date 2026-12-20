# libs/eventing

The seam between Kafka and the handlers that act on events (ADR-0033, ADR-0037). It was `libs/relay` until ADR-0037 removed the outbox relay it was named for: events are published by Temporal workflows now (`libs/eventflow`), and this package kept only the types and helpers that every consumer and the publisher share. It imports no Kafka client.

## What is here

- `DecodedEvent`: one event as a handler sees it (`Seq`, `EventID`, `AggregateType`, `AggregateID`, `EventType`, `SchemaVersion`, JSON `Payload`, `OccurredAt`, `TraceID`, `SpanID`, `ActorID`). `Seq` is the producer's `event_seq` (the `event_seq` Kafka header), the number a mirror's `last_event_seq` guard compares.
- `delivery.Handler` / `delivery.NewHandler` / `delivery.NewKeyedHandler` / `delivery.HandlerFunc` (package `libs/eventing/delivery`): the unit a consumer runs. `NewKeyedHandler` is for a handler that is idempotent by itself (for example an upsert guarded by the event's `seq`): it is the same as `NewHandler` now (no handler writes a marker). `consume.NewConsumers` (or `NewStreamConsumers`) builds one Kafka consumer group per `ConsumerName` and calls `Deliver` / `DeliverEvent` per record.
- `delivery.Deliver` / `delivery.DeliverEvent`: RFC §6.6's idempotency rule in one transaction: run the handler in one transaction; there is no marker, so every handler is idempotent by its own keys (a mirror skips an event whose `event_seq` is not newer than the row's `last_event_seq`; an insert is `ON CONFLICT DO NOTHING`). `DeliverEvent`'s duplicate result is always false. A handler panic is recovered and returned as an error.
- `Publisher`: `Publish(ctx, DecodedEvent) error`, implemented by `libs/eventbus` (Kafka). It returns nil only after the broker acknowledged the record. `Transient(err)` / `IsTransient` mark a failure of the transport rather than of the event; `libs/eventflow`'s publish activity retries a transient error without limit and parks any other.
- `DeadLetter` / `DeadLetterSink`: the record parked in MongoDB `failed_events` and the sink that stores it (ADR-0031). `PublishConsumer` (value `"relay"`, unchanged so records parked earlier still resolve) is the consumer name of an event the publish step gave up on, as opposed to a named handler's consumer. `Park` must be idempotent on (`Event.EventID`, `Consumer`).
- `Source` / `WithSource` / `SourceFrom`: the Kafka coordinates (topic, partition, offset, key) and registry schema id of the record an event arrived in, carried in the handler's context.
- `eventingtest.DeliverTo(db, handlers...)`: a `Publisher` that runs the matching handlers through `Deliver`, for tests that want handlers driven without a broker. Production code must not import it.

## Handlers

```go
h := delivery.NewHandler("my-consumer", []string{"course.course_published"}, func(ctx context.Context, tx *gorm.DB, evt eventing.DecodedEvent) error {
    // do real work using tx; its commit is what makes this exactly-once
    // from your consumer's perspective (RFC §6.6)
    return nil
})
consumers, _ := consume.NewConsumers(kafkaCfg, []delivery.Handler{h}, db)
```

Multiple handlers can handle the same event type (the fan-out RFC §6.5's consumer table describes). One handler's failure never blocks another's; each runs in its own transaction with its own idempotency check.

## Who imports it

Every binary with Kafka consumers (`course-worker`, `analytics-worker`, `notification-worker`, `audit-worker`), `audit-api` (replay), `orchestrator-worker` (the publisher and its dead-letter sink; root package only) and the packages that define handlers or sinks. `libs/eventbus` (codec, publisher, consumers) and `libs/eventflow` (the publish activity) depend on it.

## What was removed (ADR-0037)

The outbox relay: `Relay`, `New`, `Run`, the claim query (`FOR UPDATE SKIP LOCKED`, per-aggregate order), the cooldown, the observer seam and the `ModePublish` mode. With them went `libs/outbox` and the per-service `outbox` tables, `RELAY_WORKERS`, and the relay's tests. The history is in `docs/adr/smartcourse-adr.md` (ADR-0006, ADR-0021, ADR-0027, ADR-0029, ADR-0033, ADR-0037).

## Testing

`source_test.go` (no Docker). The delivery path is covered where it runs: `libs/eventbus` (consumers against a real broker and Postgres) and each service's handler tests. Run: `make test-integration`. Full index: `docs/guides/testing.md`.

## Layout

The event, `Publisher`, `Transient`, `DeadLetter` and `DeadLetterSink` are in this package and link no database library. The handler a consumer runs and `Deliver`, which uses gorm for the handler's transaction, are in `libs/eventing/delivery`, so a binary that only publishes (`orchestrator-worker`, ADR-0039) never links gorm.
