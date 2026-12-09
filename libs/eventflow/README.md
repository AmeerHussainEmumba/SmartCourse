# libs/eventflow

How a state change becomes a Kafka event without an outbox (ADR-0037). The workflow that makes the change ends by publishing the event; Temporal's retries replace the relay.

```
handler ──start workflow by ID──▶ Temporal
                                    │  1. activity: the service method, one DB transaction, returns an EventInput
                                    │  2. HandOff: start PublishEventWorkflow (detached child, id = event id)
                                    ▼
                         PublishEvent activity ──▶ Kafka   (unlimited retries, 1 s doubling to 30 s)
```

## What is here

- `EventInput`: one event (type, aggregate, payload as JSON, `OccurredAt`, `Seq`, actor). The database activity fills it in the transaction that made the change.
- `EventID(workflowID, eventType)`: the deterministic UUIDv5 event id, so a retry, a replay and a redelivery name the same event and `processed_events` absorbs the duplicate.
- `Activities.PublishEvent`: encodes and produces through `libs/eventbus`'s publisher. A broker problem is retried; a permanent failure (cannot encode, record rejected) is parked in MongoDB `failed_events` like the relay did and counts as done; with no store it fails without retry. Every attempt is counted in `event_publish_total{event_type,outcome}`.
- `HandOff` / `Publish` / `PublishEventWorkflow`: `HandOff` starts the detached child and returns once it has started, so the parent finishes (and a waiting request answers) while the publish is still retrying. A flow that is already asynchronous calls `Publish` directly.
- `PublishRetry`: the retry policy, no attempt limit.
- `Register`: puts the workflow and the activity on a worker.

## Rules

- Names and the JSON shape of `EventInput` are wire format (Temporal stores them in history): never rename without a versioning plan.
- `Seq` is the schema's `event_seq` value taken in the writing transaction; consumers' `last_event_id` guards compare it.
- The activity that writes to the database must be safe to run twice (Temporal retries a lost acknowledgement).
- Alert on `event_publish_total{outcome="retry"}` rising for several minutes: unlimited retries hide an outage unless something is watching.

Tests: `go test ./...` (Temporal's in-process test environment, no Docker).
