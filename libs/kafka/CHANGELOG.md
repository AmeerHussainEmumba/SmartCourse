# Changelog — libs/kafka

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Docs (schema redesign PR 12 wrap-up, 2026-12-18): README says partitions come from `scripts/kafka-topics.conf`, not `KAFKA_TOPIC_PARTITIONS` (which nothing reads). No code change.
- **Breaking (schema redesign PR 5):** `topics.Progress` and the `progress.events` topic are gone (also from `scripts/kafka-topics.conf`); course completion and certificate events go to `enrollment.events`, whose key is now documented as the enrollment id.

- Topic `resync.events` (key `aggregate_id`).

- **Breaking:** the course consumers are now one, `course-user-directory` (`ConsumerCourseUserDirectory`); `certificate-issuer`, `course-instructor-mirror` and `enrollment-course-archival` and their retry topics are gone (schema redesign PR 3).

- Redesign (2026-12-17): topics are created from `scripts/kafka-topics.conf` (partitions, `retention.ms`, `min.insync.replicas`); the test compares that file, not the compose loop, with `topics.Provisioned()`.

- Doc (ADR-0037): README refers to the publish activity of `libs/eventflow` instead of the relay; the non-fatal Kafka readiness note now rests on the publish workflows' retries. No code change.
- Breaking (internal callers only): `ConsumerConfig.OnExhausted` now returns an `error`. nil keeps the old behaviour (the record is dealt with, the offset advances); a non-nil error leaves the record uncommitted so it is redelivered with a fresh budget instead of being skipped. This lets a dead-letter hook whose store is down hold the record rather than drop it (B-06, B-07; the hook in `libs/eventbus` holds until the sink accepts the record or the consumer stops). `TestKafka/ExhaustedHookErrorLeavesTheRecordUncommitted` covers it.

- README: current users after the split (six worker/audit binaries, via `libs/eventbus`); the old "formerly services/worker" user statement is replaced. No code change.

- `topics`: one retry topic per known consumer, `retry.<consumer-name>` (`Retry`, `IsRetry`, `Consumers`, `RetryTopics`, `Provisioned`, `ProvisionedNames`); `Ensure` creates them with the event topics, `EnsureNamed` creates named topics (a consumer uses it for its own retry topic). The compose test now compares the whole provisioned set, and a second test checks every consumer name declared in `services/` has a retry topic. `All`/`Names` still list only the four event topics.

- `OnExhausted` now receives an `*ExhaustedError` that reads and unwraps as the last attempt's error and carries every attempt's error (`AttemptErrors(err)`), so a dead-letter store can keep one history entry per attempt. Callers that only read the error are unaffected. Found by E2E scenario E04.
- Added `LagReader` (`NewLagReader`, `Lag`, `Close`): consumer-group lag per (group, topic), summed over partitions, from the brokers through franz-go's admin client (already a dependency of `topics`). A group the broker does not know yields nothing; an unreachable broker or an uncomputable partition is an error, so a metrics caller keeps its last value instead of a false zero. The worker feeds `kafka_consumer_lag` with it.

- Fix: `Producer.Produce` no longer relies on franz-go alone to report a record. A test (the worker's broker stop/start with a relay backlog, short delivery timeout, callers retrying) left a record neither delivered nor failed and `ProduceSync` waited for ever (about 1 run in 3 without the fix). `Produce` now returns within `DeliveryTimeout` plus 3s (`ErrDeliveryStuck`) and replaces the client, whose Close fails anything it still buffered. `Close` is idempotent as before. The libs/kafka-level test does not reproduce the wedge (it passes without the fix); the regression test is the worker's `TestTransport_BrokerStoppedThenStarted_BacklogDrains`.

- Module created (Week 3 plan, Phase 3, ADR-0030). Imported by `services/worker/transport` since the transport landed (ADR-0029); no change to this module was needed.
- Producer: synchronous `Produce` with key, headers and context; idempotent producer, acks from all in-sync replicas, bounded retries with capped exponential backoff and jitter, a per-record delivery timeout, `Close`.
- Consumer: consumer-group runner with a `Handler`, one goroutine per assigned partition (order kept), `MaxInFlight` bound across partitions, manual offset commit only after the handler returns nil, handler retry budget (`MaxAttempts`, `Backoff`), `OnExhausted` hook followed by an offset advance, panic recovery (`ErrPanic`), rebalance-safe revoke and lost handling, `Run(ctx)` graceful drain bounded by `ShutdownTimeout` (`ErrDrainTimeout`), `Stats()`.
- `Ping` and `HealthCheck`: broker reachability, shaped for a non-fatal readiness check.
- `topics`: the RFC §6.5 topics with `Ensure` and `EnsureWith` (idempotent, never alters an existing topic); a unit test keeps the list equal to docker-compose's `kafka-init`.
- Both clients set `kgo.AlwaysRetryEOF()` so a broker restart behind a port proxy is retried instead of failing as a suspected TLS error.
- Depends on `github.com/twmb/franz-go` v1.22.3 and `github.com/twmb/franz-go/pkg/kadm` v1.20.0 (BSD-3-Clause). Test-only: `libs/testenv` (`SetupKafka`), `go.uber.org/goleak`.
