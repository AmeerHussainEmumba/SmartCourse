# libs/temporal

`Connect` builds a Temporal client with `client.NewLazyClient`, not `client.Dial` — it never fails at boot because Temporal is unreachable, only an actual flow start would. Since ADR-0037 every write that publishes an event (registration, enrollment, progress, publishing) is a Temporal workflow, so "Temporal down" now means those writes answer 503 (workflow start is bounded to 5 s, `eventflow.StartTimeout`); reads and everything that does not start a flow are unaffected.

Its own package, apart from `libs/infra`, so that binaries that never touch Temporal (`analytics-api`, `analytics-worker`, `notification-worker`, `audit-*`) don't link the Temporal SDK. Importers: `core/course/cmd/course-api` and `core/identity/cmd/identity-api` (to start flows), `core/identity/cmd/identity-admin` (the bootstrap flow), `core/course/cmd/course-worker` and `core/identity/cmd/identity-worker` (their jobs start the stale-publish release, lifecycle restart and activation-restart flows, as clients), and `core/orchestrator/cmd/orchestrator-worker`, the only process that runs the workflows and their activities (ADR-0039); `test/e2e` imports it in tests. `tools/seed` does not (it drives the HTTP APIs). `scripts/check-link-graph.sh` enforces the no-Temporal rule for the other binaries.

## Payload codec (ADR-0038)

`codec.go` is a `converter.PayloadCodec`: AES-256-GCM with a random nonce per payload. The whole original payload (data and metadata) is encrypted as one unit; what is stored keeps two metadata entries, `encoding: binary/encrypted` and `encryption-key-id`, and the key id is also the GCM additional data. `Connect` builds it from `TEMPORAL_PAYLOAD_KEY`, `TEMPORAL_PAYLOAD_KEY_ID` and `TEMPORAL_PAYLOAD_PREVIOUS_KEYS` (`libs/config`) and applies it through `WithCodec` to both the data converter and the failure converter, so error messages and stack traces are encrypted too (the failure type stays readable, it is matched by name). Anything else that builds a client must call `WithCodec` too.

- **Rotation:** new payloads use the current key; the previous keys only decrypt. A payload without the codec's metadata decodes unchanged, so histories written before the codec stay readable.
- **Errors:** an unknown key id or a failed authentication names the key id and never the key.
- **Not protected:** workflow ids, search attributes, memos, type names and call headers (the actor id).
- **No codec server:** the Temporal UI shows ciphertext, intended. Generate a key with `openssl rand -base64 32`.

## Testing

`codec_test.go`: round trip of arbitrary payloads, the stored metadata, nonce uniqueness, wrong and unknown keys, rotation, plaintext passthrough, tamper detection (data, nonce, tag, key id, truncation), the converters (the stored bytes hold no marker string, failure messages are encrypted) and a real workflow with an activity and a rejection under the codec in Temporal's test environment. `go test -race ./...`; no Docker.

## Observability

`Observe(Observability{Tracing, Metrics})` before `Connect` adds interceptors to every client built afterwards (workers built on a client inherit them): the OpenTelemetry tracing interceptor a counter for `workflow_started/completed/failed_total`, and `activity_retries_total{activity}` for every activity attempt after the first (the `ActivityRetrying` alert). The counter counts a run when it first executes live on this process; replays after a restart or cache eviction are not counted, and a cancelled run counts as failed. Not verified against a real Temporal server; the tests use the SDK's test environment.

## Context propagation

`Connect` registers `eventflow.ActorPropagator` on every client it builds, so the authenticated user of the request that starts a flow (`eventflow.TemporalRunner.Actor`) reaches the flow's activities and the events keep their `actor_id` (RFC §6.4). It is a client option, so workers built on the client inherit it.

## Queues

Every queue is served by `orchestrator-worker` (ADR-0039): `cfg.Temporal.CourseTaskQueue` (`TEMPORAL_COURSE_TASK_QUEUE`, default `course-flows`; also the stats check's), `cfg.Temporal.IdentityTaskQueue` (`TEMPORAL_IDENTITY_TASK_QUEUE`, default `identity-flows`), `cfg.Temporal.PublishFlowTaskQueue` (`TEMPORAL_PUBLISH_FLOW_TASK_QUEUE`, default `publish-flows`, `libs/contracts/publishflow.TaskQueue`) and `cfg.Temporal.PublishTaskQueue` (`TEMPORAL_PUBLISH_TASK_QUEUE`, default `publish-events`, the Kafka publish activity alone). A service starts a workflow on its queue and the orchestrator polls it; `cfg.Temporal.MaxConcurrentActivities` (`TEMPORAL_MAX_CONCURRENT_ACTIVITIES`, default 16) caps the steps one orchestrator process runs at once and `TEMPORAL_PUBLISH_MAX_CONCURRENT_ACTIVITIES` the publish attempts. `Connect` builds the client only; each worker names its queue.
