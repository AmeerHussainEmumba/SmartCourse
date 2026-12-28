# Changelog — libs/temporal

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`. A change that removes or alters an exported identifier, or alters behaviour this module's README documents, is a major-version change once the module is being tagged.

## [Unreleased]

- With `Observability.Metrics` set, the client's interceptor also counts every activity attempt after the first in `activity_retries_total`, by activity type (a hung attempt ends at its StartToCloseTimeout and is retried, so it counts too).

- Payload codec (ADR-0038 (c)): `Codec` (`NewCodec`, AES-256-GCM, key id in the payload metadata, rotation through previous keys, plaintext payloads still decode), `CodecFromConfig` and `WithCodec` (data converter and failure converter). `Connect` applies it when the configuration carries `TEMPORAL_PAYLOAD_KEY`; every client and worker of course and identity therefore encrypts what Temporal stores.

- Fix: a workflow that ends by rejecting the request (`eventflow.AppErrorType`, a 4xx such as "already enrolled") is counted in the new `workflow_rejected_total`, not in `workflow_failed_total`. A duplicate enrollment used to raise the `WorkflowFailures` alert.

- ADR-0037: `Connect` registers `eventflow.ActorPropagator` (new dependency: `libs/eventflow`), so a flow's activities see the user who started it. Queue settings follow `libs/config` (one queue per service: `TEMPORAL_COURSE_TASK_QUEUE`, `TEMPORAL_IDENTITY_TASK_QUEUE`). The importers are now the course and identity binaries. README updated.
- Docs follow the fold of `publishing-worker` into `course-worker`: importers are course-api and course-worker, and the workflow and its activities share one queue (`TEMPORAL_TASK_QUEUE`; the separate activity queue is gone). No code change.
- README importers corrected for the split: course-api, course-worker and publishing-worker (the shared `services/worker` no longer exists). No code change.
- Queue semantics documented (README): `cfg.Temporal.TaskQueue` is the workflow queue and `cfg.Temporal.ActivityQueue` the activity queue (`libs/contracts/publishing`). No code change.

- Added `Observe(Observability{Tracing, Metrics})`, applied by `Connect` to every client built afterwards (and so to workers built on them): the `go.temporal.io/sdk/contrib/opentelemetry` tracing interceptor (v0.8.1, MIT; resolves to the repo's existing otel v1.44.0 and sdk v1.50.0) and a workflow counter interceptor for `workflow_started/completed/failed_total` (replays are not counted). The zero value adds nothing. New dependency: `libs/telemetry`.

- Security: bumped indirect dependencies to clear govulncheck findings reachable from this module's code (golang.org/x/net v0.58.0 to v0.60.0 and github.com/quic-go/quic-go v0.59.0 to v0.59.1 where present; github.com/moby/go-archive v0.2.0 to v0.3.0, github.com/klauspost/compress v1.18.6 to v1.20.2 and github.com/moby/sys/user v0.4.0 to v0.4.1 where present, test-only via testcontainers). No API change.

## [0.1.0] - not yet tagged

- Module created by the module split (ADR-0026, `docs/plans/module-split.md`). Nothing has been tagged; consumers reference it through a `replace` directive.
