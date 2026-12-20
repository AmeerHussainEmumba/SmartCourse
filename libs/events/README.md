# libs/events

Event contracts (ADR-0030, RFC §6.4, §6.5, §6.8): the `.proto` files, the generated Go code (committed), the envelope, a codec for the Confluent Schema Registry wire format, a small registry client, and the bootstrap command that registers every subject. Pure Go (`CGO_ENABLED=0` builds); the only dependency is `google.golang.org/protobuf`. It imports no service and no Kafka client.

**Used by** `libs/eventbus` (encoding, decoding, schema ids) and the audit service (`core/audit/archive`, `replay`; binaries `audit-worker` and `audit-api`); `test/e2e` uses it in tests. Each producing service describes its events in the workflow step that changes its data (`libs/eventflow`), and the publish activity encodes them with this module via `libs/eventbus`.

## What is defined

The fifteen events the services publish today (twelve domain events and the stats check's three `resync.*` repair events) (from workflow steps, `eventflow.Flow.Event` call sites). Each payload's fields were derived from the call sites that wrote them (formerly `outbox.Write`), not from the RFC's wider list. RFC §6.5 names 13 events; three of them (`CourseCreated`, `CourseVersionCreated`, `CoursePublishRequested`) are not written by any service and have no consumer in the RFC's own consumer table, so they get a message when a service starts writing them. The identity events are full-state since the redesign (2026-12-18): each carries the whole user row a mirror keeps (id, email, name, role, status), so a consumer overwrites its copy, and profile update is removed.

| event_type | In RFC §6.5 | Topic (key) | Payload message | Emitted in |
|---|---|---|---|---|
| `identity.user_activated` | yes (`UserRegistered`, renamed) | `identity.events` (user_id) | `identity.v1.UserActivated` | `core/identity/services/user` (activation step) |
| `identity.user_role_changed` | yes | `identity.events` | `identity.v1.UserRoleChanged` | same (role-change step) |
| `course.course_published` | yes | `course.events` (course_id) | `course.v1.CoursePublished` (includes `instructor_id`) | `core/course/services/course/publish.go` (Promote step) |
| `course.course_archived` | yes | `course.events` | `course.v1.CourseArchived` | `core/course/services/course/lifecycle.go` |
| `course.course_unarchived` | no (redesign) | `course.events` | `course.v1.CourseUnarchived` | same |
| `course.course_deleted` | no (redesign) | `course.events` | `course.v1.CourseDeleted` | same |
| `course.category_deleted` | no (redesign, DR-031) | `course.events` (category_id) | `course.v1.CategoryDeleted` (category id only) | `core/course/services/category` (the category delete step) |
| `course.publish_failed` | yes (`CoursePublishFailed`) | `course.events` | `course.v1.CoursePublishFailed` | `core/course/services/course/publish.go` (Release step, run by `ReleasePublishWorkflow` after a failed step or from course-worker's stale-publish release job) |
| `enrollment.student_enrolled` | yes | `enrollment.events` (enrollment_id) | `enrollment.v1.StudentEnrolled` | `core/course/services/enrollment/service.go` |
| `enrollment.student_withdrawn` | yes | `enrollment.events` | `enrollment.v1.StudentWithdrawn` | same |
| `progress.course_completed` | yes | `enrollment.events` (enrollment_id) | `progress.v1.CourseCompleted` | `core/course/services/enrollment/service.go` (completion step, recheck) |
| `progress.certificate_issued` | yes (`CertificateIssued`) | `enrollment.events` | `progress.v1.CertificateIssued` (no verification code) | same |
| `resync.user_state` | no (stats check) | `resync.events` (aggregate id) | `resync.v1.UserState` | `core/identity/services/stats` |
| `resync.course_state` | no (stats check) | `resync.events` | `resync.v1.CourseState` | `core/course/services/stats` |
| `resync.enrollment_state` | no (stats check) | `resync.events` | `resync.v1.EnrollmentState` | same |

The topic follows the event type's prefix, not the event's `aggregate_type` (which is `user`, `course` or `enrollment`; enrollment and progress events use `enrollment`). There are three domain topics (plus `resync.events`) since the schema redesign: the `progress.*` events are about an enrollment, so they go to `enrollment.events`, keyed by the enrollment id like the other enrollment events, and stay in order with them; `progress.events` is gone. The `.proto` comment of `progress/v1` still names the old topic (the embedded text is the registered schema, so it is left alone). `events.Types()` is the machine-readable form of this table.

## Layout

- `proto/` - sources (`buf.yaml`, `buf.gen.yaml`, `smartcourse/<domain>/v1/*.proto`) and `embed.go`, which embeds them so the bootstrap registers the exact text the code was generated from.
- `gen/` - generated Go, committed so a contributor can build without the toolchain (RFC §6.8). Do not edit.
- `codec.go` - `Encode`, `Decode`, `DecodeInto`, `MessageIndexes`.
- `catalog.go`, `envelope.go` - `Types()`, `Subjects()`, `NewEnvelope`, `OpenPayload`.
- `registry/` - REST client: `Register`, `SetCompatibility`, `Compatibility`, `IsCompatible`, `SchemaByID`, `LatestVersion`.
- `cmd/register-schemas/` - idempotent bootstrap.
- `eventstest/` - the producer payload-contract check for tests (`Check`, `RequireConforms`): a producing service's test hands it the JSON payload of the event it produced and the event type, and it fails if the keys are not exactly the proto field names or protojson rejects the values. Imports `testing`; production code must not use it. Used by the producer tests in `core/identity` and `core/course` (a `_test` import is not linked into a binary, so the link budgets do not change).
- `testdata/golden/` - the compatibility guard (below).

## Wire format

The Kafka value is a registry frame around an `Envelope` (RFC §6.4). `Envelope.payload` holds the plain Protobuf encoding of the payload message named by `event_type`.

```
byte 0       0 (magic)
bytes 1-4    schema id, big-endian
bytes 5-     message indexes: zigzag-varint count, then that many zigzag-varint indexes; [0] is the single byte 0
rest         Protobuf-encoded Envelope
```

Verified on 2026-11-18 against Confluent's "Schema Registry serializer and formatter" page (`docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html`). Note that page writes `[1, 0]` as "2,1,0"; those are the logical values, the bytes are zigzag-encoded (`04 02 00`), which `TestAppendHeader_NestedIndexesAreZigzag` pins. Not verified: round-trip with a real Confluent client (Java or Go) reading our bytes; do that when Phase 3 has a consumer.

## Subjects and schema_version

19 subjects, all `BACKWARD`:

- `<topic>-value` for each of the 4 topics: the envelope schema (what the Kafka value is).
- the payload message's full name (for example `smartcourse.course.v1.CoursePublished`) for each event: the registry's record-name strategy. The registered text is the whole `events.proto` file for that domain.

`Envelope.schema_version` is meant to be the registry version of the payload's subject, so an archived event can be resolved to its schema. This is a convention, not enforced by the registry; the producer (Phase 3) must fill it from `Client.LatestVersion` or the bootstrap output. This is the open design decision recorded in the report for the project owner. The registry de-duplicates identical schema text, so envelope subjects share one id, as do payloads from the same file; the message index in the frame says which message is meant.

## The compatibility guard

Wire bytes cannot catch a field rename (only numbers are encoded), so `testdata/golden/` pins, for every event: a framed envelope (`.bin`), the decoded payload as JSON with field names (`.json`), and each field's name, number, kind and cardinality (`.schema`). `go test` fails if a field is renamed, removed, renumbered or retyped, if the committed bytes stop decoding, or if decoding leaves unknown fields. After an intentional additive change: `go test -run Golden -update`, then review the diff. A removed or renamed field is a breaking change under ADR-0008 and needs the discussion, not an `-update`.

## Regenerating

```
./generate.sh            # installs pinned buf and protoc-gen-go into $TMPDIR, lints, generates
```

Pinned: buf v1.75.0 (Apache-2.0), protoc-gen-go v1.36.11 (BSD-3-Clause), kept equal to the `google.golang.org/protobuf` version in `go.mod`. buf v1.75.0 needs Go 1.26.7+; the Go toolchain switch downloads it automatically. Re-running must produce no diff in `gen/`.

## Registering schemas

```
docker compose --profile core up -d kafka schema-registry
go run ./cmd/register-schemas -registry http://localhost:8081   # or SCHEMA_REGISTRY_URL
```

For each subject it sets `BACKWARD`, confirms it, asks the registry whether the schema is compatible, registers it, and prints id and version. A second run changes nothing. An incompatible schema fails the run with a non-zero exit.

Tests against a real registry sit behind the `live` build tag, so normal CI does not need Kafka:

```
GOWORK=off go test -tags live -run Live -v ./cmd/register-schemas
```

## Used by

`libs/eventbus` (ADR-0029) is the one consumer. The publisher (`libs/eventbus`, called by the publish activity of `libs/eventflow`) parses the event's JSON payload strictly into the message `Lookup(event_type)` names (unknown fields and wrong types are errors), wraps it with `NewEnvelope` (metadata from the event, `schema_version` from `registry.LatestSchema` of the payload subject), frames it with the id of the `<topic>-value` subject via `Encode`, and produces it keyed by `aggregate_id`. A consumer reverses it with `DecodeInto` and `OpenPayload`, then renders the payload as JSON with the proto field names (the keys the producers' JSON payloads use) so the existing handlers decode it unchanged. Fields left at their zero value are absent from that JSON, timestamps come back in UTC, and `event_seq` (which the mirror handlers need; formerly `outbox_id`) travels in a record header because the envelope has no field for it.

Interop: still **not** verified against a real Confluent client reading these bytes. What was checked is that our own decoder round-trips every event (`libs/eventbus` tests) and, earlier, that the registry accepts the schemas. A Java or Go Confluent deserializer reading what the publisher produced remains the open item; do it before relying on the bytes outside this repository. One thing to look at when doing so: the envelope subjects (`<topic>-value`) all share one schema id, and the message index in the frame (`[0]` for `Envelope`) is what selects the message.

