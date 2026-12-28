# Changelog — libs/events

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`.

## [Unreleased]

- Schema redesign PR 11 review fix (2026-12-20): the runtime stage of every image in this module is Alpine 3.25.1, pinned by its multi-arch index digest (was `alpine:3.20`, past its end of life, so `apk upgrade` and Trivy's ignore-unfixed hid fixes it would never get). The build stage is unchanged.

- New topic `resync.events` with `resync.user_state`, `resync.course_state` and `resync.enrollment_state` (the stats check's full-state repairs).

- `progress.lesson_completed` leaves the catalogue (lesson completion is a direct transaction with no event since the redesign); the `LessonCompleted` message stays in the proto for history.

- New events `course.course_unarchived` and `course.course_deleted` (schema redesign PR 6). `course.category_deleted` (`course.v1.CategoryDeleted`, the category id only; on `course.events`, keyed by the category id) records an admin's category delete for the audit log (owner's decision on DR-031); it is declared last in `course/v1/events.proto`. **Breaking (wire, fresh deploy only):** `CourseUnarchived` and `CourseDeleted` are declared before `CoursePublishFailed`, whose message index moved from 2 to 4; a record framed by the earlier code would not decode, and none exists (nothing is deployed). 15 subjects (3 envelope, 12 payload).

- Additive: `StudentEnrolled.course_title`, `StudentWithdrawn.course_title/reason/withdrawn_at`, `CourseCompleted.course_id/course_title` (the mails need the title; schema redesign PR 5). Goldens updated. **Breaking:** `TopicProgress` is removed and the `progress.*` events are on `TopicEnrollment` (keyed by the enrollment id, ordered with the enrollment's other events); `Topics()` and the envelope subjects drop `progress.events`.

- Redesign (2026-12-18): `identity.user_registered` becomes `identity.user_activated` (`UserActivated`); `identity.user_profile_updated` is removed; both identity events are full-state (user id, email, full name, role, status).

- README follows ADR-0037: events are described in workflow steps and published by `libs/eventflow` through `libs/eventbus`, not written to an outbox; the ordering header is `event_seq` (formerly `outbox_id`). `eventstest` is unchanged (its input is the event's JSON payload). No code change.
- Added `eventstest` (`Check`, `RequireConforms`): the producer payload-contract check, restoring the test lost with `services/worker`. Test-support package, additive.

- README: states which service binaries use the module (microservices split). No code change.

- Module created (Week 3 plan, ADR-0026).
- (historical: eight events when the module was created; eleven now, see the entry below that adds three) Protobuf contracts for the eight events services emit today (identity, course, enrollment, progress) and the `Envelope` (RFC §6.4); `course_published` carries `instructor_id`. Generated Go committed under `gen/`; `generate.sh` pins buf v1.75.0 and protoc-gen-go v1.36.11.
- Codec for the Confluent Schema Registry Protobuf wire format (`Encode`, `Decode`, `DecodeInto`), with a fuzz target for the decoder.
- `registry` package: net/http Schema Registry client (register, compatibility set/check, fetch by id).
- (historical: 12 subjects at creation; 15 now, four envelope subjects plus eleven payload subjects) `cmd/register-schemas`: idempotent bootstrap of 12 subjects at BACKWARD compatibility.
- `registry.Client.LatestSchema` and `registry.ErrSubjectNotFound`: the latest version of a subject with its global id, so a producer can frame messages and fill `Envelope.schema_version` without registering (used by the worker at start, ADR-0029). Additive.
- Golden files under `testdata/golden` as the CI guard for BACKWARD compatibility; `live`-tagged tests against a real registry.
- `progress.lesson_completed`, `progress.certificate_issued` and `course.publish_failed` (RFC §6.5 `LessonCompleted`, `CertificateIssued`, `CoursePublishFailed`): new payload messages, golden files, registered subjects (15 in all) and `Types()` entries. Additive: no existing message or field changed. `certificate_issued` deliberately omits the verification code.
