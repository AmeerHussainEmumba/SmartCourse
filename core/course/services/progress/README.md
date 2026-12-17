# core/course/services/progress

File paths below are relative to `core/course/` (layout: `core/course/README.md`).

Lesson-level progress and course completion (RFC §4.3, §8.3).

## Why this module looks the way it does

**It never inserts `lesson_progress` rows — only updates them.** Rows are pre-created by `core/course/services/enrollment` at enrollment time (RFC §8.1 step 9). This module's job starts after that: mark a row complete, and check whether that completion finishes the course.

**`MarkComplete` is idempotent by construction, not by a special case.** The `UPDATE ... WHERE completed_at IS NULL` in `repository/progress/repository.go` means calling it twice on an already-completed lesson affects zero rows the second time — no branch needed to detect "already done," no risk of double-counting. `TestMarkComplete_IsIdempotent` asserts `completed_at` is byte-for-byte identical across both calls.

**Completion is checked against the CURRENT published version, not the version the student enrolled in** (RFC assumption A5). If an instructor republishes a course with a new lesson, a previously-completed student can correctly move back to incomplete — `isFullyComplete` in `repository/progress/repository.go` always counts lessons in `courses.published_version_id` at check time, never a version pinned at enrollment.

**Certificate issuance is not part of `MarkComplete`.** RFC §8.4 makes it asynchronous: `core/course/services/certificate` consumes `progress.course_completed` (a Kafka consumer in `course-worker`) and writes `progress.certificate_issued` in the transaction that inserts the certificate.

**Events produced (aggregate `enrollment`, key `enrollment_id`; `CompleteLessonWorkflow`, ADR-0037).** `MarkComplete` (ADR-0038) checks the enrollment, its status and the lesson from this service's own schema and starts the workflow WITHOUT waiting (the API answers `202` with a `Location` of the progress resource; the client polls `GET /enrollments/{id}/progress`); the workflow's database step, `DoMarkComplete`, repeats every check under the row lock, authoritative, which describes the events in the same transaction (taking their `event_seq` numbers) and returns them for a detached publish. `progress.lesson_completed` (`LessonCompletedPayload`: enrollment, student, lesson key, `completed_at`) is described when `markLessonComplete` changes a row, in the same transaction, so a lesson completes and is announced once: an idempotent repeat (RFC §8.3), a repeat on an already completed enrollment, a concurrent duplicate and a rejected request write nothing (added 2026-11-24, DR-026; lessons completed before that have no event). When the completion finishes the course it is followed by `progress.course_completed` (`CourseCompletedPayload`, unchanged on the wire). The payload structs live in `domain/progress_events.go`; this module does not import `libs/events`. The payload-contract test that ran them through the strict codec lived in the retired `services/worker` and was not carried over: today a drift from the schema is caught when the publish activity encodes the event for Kafka (the event is parked in `failed_events` and counted as `event_publish_total{outcome="parked"}`) and by the container E2E tests, not by a unit test in this module (unverified gap).

## Endpoints

| Method & path | Auth | Notes |
|---|---|---|
| `PUT /enrollments/{id}/lessons/{lessonKey}/complete` | owner | Idempotent |
| `GET /enrollments/{id}/progress` | owner | |

## Testing

Integration tests (`service_integration_test.go`, build tag `integration`, real Postgres): completion transitions only once every lesson is done (not before); idempotent re-marking; ownership rejection on both `MarkComplete` and `GetProgress` (the latter previously had zero coverage — `TestGetProgress_ReflectsRealStateAndRejectsNonOwner` is the regression test, asserting it reflects real marked-complete state, not just an empty/default shape).

HTTP-level tests (`handlers/v1/progress/progress_http_test.go`, build tag `integration`, real `gin.Engine`): `RegisterRoutes` boots without panicking (the regression test for a router-panic bug class found live in `core/course/services/course`, invisible to any Service-level test since it never touches gin's router at all); both endpoints reject a request with no `Authorization` header; a full authenticated round trip — mark a lesson complete, then read it back via `GetProgress` — works end to end over real HTTP; ownership is rejected (403, `not_your_enrollment`) at the HTTP layer the same way the service-level tests already prove it at the Go-call layer.

Run: `make test-integration`. Full index: `docs/guides/testing.md`.
