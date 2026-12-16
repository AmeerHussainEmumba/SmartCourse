# core/orchestrator/workflows/course

> The workflow functions of the course flows, moved here from `libs/contracts/courseflow` on 2026-12-17. Their names, ids, input types and internal-API paths stay in `libs/contracts/courseflow`, which the services also import.

> Moved here from the service module (ADR-0039) so the orchestrator can host workflows without importing a service. The workflows run in the orchestrator; their steps are served by `course-api`'s internal listener (`core/course/handlers/internalapi`).

The course service's request-driven Temporal workflows other than publishing (ADR-0037): enrollment, withdrawal, lesson progress, archiving and certificates. Publishing keeps its own package, `publishflow`; both run on `course-worker`'s one queue (`TEMPORAL_COURSE_TASK_QUEUE`, default `course-flows`).

Every workflow has the same shape: a **database activity** (a course service method, one transaction, returns the event it produced) and then a **detached publish** of that event (`libs/eventflow`). The handler starts the workflow and waits only for the first half, so a Kafka outage never slows or fails a request.

| Workflow | Started by | Database step | Events |
|---|---|---|---|
| `EnrollWorkflow` | `POST /enrollments` | `enrollment.Service.DoEnroll` | `student_enrolled` |
| `WithdrawWorkflow` | `DELETE /enrollments/{id}` | `enrollment.Service.DoWithdraw` | `student_withdrawn` (none when already withdrawn) |
| `CompleteLessonWorkflow` | `PUT /enrollments/{id}/lessons/{key}/complete` | `progress.Service.DoMarkComplete` | `lesson_completed`, and `course_completed` for the last lesson |
| `ArchiveCourseWorkflow` | `POST /courses/{id}/archive` | `course.Service.DoArchiveCourse` (checks ownership) | `course_archived` |
| `IssueCertificateWorkflow` | the `certificate-issuer` Kafka consumer, from `progress.course_completed` | `certificate.Service.DoIssue` | `certificate_issued` |

## What is here

- `contract.go`: workflow and activity names, the input structs, and the workflow-id functions.
- `workflows.go`: the workflows and `Register`. They call activities by name (`eventflow.Change` / `eventflow.ChangeAsync`).
- The activities are HTTP clients of the course internal API in `core/orchestrator/activities`; the steps they call are in `core/course/handlers/internalapi` (ADR-0039); the Temporal-backed `Runner` that starts a workflow and waits is `eventflow.TemporalRunner`, built in `cmd/course-api/wire.go`.

## Workflow ids

An id names one **request**, not the business entity: `enroll-<student>-<course>-<hash of the Idempotency-Key, or a fresh uuid>`. A retried request attaches to the run in flight (`WorkflowIDConflictPolicy: USE_EXISTING`); a later request for the same student and course is a new run, which is what lets a student enroll again after withdrawing. "At most one active enrollment" stays the database's unique index. `IssueCertificateWorkflow` is the exception: its id comes from the id of the `course_completed` event, so a redelivered event starts nothing new.

## Errors

A rejection ("course full", "already enrolled", "not your enrollment") is returned from the activity through `eventflow.Fail`: a non-retryable failure carrying the original status and code, which the handler turns back into the same response (`eventflow.Decode`). Any other error is retried without an attempt limit (`eventflow.ChangeRetry`).

## Rules

- Names and the JSON shape of the inputs are wire format: Temporal stores them in history. Never rename one without a versioning plan.
- The workflow code imports no database or service code; `imports_test.go` fails if it does.
- Each database step runs inside `eventflow.Run`, which stores its result under the activity's identity: Temporal retrying an activity whose acknowledgement was lost returns the first result (same event, same ordering number) instead of changing the data twice. The `activities` lost-ack tests prove it for every step.

Tests: `go test ./courseflow/` (Temporal's in-process test environment, no Docker): result returned, events handed off, rejection not retried, infrastructure error retried, id rules. `core/course/test/flowtest` runs the same flows in process, with no Temporal, for the integration tests of this module.
