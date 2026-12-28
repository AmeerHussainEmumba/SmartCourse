# libs/contracts/courseflow

The contract of the course flows, shared by the orchestrator and the services that start them: workflow names, workflow ids and id helpers, activity names, input and result types, and the internal-API paths and bodies (`contract.go`; the archive, unarchive and delete flows in `lifecycle.go`). `imports_test.go` keeps this package free of database and service imports.

## Workflow ids the status reads compute (ADR-0048)

course-api answers 202 without waiting and finds the run later from the id alone, so these ids are deterministic:

- `EnrollmentID(student, course, key)`: the enrollment id, a UUIDv5 of the student, the course and the Idempotency-Key. `EnrollWorkflowID(enrollmentID)` is `enroll-<id>`. The run's memo holds `EnrollMemoStudent` and `EnrollMemoCourse` (ids only), so the read answers only the student who asked.
- `WithdrawWorkflowID(enrollmentID)` (`withdraw-<id>`) and `RemoveWorkflowID(enrollmentID)` (`remove-<id>`): the student's withdrawal and the instructor's removal, one id per enrollment and kind.
- `CompleteWorkflowID(enrollmentID, lessonKey)`: `complete-<enrollment>-<lesson>`, the completion the last lesson starts.
- `UnarchiveWorkflowID(courseID, archivedAt)`: `unarchive-<course>-<archived_at in Unix µs>`, one per archived period.
- `DeleteCategoryWorkflowID(categoryID)`: `category-delete-<category>`.

All but enroll are started with `eventflow.RetryFailedRuns`: a refused or failed run can run again, a completed one is never repeated.

The workflow functions themselves live in [`core/orchestrator/workflows/course`](../../../core/orchestrator/workflows/course/README.md), with the only process that runs them. Never rename a name, id or JSON field here without a versioning plan: running workflows replay against them.
