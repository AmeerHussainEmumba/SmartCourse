# workflows/publish

`PublishCourseWorkflow` and `ReleasePublishWorkflow` (sequence doc, flows 7 and 8). Names, ids, paths and inputs are in `libs/contracts/publishflow`.

- **Input:** ids only (`publishflow.Input`: course and draft version), never content. The workflow id is `publish-<draft>-<request>`; every step checks, under the draft lock, that this run still owns the draft (`workflow_id` on the draft row), so a late step of an old run is refused.
- **Steps:** Start, Validate, then VerifyAssets beside BuildOutline (the first failure cancels the other), then Promote, the deciding step (it re-checks the instructor's authorization entry and swaps the draft in under the course's exclusive advisory lock). `course_published` is handed to a detached publish.
- **Retries:** a rejection (a 4xx from the step) is never retried; VerifyAssets tries 3 times (an upload may still be finishing), the other steps 5, Promote 10, Release without limit. The run's execution timeout is `publishflow.Timeout` (15 minutes).
- **Failure:** any failed step runs Release on a disconnected context with the step's activity name and the reason the course service gave (a fixed text for anything internal, `Reason`); the draft is unlocked with the failure recorded, the live version is untouched, and `publish_failed` is handed off.
- **ReleasePublishWorkflow:** started by course-worker's stale-publish job (`release-<publish workflow id>`) for a draft still locked `publishflow.ReleaseAfter` after its publish started; Release changes nothing if that run no longer holds the lock.
- **Not yet:** the recheck of active enrollments after a publish that removed lessons comes with completion (redesign PR 5); `Promoted.RemovedLessons` already says when it has work.

Tests: `core/orchestrator/activities/publish_test.go` runs both workflows in Temporal's test environment with the real activities against a fake course service over HTTP (happy path and identities, validation failure, asset retries, superseded run, server-error retries, the release workflow). The steps are tested against Postgres in `core/course/services/course/publish_integration_test.go`.
