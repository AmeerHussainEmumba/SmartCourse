# Changelog — libs/contracts

## [Unreleased]

- `courseflow`: `BatchInput.Batch` (the batch's number within its phase) and `LifecycleInput.Batch` (carried across continue-as-new); the lifecycle steps store their results per workflow id and batch number (schema redesign PR 6 review fix).

- `publishflow.Input` gains `PromoteBy` (`promote_by`, omitted when zero): the deadline for the publish run to begin Promote (claim plus `Timeout`). `Timeout` is no longer the run's execution timeout (the run has none, so a committed Promote is always handed off); `ReleaseAfter` is unchanged (2026-12-20, PR 4 review).

- **Breaking:** `courseflow.CompleteWorkflowID(enrollment, lesson, request)` takes a request id, so a refused or not-finished completion is never replayed for a later click (PR 5 review fix, 2026-12-20). New: `CodeNamePending`, `CompleteNameAttempts`, `CompleteNameRetryFirst`.

- `courseflow`: the role change's course steps (`StudentBatchInput`, `ClaimArchivesInput`, `ClaimedArchives` with `Waiting`, `SystemArchiveRequest`) and reasons `suspended` and `user_deleted`. DR-036: `ClaimArchivesInput.Demoted`, `LifecycleInput.Demoted`, `DemotionArchiveWorkflowID` (read back by `InputFromWorkflowID`), `ArchiveCauseDemoted`, and the unarchive step of a promotion (`ActivityUnarchiveDemoted`, `PathUnarchiveDemoted`, `UnarchiveDemotedInput`, `UnarchivedDemoted`). Review fixes (2026-12-18): `Seq` on `StudentBatchInput`, `ClaimArchivesInput` and `UnarchiveDemotedInput`; `UnarchiveDemotedInput.RoleChangeWorkflow` (required); `UnarchivedDemoted.Released`; the reactivation's step `ActivityRecordRoleChange`, `PathRecordRoleChange`, `RoleChangeSeqInput`, `RoleChangeRecorded`.

- `courseflow` lifecycle: archive, unarchive and delete names, paths, ids (with `SystemArchiveWorkflowID` and `InputFromWorkflowID` for the restart job) and inputs. The category delete (DR-031, option A) adds `DeleteCategoryWorkflowName`, `ActivityDeleteCategory`, `PathDeleteCategory`, `DeleteCategoryInput` (actor and category) and `DeleteCategoryWorkflowID` (`category.go`).

- **Breaking:** `courseflow` rewritten: enroll (id from student, course and key), withdraw (reason self or removed), complete course, recheck (batches of 500; `Rechecked.Waiting` and `RecheckInput.Pass`/`Waiting` drive the retry passes, `RecheckRetryDelay`, `RecheckRunTimeout`, and since the PR 5 review fix `RecheckMaxPasses` = 48); `internal.go` and the archive and certificate flows are gone.

- **Breaking:** `publishflow` rewritten for the redesigned publish flow: new step names and paths, `Input`/`ReleaseInput` (ids only), `WorkflowID(draft, request)`, `ReleaseWorkflowID`, `Timeout`/`ReleaseAfter`, `Promoted`/`Released`. `internal.go` and the old DTOs (`PublishOutline`, `VersionRequest`, `MarkFailedRequest`, ...) are gone.

- New module: `courseflow`, `publishflow` and `identityflow` moved from `core/course` and `core/identity` (ADR-0039). `publishflow` gains the internal API types and paths (`internal.go`); its default task queue is `publish-flows`.

- `identityflow.RoleChangeInput` gains `ActorID`: the admin behind a role change, which the deciding step re-checks; zero for the first-admin bootstrap.
