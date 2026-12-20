# Changelog — libs/contracts

## [Unreleased]

- `publishflow.Input` gains `PromoteBy` (`promote_by`, omitted when zero): the deadline for the publish run to begin Promote (claim plus `Timeout`). `Timeout` is no longer the run's execution timeout (the run has none, so a committed Promote is always handed off); `ReleaseAfter` is unchanged (2026-12-20, PR 4 review).

- **Breaking:** `publishflow` rewritten for the redesigned publish flow: new step names and paths, `Input`/`ReleaseInput` (ids only), `WorkflowID(draft, request)`, `ReleaseWorkflowID`, `Timeout`/`ReleaseAfter`, `Promoted`/`Released`. `internal.go` and the old DTOs (`PublishOutline`, `VersionRequest`, `MarkFailedRequest`, ...) are gone.

- New module: `courseflow`, `publishflow` and `identityflow` moved from `core/course` and `core/identity` (ADR-0039). `publishflow` gains the internal API types and paths (`internal.go`); its default task queue is `publish-flows`.

- `identityflow.RoleChangeInput` gains `ActorID`: the admin behind a role change, which the deciding step re-checks; zero for the first-admin bootstrap.
