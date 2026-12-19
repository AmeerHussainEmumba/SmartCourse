# core/orchestrator/workflows/identity

The identity workflows (sequence doc, flows 1, 3 and 5). Their names, ids, input types and internal-API paths are in `libs/contracts/identityflow`, which the services also import. The workflows run in the orchestrator; their steps are served by `identity-api`'s internal listener (`core/identity/handlers/internalapi`).

| Workflow | Id | Started by | Steps |
|---|---|---|---|
| `ActivateUserWorkflow` | `activate-USERID` | `POST /auth/verify-email/confirm` (after it saved the password and name), identity-worker's restart job | `ActivateUser`: the user becomes active, the link is deleted, `identity.user_activated` with the full row. The input is the user id alone. |
| `ChangeRoleWorkflow` | `role-change-REQUESTID` | `PATCH /admin/users/{id}/role` | `ChangeRole`, the deciding step: it locks the admins and the user, deletes the user's authorization entry (confirmed by the standby), commits, and publishes `identity.user_role_changed`. The previous role and status and the new ones are returned for the course side that follows (below). |
| `BootstrapAdminWorkflow` | `bootstrap-admin-USERID` | the `identity-admin` command | `ActivateUser`, then `ChangeRole` to admin; both events. |

Each is the `libs/eventflow` shape: a step (one transaction in identity, its result stored in `flow_results`, so a retried step returns its first answer), then a detached publish of its events. The request waits about 5 s (`ResultTimeout` in identity-api); the workflow keeps running past that.

## How the HTTP behaviour is kept

- A refusal ("user not found", "last admin", "not pending") is an `*AppError` below 500. `eventflow.Fail` makes it a non-retryable failure, and `eventflow.Decode` gives the handler the same status, code and message.
- Anything else (a database error, an unconfirmed Redis delete) is retried with a capped backoff and no attempt limit.
- The password is hashed by identity-api before the workflow starts and never enters Temporal.

## Sensitive data in workflow history

Temporal keeps inputs, activity arguments and results for the namespace retention (7 days). They are encrypted by the payload codec (ADR-0038).

| What | Where |
|---|---|
| user id | every input |
| role, status | `RoleChangeInput`, `RoleChanged` |
| email, full name | the events' payloads (`EventInput.Payload`), handed to the publish workflow |

No password, hash or token is stored.

## The course side of a role change (sequence doc, flow 3)

When `ChangeRoleWorkflow` leaves a user suspended or deleted, or changes an instructor's role, it starts a detached `RoleChangeCourseStepsWorkflow` (`role-change-courses-<user>`, one per user) and answers: the admin waits only for the role. The child withdraws the user's active enrollments in batches of 500 (reason `suspended` or `user_deleted`; seats freed; events published in order) and, for an instructor, claims their live courses (`archive-<course>-system-<request>`, the request derived from the role change's id) and starts a system archive of each on the course queue (`CourseTaskQueue`, set by the worker), which skips the instructor check. A course another run holds (the instructor's own archive or delete, which may yet be refused) is claimed again every minute, up to an hour; then the course side parks itself (below).

Demotion and promotion (DR-036). A change that leaves an active user with another role than instructor, when they were an instructor, is a demotion: the course side claims their live courses as for a suspension, but the archives are `archive-<course>-demoted-<request>`, which mark the course `archive_cause = demoted`; the user's own enrollments are untouched; two passes (a first publish that raced the demotion is caught by the second). A change that makes the user an active instructor when they were not one (a promotion back, or the reactivation of a suspended instructor) runs one `UnarchiveDemotedCourses` step: it unarchives the courses a demotion archived (one `course_unarchived` each, published here in order; withdrawn students stay withdrawn) and reports as waiting those a demotion's archive or a delete still holds, which it tries again every minute, up to an hour, then parks like the claims; a course a demotion's archive has claimed but not yet archived is let go instead (that archive then changes nothing). Courses the owner archived, or a suspension or deletion archived, are never unarchived by it. The claim of a demotion stops when the entry says the user is an active instructor again; the unarchive stops when it says they are not one. A reactivation of a user who neither is nor was an instructor starts (or signals) the course side with kind `reactivated`: one `RecordRoleChange` step.

Parking (owner decision 2026-12-19). A step that waits for held courses (the claims of an archive, the unarchive of a promotion) tries 60 times, one a minute. If a course is still held after the 60th try, the course side neither fails nor retries without end: the `ParkCourseSteps` activity (`park.go`, run by the orchestrator worker over its MongoDB connection) writes an `audit_log` entry (action `course_steps_parked`, actor `system`, resource the user; it says how many courses are still live, or still archived, and why) and a `failed_events` record (consumer `workflow:RoleChangeCourseStepsWorkflow`, topic the task queue, aggregate the user, payload the `CourseStepsInput` as it stood, event id derived from `role-change-courses-<user>/<role change id>`), then the run ends without error (a newer change signalled meanwhile still runs). MongoDB down: the activity is retried like any step; the run ends only once the record is parked. `MONGO_URI` unset: the activity fails without retry and the run fails (`CourseStepsIncomplete`), visible in Temporal. An admin lists the record (`GET /api/v1/admin/failed-events`) and replays it (`POST /api/v1/admin/failed-events/{event_id}/replay`): audit-api starts the course side again with the stored input (`role-change-courses-<user>`; one already running for a newer change answers as started). The replay is safe: every course step stops on a seq older than the user's newest, so it never undoes a newer change. A replay that parks again turns the same record back to `parked`. It stores the input it parked with (the pass it was on), and a retried park activity counts once (`ParkInput.ParkID`). A suspension parked during its first pass withdraws once more before it parks, as no second pass follows. A role change that commits but cannot start or signal its course side in five rounds parks it the same way (reason "could not be started or told", the change's input), answers the committed change and does not fail (DR-039); the event handoff no longer gates the course side.

A step that reports `Stopped` (the user is no longer in the state the change asks for, or a newer change is recorded on the course side) ends the passes at once, with no two-minute wait for a second pass. A step that fails without retry still lets a change signalled meanwhile run before the run ends.

The kind (`suspended`, `demoted`, `promoted`, `reactivated`) is decided once by `ChangeRoleWorkflow` from the committed change and carried in `CourseStepsInput`/`CourseStepsChange`, so the course side never guesses it from the status and role. Every course step carries the change's seq; the course side records it per user (`course.role_change_seqs`) and a step whose seq is older than the recorded one stops. Ordering by seq inside one open run is not enough: a `ChangeRoleWorkflow` that stalled before starting its child could otherwise start a new run for an older change after a newer change's run closed.

Later role changes of the same user reach a running course side as a signal (`CourseStepsSignal`, `CourseStepsChange`: status, role, the user's event seq, the role change's id). Before every step and before it ends, the run keeps the newest change by seq (so signals that arrive out of order are harmless) and starts its passes again for it: a suspension or deletion withdraws and archives (its reason, its archive names), a demotion archives, an active instructor unarchives, and a reactivated non-instructor's run only records the change. A change that finds a run already open signals it (and starts again if it closed in between), so suspend, reactivate, suspend always ends with a course side for the last suspension, suspend then delete withdraws what is left as `user_deleted`, and demote, promote, demote ends with the courses archived by the last demotion.
