# core/orchestrator/workflows/identity

The identity workflows (sequence doc, flows 1, 3 and 5). Their names, ids, input types and internal-API paths are in `libs/contracts/identityflow`, which the services also import. The workflows run in the orchestrator; their steps are served by `identity-api`'s internal listener (`core/identity/handlers/internalapi`).

| Workflow | Id | Started by | Steps |
|---|---|---|---|
| `ActivateUserWorkflow` | `activate-USERID` | `POST /auth/verify-email/confirm` (after it saved the password and name), identity-worker's restart job | `ActivateUser`: the user becomes active, the link is deleted, `identity.user_activated` with the full row. The input is the user id alone. |
| `ChangeRoleWorkflow` | `role-change-REQUESTID` | `PATCH /admin/users/{id}/role` | `ChangeRole`, the deciding step: it locks the admins and the user, deletes the user's authorization entry (confirmed by the standby), commits, and publishes `identity.user_role_changed`. The previous role and the new status are returned for the steps that follow (seat freeing and archiving an instructor's courses, redesign PR 7). |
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

When `ChangeRoleWorkflow` leaves a user suspended or deleted, it starts a detached `RoleChangeCourseStepsWorkflow` (`role-change-courses-<user>`, one per user) and answers: the admin waits only for the role. The child withdraws the user's active enrollments in batches of 500 (reason `suspended` or `user_deleted`; seats freed; events published in order) and, for an instructor, claims their live courses (`archive-<course>-system-<request>`, the request derived from the role change's id) and starts a system archive of each on the course queue (`CourseTaskQueue`, set by the worker), which skips the instructor check. A course another run holds (the instructor's own archive or delete, which may yet be refused) is claimed again every minute, up to an hour.

Later role changes of the same user reach a running course side as a signal (`CourseStepsSignal`, `CourseStepsChange`: status, the user's event seq, the role change's id). Before every step and before it ends, the run keeps the newest change by seq (so signals that arrive out of order are harmless): a reactivation ends it; a suspension or deletion starts its two passes again for that change (its reason, its archive names). A reactivation signals instead of cancelling, and a suspension that finds a run already open signals it (and starts again if it closed in between), so suspend, reactivate, suspend always ends with a course side for the last suspension, and suspend then delete withdraws what is left as `user_deleted`.
