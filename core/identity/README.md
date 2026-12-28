# core/identity

SmartCourse's identity service: accounts, sessions, roles, and the authorization entries every other API reads. It is one Go module with three binaries and one Postgres schema. It imports only `libs/*`, and no other service imports it.

The behaviour follows the redesign of 2026-12-17: the schema doc ("Schema identity") and the sequence doc (flows 1 to 5).

| Binary | What it is |
|---|---|
| `identity-api` (`cmd/identity-api`) | The public API (`/api/v1/auth/*`, `/me`, `/admin/users`), and the internal API the orchestrator calls for the identity workflow steps (`INTERNAL_API_ADDR`, default `:8190`, never published). It is the only service that signs tokens. |
| `identity-worker` (`cmd/identity-worker`) | Sends the verification and reset links over SMTP (a queued job). Deletes signups whose link expired, restarts stuck activations, and prunes ended sessions, old reset links and `flow_results`. It hosts no Temporal worker and publishes no event. |
| `identity-admin` (`cmd/identity-admin`) | The CLI that creates the first admin (`BootstrapAdminWorkflow`). Built into the identity-api image. |

## Layout

The role folders (`docs/plans/...`, the reference layout):
- `domain/`: users, roles, sessions, link lifetimes, errors, event payloads;
- `api/v1/`: request and response bodies;
- `mappers/`;
- `repository/user`, `repository/session`: plain SQL on the connection or transaction given;
- `services/account`: signup, the link, reset;
- `services/session`: login, refresh, logout, the Postgres fallback;
- `services/user`: `/me`, the admin list, role change, the `ActivateUser` and `ChangeRole` steps, the bootstrap, the cleanup;
- `handlers/v1/{auth,user}`, `controllers/v1/{auth,user}`: HTTP;
- `handlers/internalapi`: the internal steps;
- `jobs/`: the link mail and the scheduled jobs;
- `clients/mail`: the SMTP sender;
- `test/identitytest`: the services wired for tests, with the workflows run in process.

## Data

Schema `identity` (`migrations/identity/000001_identity`):
- `roles`: three fixed rows;
- `user_roles`: one role per user, primary key `user_id`;
- `users`: password and name are null until the link is clicked; a CHECK requires both unless the user is pending; the email is unique among users that are not deleted;
- `sessions`: no stored expiry;
- `email_verification_tokens` and `password_reset_tokens`: one live link per user;
- `flow_results`, and the `event_seq` sequence.

The binaries connect as `svc_identity` with `POSTGRES_SEARCH_PATH=identity,public`. Other services never read these tables: they read the authorization entries, and they keep event-fed copies.

## Flows

- **Signup** (direct): `POST /auth/register` takes the email only. One transaction saves a pending user and a 1-day link; the mail is queued after the commit.
  - The answer is the same 202 for any address.
  - A repeat, or `POST /auth/verify-email/resend`, replaces the link and restarts its day.
  - The cleanup job deletes a pending user with no password whose link is more than a day old. No event is needed, because no other service knew that user.
- **Activation** (workflow): `POST /auth/verify-email/confirm` (token, password, name) saves the argon2id hash and the name, then starts `activate-USERID` with the user id alone; the password never enters Temporal.
  - It does not wait: it answers 202 `{status: activating, message}` at once, with no `Location` (ADR-0048). The status read is login: 401 until the activation commits, then a session. The start uses `RetryFailedRuns`, as the restart job does.
  - The `ActivateUser` step sets the user active, deletes the link and describes `identity.user_activated` with the full row.
  - A second click joins the running activation. The restart job starts activation again for a verified user who is still pending and whose link is more than 2 minutes old (`domain.ActivationRestartGrace`). It only picks users who still hold a verification link, so it never activates a first admin the `identity-admin` CLI saved.
  - Every flow that touches a link (signup, resend, click, reset request, reset confirmation, activation) locks the user row first and the link row after it, one order.
- **Login, refresh, logout** (direct):
  - Login checks the password on its own argon2 pool. It opens a session (at most `SESSION_MAX_PER_USER`; the oldest ends) and writes the authorization entries while the user row is locked `FOR UPDATE` (a user's logins take turns, so concurrent logins never go past the cap). It returns an EdDSA access token (user and session, 15 min) and a signed refresh token.
  - Refresh locks the session and the user:
    - the current secret rotates the token and writes the entries again;
    - a genuine old secret was reused, so the session is deleted (entry first, confirmed by the standby);
    - a forged token changes nothing.
  - A session ends 7 days after its last refresh and never later than 30 days after login.
  - Logout deletes the entry, then the row.
- **The check on every request**: `libs/auth`. identity-api reads its own Postgres for a missing entry (`Sessions.Fallback`); the other APIs answer 401 `auth_entry_missing`.
- **Role change** (workflow `role-change-REQUESTID`): `PATCH /admin/users/{id}/role` (admin, rate-limited per admin). A change that changes nothing answers 200 with the user at once, and no workflow runs. Otherwise the API starts the workflow (memo: the target user's id) and answers 202 `{user_id, request_id, status: pending}` at once, with `Location: GET /admin/users/{id}/role-changes/{requestId}` (ADR-0048). That status read looks the run up in Temporal: `pending`, `completed` with the user's `role` and `user_status` now, `rejected` with the step's `reason` (such as `not_authorized`, `last_admin`, `email_taken`), or `failed` (`workflow_failed`, with the user's `role` and `user_status` now: the workflow can fail after its change committed, so failed does not claim nothing changed). A request id that is not a role change of that user is 404, and so is one older than the namespace's retention. The API puts the calling admin's id in the workflow input; the `ChangeRole` step, the deciding step, first re-reads that admin's authorization entry (before any lock) and refuses with `not_authorized` unless it says an active admin (an admin changing themselves is checked on their locked user row instead, since the step deletes that very entry and a retried attempt would find none). It then locks the set of admins and re-reads the acting admin's row under that lock (two admins suspending or demoting each other at once: the second is refused), then locks the user, deletes the user's entry with the standby's confirmation, refuses to leave no active admin, commits, and describes `identity.user_role_changed`. No entry is written; the next request rebuilds it under the lock. `GET /admin/users` (paged, name or email filter) gives the frontend the ids.
- **Password reset** (direct): the link lives 1 hour. Confirming it deletes every session entry (confirmed by the standby, 503 if not), then sets the hash and deletes the sessions.
- **Bootstrap**: `identity-admin` saves the first admin as pending with the password it was given, then runs `BootstrapAdminWorkflow`: activate, then make admin, both events in order. Run again, it confirms and changes nothing; if it stopped before activating, a rerun with the same email resumes it (a pending user with a password and no verification link is the CLI's own), unless another admin is active by then. If the make-admin step is refused after the activation committed, the workflow still publishes user_activated. The make-admin step runs with no actor, which the `ChangeRole` step allows only to make the first active admin.

## Stats check

`services/stats` serves the orchestrator's twice-daily check on the internal API: users who are not pending counted by role and status; for the 07:00 row-by-row compare of course's user_directory and notification's recipients, a page of those users (or given ids) as salted digests of what each copy should hold (directory: the name, nothing for a deleted user, whose row is compared by presence; recipients: email, name and status, a deleted user's without email or name); and the full-state resend (`resync.user_state`, an `event_seq` taken while the page is share-locked) of every user a page at a time or of given users. A deleted user is sent without email or name.

## Events

`identity.user_activated` and `identity.user_role_changed` (topic `identity.events`). Both are full-state: user id, email, full name, role, status. Each carries the `event_seq` taken in its transaction, so a mirror skips an event whose number is not greater than the one it holds.

## Configuration

identity-api needs:
- `JWT_PRIVATE_KEY` (Ed25519 seed) and `REFRESH_TOKEN_KEY`;
- `REDIS_*` (all three instances);
- `AUTH_REDIS_WAIT_REPLICAS` (default 1; 0 for a single dev Redis);
- the Temporal settings and its internal-API key.

identity-worker needs `SMTP_*` and `APP_PUBLIC_URL` (where the links point). Without `SMTP_HOST` the link jobs wait in the queue: no server consumes identity's critical queue. A link job that fails for good is deleted at once, not archived; its failed-events record keeps only the kind of link (no token, no address). This holds when the last attempt panics or times out too: the job is registered with `asynqx.Servers.RegisterSensitive`. A lease expiry (the worker was killed, or Redis was lost for longer than the lease) or an Asynq `CancelProcessing` can still let Asynq archive it without the handler; the every-minute job `identity:sweep-archived-links` deletes archived link mails (and no other archived task) from identity's queues, so such a task is gone within about a minute. See `env.example`.

## Tests

The integration tests run against real Postgres and Redis (`libs/testenv`).
- `services/account`: signup and activation, the link replaced, expiry and the cleanup, the second click, reset, the mail budget.
- `services/session`: login, the refusals that look the same, the limits, the session cap, rotation and reuse, every way a session ends, the rebuild after a flush, logout, the fallback, pruning.
- `services/user`: activation, a role change that deletes the entry, every refusal, two admins demoting each other, an unconfirmed delete that commits nothing, the list, the bootstrap.
- `handlers/internalapi`: the steps over HTTP, run twice, raced, and refused without a valid token.
- `cmd/*`: the binaries' wiring.
- `schemaisolation`: every flow as `svc_identity`.
