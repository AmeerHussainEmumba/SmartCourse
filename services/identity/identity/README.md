# services/identity/identity

Users, credentials, roles, and every token type that authenticates a request: JWT access tokens, rotating refresh tokens, password-reset tokens, email-verification tokens.

## Why this module looks the way it does

**Three token types, one shape.** Refresh, password-reset, and email-verification tokens are all opaque random values handed to the client once; only a SHA-256 hash is ever stored (`libs/auth/tokens.go`). A database disclosure yields no usable token for any of the three. See ADR-0015 and `docs/rfc/differences-from-requirements.md` DR-008 (password reset / email verification weren't in the original brief — added deliberately, not by accident).

**Refresh rotation with reuse detection.** Every refresh issues a new token and marks the old one `replaced_by`. Presenting an already-replaced token means it was stolen — the entire `family_id` is revoked, not just the presented token. `TestRefresh_ReuseDetection_RevokesWholeFamily` in `service_integration_test.go` is the test that proves this actually happens, not just that the code intends it.

**The privilege-revocation check (ADR-0015 addendum).** `UpdateUserRole` bumps `users.token_version` in Postgres *and* writes the new value to Redis in the same request. `libs/auth.RequireFreshPrivilege` reads that Redis value on admin/privilege-mutating routes only — see `libs/README.md` for why this is a third, narrow layer rather than a general per-request check.

**No self-service role escalation.** `RegisterRequest` (`dto.go`) has no `role` field. Every new account is `student`/`active`. Becoming an instructor or admin is exclusively `PATCH /admin/users/{id}/role`, gated by `RequireRole("admin")` *and* `RequireFreshPrivilege` — see `handler.go`.

**Timing-safe unknown-account handling.** `Login` compares against `auth.DummyHash` even when the email doesn't exist, so response timing doesn't leak account existence (RFC §11.3). `TestLogin_UnknownEmail_SameErrorAsWrongPassword` asserts the two failure paths return identical error codes.

**Email delivery is a documented stopgap, not a gap.** `EmailSender` (`services/identity/clients/email`, aliased in `email.go`) is identity's own email seam; `LoggingEmailSender` just logs. Only the welcome email is really delivered (notification-worker consumes `identity.user_registered`, RFC §6.7, ADR-0014); verification and password-reset mail still go through this logging sender (`identity-api` and `identity-worker` both wire `LoggingEmailSender`). Swapping the implementation at wiring time in `services/identity/cmd/identity-api/wire.go` is the only change needed.

**Login is rate-limited twice, on purpose, against different attack shapes (ADR-0020, RFC §11.3).** A per-IP GCRA limit at the route level (`handler.go`) catches many guesses from one source. A separate per-account limit inside `Service.Login` itself (`ratelimit.AccountKey`, checked before the database is even touched) catches one attacker spreading guesses for one account across many IPs — a per-IP-only limit wouldn't. `TestLogin_PerAccountRateLimit_BlocksAfterThreshold` proves the account limit actually blocks the correct password once the budget is exhausted, not just that a limiter type exists.

**`UpdateMe` publishes `identity.user_profile_updated` (ADR-0024; as `UpdateProfileWorkflow`, ADR-0037).** Nothing in this module reads it back — it exists because `services/course/course`'s `instructor_mirror` (its own denormalized copy of every user's display name, fed from identity's events since schema-per-service rules out a live cross-schema join) needs to know when a name changes, not just when an account is first registered. `TestUpdateMe_PersistsChangeAndWritesProfileUpdatedEvent` proves the event is returned by the database step, not just that the profile update itself persists.

## Bugs found during review, and what they teach

Three real bugs were caught reviewing this module against the baseline requirements, each fixed alongside a test that would fail without the fix:

- **Password reset didn't revoke refresh tokens.** `ConfirmPasswordReset` bumped `token_version`, which only closes *access* tokens, and only on the narrow set of routes `RequireFreshPrivilege` guards (not `/auth/refresh`). A stolen refresh token kept working through a "successful" password reset. Fixed with `Repository.RevokeAllForUser` — proven by `TestConfirmPasswordReset_RevokesAllRefreshTokens`.
- **Concurrent `/auth/refresh` calls with the same token could both succeed.** `Refresh` read a token's state, then later wrote the rotation — two simultaneous calls both read "not yet rotated" before either committed. Same bug *shape* as the one ADR-0012 fixes for enrollment, just never applied here. Fixed the same way: `GetRefreshTokenByHashForUpdate` locks the row for the duration of the transaction, serialising concurrent callers. Proven by `TestRefresh_ConcurrentCalls_ExactlyOneSucceeds` (10 concurrent callers, exactly 1 succeeds).
  - **The fix itself had a subtler bug worth knowing about:** the first version called `RevokeFamily` inside the transaction and then `return errTokenInvalid` to reject the request — but returning a non-nil error from inside `gorm.DB.Transaction`'s closure rolls back everything written in it, including the revocation that was supposed to survive the rejection. Fixed by having that branch commit (`return nil`) and signal the rejection through a separate `reuseDetected` flag checked after the transaction. Worth internalizing: a side effect you want to keep and an error you want to return are not always compatible inside one `Transaction` closure.
- **`Register` returned a 500 if the verification email failed to send — after the user was already saved.** The transaction had already committed; a client seeing `500` reasonably assumes registration failed, when a real account exists. Fixed by logging the failure instead of returning it — consistent with `EmailSender` already being documented as best-effort. Proven by `TestRegister_DoesNotFailWhenEmailDeliveryFails`.

## Token-version cache repair

`course-api` cannot read `identity.users` (ADR-0024), so it trusts Redis `user:tv:<id>` and reads a missing key as version 1. `RunTokenVersionReseeder` (started by identity-worker, no longer by identity-api) repairs that after a Redis flush: when the `identity:tv:seeded` sentinel is missing it rewrites every `token_version` above 1 with `SET NX` (never overwriting a newer role-change write), then sets the sentinel with a 10-minute TTL. Login and refresh still seed their own user. Not covered: a single key evicted while the sentinel survives is repaired at the next login/refresh or when the sentinel expires.

**Accepted limitation (S-07, S-09; owner decision 2026-11-26).** Until the re-seeder has run (up to about 15 s after a flush, plus Redis and Postgres latency), a suspended instructor's already-issued access token can write in course-api again, because a missing key reads as version 1. After that its writes are refused. Separately, such a token can read its own course analytics in analytics-api until it expires (at most 15 minutes), because those routes do not check the token version. See `libs/auth/README.md` ("Accepted limitation") and `docs/plans/week-3-findings-security.md`.

## Endpoints

| Method & path | Auth | Notes |
|---|---|---|
| `POST /auth/register` | — | Always issues student role. Answers `202` with the same body whether or not the email exists (no tokens: log in afterwards); a new address gets a verification email, an existing one a password-reset email. The user is saved as `pending` (with its verification token, one transaction) and a workflow activates it a moment after the 202; a pending account cannot log in (refused like a wrong password), so a client retries the login with a short pause. If the workflow cannot be started the answer is `503` and a sweeper in `identity-worker` activates the saved user (ADR-0038). An email that is already pending answers the same 202, adds no row and sends no reset email |
| `POST /auth/login` | — | Only failed attempts count toward the limits (5/min per account+IP, 20/min per account). A suspended or deleted account answers like a wrong password (`401`) |
| `POST /auth/refresh` | — | Rotates the refresh token |
| `POST /auth/logout` | — | Idempotent; revokes the presented token only |
| `POST /auth/password-reset/request` | — | Always `202`, whether or not the email exists |
| `POST /auth/password-reset/confirm` | — | Revokes all refresh tokens + bumps `token_version` on success |
| `POST /auth/verify-email/resend` | — | Always `202` |
| `GET /auth/verify-email/confirm?token=` | — | |
| `GET /me`, `PATCH /me` | `RequireAuth` + token-version check | A demoted, suspended or deleted user's old token is refused (`token_stale`/`401`); on a Redis miss the version is read from Postgres, not assumed to be 1 |
| `PATCH /admin/users/{id}/role` | `RequireAuth` + `RequireRole(admin)` + `RequireFreshPrivilege` | `404` for an unknown id with no side effects; `409 last_admin` if the change would leave no active admin |

## Testing

- **Unit** (`libs/auth/*_test.go`): password hashing, JWT issue/parse, alg-confusion rejection — no database.
- **Integration** (`service_integration_test.go`, build tag `integration`): duplicate/case-insensitive email rejection, login failure-path equivalence, refresh rotation, reuse detection, the Redis token-version cache write, and — since this module's HTTP tier was added (below) alongside the rest of its `Service` surface — `Logout` (real revocation, and a no-op on an already-unknown token), `GetMe`/`UpdateMe` (including the `identity.user_profile_updated` event the step returns), and email verification's resend/confirm pair (no email-enumeration on resend, a no-op once already verified) — all against real Postgres and Redis via `libs/testenv`.
- **HTTP-level** (`identity_http_test.go`, build tag `integration`): this repo's first tier that boots a real `gin.Engine` and drives it with real `httptest` requests, rather than calling `Service` methods directly — route registration actually succeeding (the regression test for a gin router-panic bug class found live in `services/course/course`, ADR-0025), request binding/validation over real HTTP (not just that a DTO declares `binding` tags), and `RequireAuth`/`RequireRole` rejecting requests at the HTTP layer exactly where the route table says they should (`/me` with no token, `/admin/users/{id}/role` with no token and with a non-admin token).

Run: `make test` (unit) or `make test-integration` (integration, needs Docker). Full index: `docs/guides/testing.md`.
