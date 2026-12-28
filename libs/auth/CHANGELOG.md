# Changelog — libs/auth

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`. A change that removes or alters an exported identifier, or alters behaviour this module's README documents, is a major-version change once the module is being tagged.

## [Unreleased]

- Fix: `Entries.DeleteUser` / `DeleteSessions` run `PUBLISH auth:wait-barrier` between the DEL and the `WAIT`. A delete retried after an unconfirmed one finds no key, so its DEL replicated nothing and the `WAIT` covered only an older write of its connection: on a connection the standby had acknowledged it answered at once, and a role change committed while the standby still held the entry (E2E R06). The barrier is a PUBLISH, not a key write: the auth Redis runs with noeviction, and when it is full Redis refuses SET (OOM) but still runs DEL, PUBLISH and WAIT, so revocations are still confirmed when the store is full (a SET barrier made them answer 503 then). No API change.

- `Entries.ReadUser`: the user entry alone, for a workflow's deciding step re-checking the user who started it (course Promote).

- `Authenticator.Optional()`: public routes with a caller-dependent answer (the course outline). A missing token passes as a visitor; a present one must pass `Require`.

- Redesign (2026-12-18): EdDSA access tokens carrying only user and session (`kid`, `aud`); signed refresh tokens (`NewRefreshToken`, `ParseRefreshToken`); authorization entries in the auth Redis with confirmed deletes (`Entries`, `WAIT`, `ErrNotConfirmed`); `Authenticator.Require` replaces `RequireAuth` and the token-version middlewares (`RequireFreshPrivilege*`, `TokenVersionRedisKey` are gone). `Identity` has `SessionID` instead of `TokenVersion`. `Entries.ReadUser` reads the user entry alone, for a deciding step that re-checks the user who started a flow (identity's ChangeRole).

- Doc (ADR-0037): README no longer says `libs/infra` installs an outbox actor resolver; the API runners pass the authenticated user to `libs/eventflow`. No code change.
- README and one comment: the strict (fail-closed) middleware is used by audit-api and analytics-api (the admin routes left the shared worker). No code change.

- Added `RequireFreshPrivilegeStrict`: `RequireFreshPrivilege` for admin-only routes of services without a durable token-version source; a Redis miss fails closed with 401 `token_stale` instead of reading as version 1 (E10). `RequireFreshPrivilege` and `RequireFreshPrivilegeWithSource` are unchanged. README documents the three miss behaviours.

- Security: bumped indirect dependencies to clear govulncheck findings reachable from this module's code (golang.org/x/net v0.58.0 to v0.60.0 and github.com/quic-go/quic-go v0.59.0 to v0.59.1 where present; github.com/moby/go-archive v0.2.0 to v0.3.0, github.com/klauspost/compress v1.18.6 to v1.20.2 and github.com/moby/sys/user v0.4.0 to v0.4.1 where present, test-only via testcontainers). No API change.

- Added `ArgonGate` (`NewArgonGate`, `Acquire`, `Hash`, `Verify`, `InFlight`) and `ErrArgonBusy`: a semaphore bounding concurrent argon2 computations, with waiters bounded by the request context and a queue timeout (F-26 residue). `HashPassword`/`VerifyPassword` are unchanged. Test-only dependency on `go.uber.org/goleak`.

- Added `TokenVersionSource`, `ErrUserNotFound` and `RequireFreshPrivilegeWithSource`: on a Redis miss the token version is read from the durable source and written back (F-03). `RequireFreshPrivilege` is unchanged.
- Added `NewDummyHash(cfg)`: dummy hash built from the configured Argon2 parameters (F-30). `DummyHash` is unchanged.

## [0.1.0] - not yet tagged

- Module created by the module split (ADR-0026, `docs/plans/module-split.md`). Nothing has been tagged; consumers reference it through a `replace` directive.
