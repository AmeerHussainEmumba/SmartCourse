# Changelog — services/identity

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`. A change that removes or alters an exported identifier, or alters behaviour this module's README documents, is a major-version change once the module is being tagged.

## [Unreleased]

- Bootstrap admin is serialized per email with a Postgres advisory lock (`Service.BootstrapAdmin`): two concurrent runs no longer both start the flow for the same pending user and both report `Created` (found as a roughly one-in-eight failure of `TestBootstrapAdmin_ConcurrentRunsCreateExactlyOneAdmin` on the combined stack). The failure message of that test now lists the events.

- Changed (ADR-0038 (b)): registration saves the user as `pending` with its verification token and starts `ActivateUserWorkflow` with the user id alone; the password hash and the email no longer enter Temporal. `RegisterUserWorkflow`, `RegisterUser`, `RegisterInput`, `Service.DoRegister` and `RegisterWorkflowID` are removed (`ActivateUserWorkflow`, `ActivateUser`, `ActivateInput`, `Service.DoActivateUser`, `ActivateWorkflowID` replace them; `BootstrapInput` is `{UserID}`). New user status `pending` (migration `000005_user_pending`); login and refresh refuse every status but `active`. New `Service.ActivatePendingUsers` and the `identity-worker` sweeper (`JOBS_PENDING_USERS_INTERVAL`, `PENDING_USER_GRACE`), the `identity_pending_users_stale` gauge and the `IdentityPendingUsersStale` alert. `Service.Register` (tests) answers 503 when the account is not active yet. The bootstrap command saves the admin as pending with a verified email and resumes an unfinished run when run again.
- Every binary that connects to Temporal (`identity-api`, `identity-worker`, `identity-admin`) now requires `TEMPORAL_PAYLOAD_KEY` (the payload codec, ADR-0038): what Temporal stores about a flow is encrypted. See `libs/temporal` and `env.example`.

- Changed (ADR-0037): `identity.user_registered`, `identity.user_role_changed` and `identity.user_profile_updated` are published by Temporal workflows (`identityflow`: `RegisterUserWorkflow`, `ChangeRoleWorkflow`, `UpdateProfileWorkflow`, `BootstrapAdminWorkflow`) instead of an outbox relay. HTTP behaviour is unchanged. `identity.Service` needs a runner (`WithRunner`); `Register`, `UpdateMe`, `UpdateUserRole` and `BootstrapAdmin` start a workflow and wait for its database step; the database steps are `DoRegister`, `DoUpdateProfile`, `DoChangeRole` and `SeedTokenVersion`. The role-change Redis write is its own retried activity and only ever raises the stored version.
- Added `identityflow` (contract and workflows), `activities` (the Temporal activities), `identitytest` (an in-process runner for tests). `identity-worker` runs the Temporal worker and the `flow_results` prune; the outbox relay and the outbox prune are gone. `identity-api` and `identity-admin` start workflows through a lazy Temporal client, so `identity-admin` now needs `identity-worker` running to complete.
- Tests: outbox-row assertions became assertions on the events the flows produce; workflow tests (Temporal test environment) and lost-acknowledgement activity tests added; the relay and outbox-prune tests were removed with the code they tested.


- Changed (`identity-worker`, internal): an Asynq job that exhausts its retries is parked in `failed_events` with consumer `job:<task type>` (`asynqx.ExhaustedHandler`, `ParkJob` on the worker's dead-letter sink; `buildAsynq` takes the park function). Without `MONGO_URI` it is only logged and archived, as before.

- `identity-worker`: the outbox relay now has a dead-letter sink (closes the ADR-0031 gap). With `MONGO_URI` set, a row the relay gives up on (unencodable event, attempts exhausted) is parked in MongoDB `failed_events` before it is marked published, and stays unpublished if parking is refused; without `MONGO_URI` it logs and drops as before (start-up warning). `MONGO_URI` stays optional. `cmd/identity-worker` gains `deadletter.go` (same shape as course-worker's); `buildRelay` takes a `relay.DeadLetterSink`. go.mod requires `libs/mongostore`; `Dockerfile.identity-api` and `Dockerfile.identity-worker` copy it (the link-graph rule forbids it only for identity-api and identity-admin).

- Asynq queues are namespaced per service: `identity-worker` prefixes its queues with `identity:` (`libs/asynqx` `Namespace`), so the workers can share one Redis database without taking each other's tasks (a worker used to archive another service's task as `handler not found`).
- Split into three binaries (docs/plans/microservices-split.md): `identity-api` (now on `libs/runtime`; `/metrics` only on the internal listener `METRICS_HTTP_ADDR`, no longer on the public router), `identity-worker` (new: publish-only relay over `identity.outbox`, the token-version re-seeder, `PruneOutbox` through `libs/jobs`) and `identity-admin` (new CLI: first admin from `IDENTITY_ADMIN_EMAIL`, `IDENTITY_ADMIN_PASSWORD`, optional `IDENTITY_ADMIN_NAME`; idempotent). Behaviour change: `RunTokenVersionReseeder` no longer runs in `identity-api`; it runs in `identity-worker`. `registerRoutes` in `cmd/identity-api` no longer takes a context.
- New: `Service.BootstrapAdmin` (one transaction: user, `identity.user_registered`, role change to admin, token version bump, `identity.user_role_changed`; existing accounts are never touched), `BootstrapAdminResult`.
- Tests use `env.ServiceDB(t, "identity")` (role `svc_identity`, search_path `identity,public`) instead of the owner connection. go.mod requires `libs/runtime`, `eventbus`, `relay`, `jobs`, `asynqx`, `kafka` (indirect: `events`, `idempotency`). Dockerfiles: `Dockerfile.identity-api` also installs `identity-admin`; new `Dockerfile.identity-worker`.

- identity-api wires telemetry in `cmd/identity-api/main.go`: tracing, RED metrics, `/metrics`, outbox gauges, bounded flush on shutdown (Phase 7).

- Security: bumped indirect dependencies to clear govulncheck findings reachable from this module's code (golang.org/x/net v0.58.0 to v0.60.0 and github.com/quic-go/quic-go v0.59.0 to v0.59.1 where present; github.com/moby/go-archive v0.2.0 to v0.3.0, github.com/klauspost/compress v1.18.6 to v1.20.2 and github.com/moby/sys/user v0.4.0 to v0.4.1 where present, test-only via testcontainers). No API change.

- identity-api now runs `Service.RunTokenVersionReseeder` (every 15s): when Redis has lost the `user:tv:<id>` keys, it re-writes every `token_version` above 1 with `SET NX`, detected via a 10-minute sentinel key. Shrinks the post-flush `token_stale` window on `course-api` from "until the next login/refresh" to about 15 seconds, with no cross-service call and no change to `course-api` (F-38 residue). New: `Service.ReseedTokenVersions`, `Repository.ListTokenVersionsAbove1`. `registerRoutes` in `cmd/identity-api` now takes a context.

- Register, login (including the unknown-email dummy comparison) and password-reset confirm now hash through `auth.ArgonGate`, so at most `ARGON2_MAX_CONCURRENT` argon2 computations run at once. A request that cannot get a slot within `ARGON2_QUEUE_TIMEOUT` (or whose client goes away) is answered 503 `temporarily_unavailable`, never counted as a failed login (F-26 residue).

- Login and refresh now seed the user's current `token_version` in Redis when it is missing (`SET NX`, never overwriting a newer value). Fixes instructors whose version is above 1 being rejected by `course-api` with `token_stale`, even on a freshly issued token, after a Redis restart (F-38).

- `POST /auth/register` now answers 202 with `{"message": ...}` and no session, identically for new and existing emails (F-32); sign in via `/auth/login`. `Service.Register` (direct callers, e.g. tools/seed) is unchanged; the route uses the new `Service.RegisterPublic`.
- Login: a suspended/deleted account answers 401 `invalid_credentials` like a wrong password (F-32); only failed attempts count toward limits: 5/min per account+IP and 20/min per account across IPs (F-31); dummy hash uses configured Argon2 (F-30).
- `/me` and `/admin/users/{id}/role` use `RequireFreshPrivilegeWithSource` (Postgres fallback on Redis miss) (F-03, F-11).
- Reset/verification tokens are single use atomically and a new request invalidates older unused tokens (F-14, F-15); per-IP limits on refresh/logout/reset/verify routes and a silent 5/hour per-address email budget (F-15).
- Role change: 404 before any side effect, 409 `last_admin` when it would remove the last active admin (F-33).

## [0.1.0] - not yet tagged

- Module created by the module split (ADR-0026, `docs/plans/module-split.md`). Nothing has been tagged; consumers reference it through a `replace` directive.
