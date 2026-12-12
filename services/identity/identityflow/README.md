# services/identity/identityflow

The identity service's request-driven Temporal workflows (ADR-0037): registration, role and status change, profile update and the first-admin bootstrap. Each follows the shape of `libs/eventflow`: a database activity (an `identity.Service` method, one transaction, returns the event it produced), then a detached publish of that event. There is no outbox.

| Workflow | Started by | Steps |
|---|---|---|
| `RegisterUserWorkflow` | `POST /auth/register`, `Service.Register` | `RegisterUser` (user + email-verification token, `identity.user_registered`) |
| `ChangeRoleWorkflow` | `PATCH /admin/users/:id/role` | `ChangeRole` (role, status, `token_version`, `identity.user_role_changed`), then `SetTokenVersion` (Redis) |
| `UpdateProfileWorkflow` | `PATCH /users/me` | `UpdateProfile` (`identity.user_profile_updated`) |
| `BootstrapAdminWorkflow` | the `identity-admin` command | `RegisterUser` (verified), `ChangeRole` (admin), `SetTokenVersion` |

`identity-api` and `identity-admin` start them (`eventflow.TemporalRunner` on `TEMPORAL_IDENTITY_TASK_QUEUE`, default `identity-flows`) and wait for the database step; `identity-worker` runs them, with the publish workflow and activity of `libs/eventflow`, on one worker capped at `TEMPORAL_MAX_CONCURRENT_ACTIVITIES`. The workflows call their activities by name and import no database or service code (`imports_test.go`).

## How the HTTP behaviour is kept

- A rejection ("email taken", "user not found", "last admin") is an `*AppError` below 500; `eventflow.Fail` makes it a non-retryable failure and `eventflow.Decode` gives the handler the same status, code and message back. The enumeration-safe `202` of registration is unchanged: the handler maps `email_taken` as before.
- Anything else (a database error) is retried by Temporal with a quick capped backoff and no attempt limit, and the request waits at most as long as its own deadline (then `503`). The activity is safe to repeat: `eventflow.Run` stores its result in `flow_results` in the same transaction as the change.
- The password is hashed, and the verification token generated, in the handler before the workflow starts (argon2 stays behind its concurrency gate). The raw verification token stays in the handler for the email.

## The Redis token version

A role change must make the revocation visible right away. `SetTokenVersion` runs after the database commit as its own activity, retried without limit, and the request waits for it, as the old code did (it answered `503` if Redis refused). It is safe to repeat and to run out of order: the activity is a Lua script that only ever raises the stored version, so a late write of an older version cannot reinstate a revoked token. The token-version re-seeder in `identity-worker` still repairs a flushed Redis.

## Sensitive data in workflow history

Temporal stores every workflow input, activity argument and result in its database (the event history) for the namespace's retention period, These identity fields are stored there (encrypted, see below):

| Field | Where | Note |
|---|---|---|
| `Email`, `FullName` | `RegisterInput`, `ProfileInput`, the event payload | personal data; the same values already go to Kafka in the event |
| `PasswordHash` | `RegisterInput` (registration, bootstrap) | an Argon2id hash, never the plaintext; kept out of the activity's result and of `flow_results` |
| `VerifyTokenHash` | `RegisterInput` | the SHA-256 of the verification token; the raw token is never sent |
| `UserID`, `Role`, `Status`, token version | role-change inputs and results | |

Not stored: the plaintext password, the raw verification token, refresh tokens, JWTs.

**Encrypted at rest in Temporal (ADR-0038).** The Temporal client and every worker carry the payload codec (`libs/temporal`): inputs, results and failure messages are AES-256-GCM ciphertext in Temporal's database, so the fields above are not readable from the Temporal UI or the database without `TEMPORAL_PAYLOAD_KEY`. What the codec does not protect: workflow ids (they contain user ids), search attributes, memos, workflow and activity type names, and call headers (the actor id). There is no codec server, so the UI shows ciphertext on purpose; to read a payload an operator decodes it with the key. Do not put anything secret in a workflow id. Do not add a field to an input without adding it to this table.

## Wire format

Workflow and activity names and the JSON shape of the inputs are stored in workflow history: never rename one without a versioning plan (running workflows replay against this code).

## Tests

`go test ./identityflow` runs the workflows in Temporal's in-process test environment (stub activities registered by name): the result reaches the caller, the event is handed off, a rejection is not retried and publishes nothing, a database or Redis failure is retried. `services/identity/activities` has the integration tests of the activities against Postgres and Redis (a repeated activity changes nothing). `services/identity/identitytest` runs the flows in process for tests of anything that starts them.
