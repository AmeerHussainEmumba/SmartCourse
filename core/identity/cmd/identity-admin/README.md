# core/identity/cmd/identity-admin

Creates the platform's first admin. The HTTP API can only grant admin to an existing admin, so `tools/seed` and the E2E harness run this first.

```
IDENTITY_ADMIN_EMAIL     required
IDENTITY_ADMIN_PASSWORD  required (8 to 128 characters)
IDENTITY_ADMIN_NAME      optional, default "Administrator"
docker compose run --rm -e IDENTITY_ADMIN_EMAIL -e IDENTITY_ADMIN_PASSWORD identity-api identity-admin
```

It also needs `POSTGRES_DSN` (`svc_identity`), `POSTGRES_SEARCH_PATH=identity,public`, the three `REDIS_*_ADDR` and the Temporal settings. It signs no token, so `JWT_PRIVATE_KEY` is not needed.

Behaviour (sequence doc, flow 5): with no active admin yet, it hashes the password (argon2id) and saves a pending user with it; no link is needed. It then runs `BootstrapAdminWorkflow`, which activates the user and makes them an admin with the usual role-change step, publishing `identity.user_activated` then `identity.user_role_changed`.
- Run again with the same email, it confirms and changes nothing (exit 0, "already exists").
- With an admin already there and another email, it refuses (exit 2).
- The password and its hash are never printed.

Exit codes: 0 created or exists, 1 failure, 2 missing or invalid input.

Tests:
- `main_test.go`: exit codes, no secret in the output, the default name.
- `main_integration_test.go`: real Postgres as `svc_identity`. Twice gives one admin and two events; a second admin is refused.
