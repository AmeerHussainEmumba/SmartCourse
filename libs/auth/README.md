# libs/auth

Access tokens, refresh tokens, the authorization entries in the auth Redis, the middleware every API runs, argon2id password hashing and the opaque one-time tokens of the email links. `core/identity` owns the login, refresh, logout and reset flows; this package is the toolkit.

**Used by** the API binaries: `identity-api` signs tokens and writes and deletes entries; `course-api`, `analytics-api` and `audit-api` verify tokens and read entries; `course-api`'s steps (enroll, publish Promote) re-read the user entry (`Entries.ReadUser`). Of the workers, `identity-worker` builds `Entries` for the user and session services its jobs call, and `course-worker` links the package only through the course service packages; the others do not import it.

## The model (system design, "Security and operations"; sequence doc, flow 2)

- **Access token** (`jwt.go`): EdDSA (Ed25519), 15 minutes, header `kid`, claims `sub` (user id), `sid` (session id), `iss`, `aud`, `exp`. Nothing else: no role. Only identity holds the private key (`JWT_PRIVATE_KEY`); every API verifies with the public keys (`JWT_PUBLIC_KEYS`). The method is asserted on parse (no `alg: none`, no HS256 confusion).
- **Refresh token** (`refresh.go`): `<session id + 32-byte secret>.<HMAC>` under identity's `REFRESH_TOKEN_KEY`. Only the secret's SHA-256 is stored (`sessions.current_hash`). The signature tells a forged token (ignored, the session is left alone) from a genuine one; a genuine token whose secret is not the current one was reused, and identity ends the session.
- **Authorization entries** (`entries.go`): in the auth Redis, written only by identity:
  - `auth:user:<id>` holds `role|status`;
  - `auth:session:<id>` holds the user id.

  Both expire with the session. Identity writes them only while it holds the user row lock (login and refresh share-lock it, a role change locks it exclusively), so an old role is never written back. It deletes an entry before the database change it reflects and then runs `WAIT` (`AUTH_REDIS_WAIT_REPLICAS`, default 1) on the same connection, after a `PUBLISH auth:wait-barrier` (always replicated, and it moves the connection's replication offset to the primary's current one; a retried DEL that finds no key replicates nothing on its own). So a confirmed `WAIT` means the `AUTH_REDIS_WAIT_REPLICAS` replicas that acknowledged hold every earlier delete, including one a previous attempt made and the standby never confirmed; with the single standby the compose stack runs (`WAIT 1`), that is the standby a failover would promote. The barrier is a PUBLISH rather than a key write because the auth Redis runs with noeviction: when it is full Redis refuses SET (OOM) but still runs DEL, PUBLISH and WAIT, so suspend, demote, logout and password reset still work exactly when the store is full (logins, which write entries, do not; see `RedisMemoryNearLimit`). A delete the standby does not confirm returns `ErrNotConfirmed`: the caller refuses its change (503) and alerts, because a failover could otherwise bring the entry back.
- **Middleware** (`middleware.go`): `Authenticator.Require()` runs on every protected route. `Authenticator.Optional()` is for public routes that show more to a signed-in caller: no `Authorization` header passes through as a visitor; a header that is present is checked exactly as `Require` checks it (a bad or revoked token is refused, never downgraded to a visitor).
  1. It verifies the token.
  2. It reads both entries in one `MGET`.
  3. It requires the session to belong to the user and the user to be `active`.
  4. It puts `Identity{UserID, SessionID, Role}` in the context.

  Outcomes:
  - A missing entry answers 401 `auth_entry_missing` with a random `Retry-After` of 1 to 5 s, so after a flush the clients spread out their refreshes. identity-api instead reads its own Postgres (`WithFallback`).
  - A Redis error answers 503: nothing runs unchecked.
  - `RequireRole` follows on routes that need a role.

  A role change counts on the next request.
- **One-time links** (`tokens.go`): 32 random bytes, only the SHA-256 stored (verification and reset links).
- **Passwords** (`password.go`, `argon_gate.go`): argon2id with a concurrency gate, so a burst of hashing cannot starve the process.

## Tests

- `jwt_test.go`: the round trip, and the refusals (expired, another key, wrong audience, unknown kid, HS256, `alg: none`, tampered).
- `refresh_test.go`: the round trip, and forged tokens refused.
- `entries_integration_test.go`, against real Redis:
  - write, read and delete;
  - `WAIT` confirmed by a real standby, and `ErrNotConfirmed` once the standby is stopped;
  - a delete retried on another connection after an unconfirmed one stays `ErrNotConfirmed` while the standby is frozen (its DEL finds no key and replicates nothing, so only the PUBLISH barrier makes the `WAIT` cover the earlier delete; without it the test fails), and is confirmed once the standby is back;
  - with the store over `maxmemory` under noeviction (a SET is refused with OOM), a delete, a retried delete that finds no key, and a session delete are all still confirmed (with a SET barrier they failed with OOM);
  - every middleware outcome: no token, bad token, missing entry with `Retry-After`, valid, role changed (403), suspended, Redis down (503);
  - the fallback.
