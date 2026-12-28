# libs/cache

The Redis connection. `Open` connects to one of the three instances (auth: login entries and rate limits; queues: Asynq; cache: rebuildable data). Redis holds — never a source of truth (RFC §5.1). Every key written anywhere in this codebase must be reconstructible from PostgreSQL.

**Used by** `libs/infra` (`Connect` opens Redis for every binary that has dependencies: identity, course, analytics and notification binaries) and directly by `audit-api` (it reads the authorization entries in the auth Redis to check admin tokens; `token_version` is gone, ADR-0042). `audit-worker` does not use Redis.

`Open` connects and pings with a bounded timeout, the same fail-fast-at-boot shape as `libs/db.Open` — a misconfigured `REDIS_<ROLE>_ADDR` fails loudly at startup rather than surfacing as a mysterious failure on first use.

`Open` sets `ContextTimeoutEnabled`. A call then ends at the caller's context deadline. Without it, go-redis ignores the deadline on the socket, and a stalled Redis holds a request for its own timeouts (seconds).

## Who uses it, and for what

- `libs/auth`: the authorization entries (user and session) in the auth Redis.
- `libs/ratelimit` — GCRA rate-limit counters (ADR-0020), the one piece of shared state across replicas that must never live behind a Go `sync.Mutex` (RFC §10.3).
- `core/course/clients/outlinecache` — the version-scoped course outline cache: the catalogue (`core/course/services/catalogue`) reads through it, the publish flow's `RefreshCache` step, after Promote, writes the live version's key and drops the replaced version's key.

## Testing

`cache_test.go` (unit, no Docker) runs `Open` against a fake Redis that answers the handshake and then never replies. A GET with a 200 ms deadline must return within a second. `Open` is also exercised by every test that calls `libs/testenv.Setup`, which connects through it to a real, disposable Redis container.

## Tracing

`EnableTracing(client)` adds a go-redis hook: one CLIENT child span per command (or per pipeline) run under a request span, named after the command, never the key or arguments. `redis.Nil` is not an error. Hand-written instead of `redisotel` to avoid another module; `libs/infra` calls it only when tracing is on.
