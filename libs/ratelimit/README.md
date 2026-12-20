# libs/ratelimit

GCRA rate limiting (ADR-0020) via `go-redis/redis_rate` — one atomic Redis call per check, replacing the naive `INCR`+`EXPIRE` fixed-window approach that allows roughly double the intended rate for traffic straddling a window boundary. That specific flaw is why this got a dedicated ADR rather than being three lines of ad-hoc Redis code.

**Used by** `identity-api` (per-IP middleware and the per-account login limit) and `course-api`.

This is the concrete case RFC §10.3 names as the one kind of shared state that must never live behind a `sync.Mutex`/`RWMutex`: rate-limit state is shared across every API replica, not one process, so it lives in Redis.

## What's here

- **`Limiter.Allow(ctx, key, limit)`** — the low-level check, exposed directly (not only through `Middleware`) so service-layer code can apply a limit keyed on something not knowable until the request body is parsed — per-account login attempts, where the account is the email in the body, not something route-level middleware can see. **Fails open** on a Redis error (RFC §13.4): a Redis outage degrades to "no rate limiting," never to "nobody can authenticate."
- **`New(rdb)`** — each Redis call is bounded by `Timeout` (150 ms). go-redis applies a context deadline to the connection only with `ContextTimeoutEnabled`, so `New` copies a client that lacks it (same address and credentials, its own pool). After a failed call Redis is skipped for one second. `WithLocalFallback` limits in process meanwhile; its table holds at most 100,000 keys, and when full it drops the keys whose budget is full again, then the least-limited ones, so a flood of new keys cannot reset a key that is deep in its limit.
- **`Limiter.Middleware(keyPrefix, limit)`** — per-client-IP limiting for a whole route group.
- **`AccountKey(scope, identity)`** — the shared key-format convention (`ratelimit:{scope}:acct:{identity}`, RFC §5.7) so callers building a per-account key stay consistent with `Middleware`'s own IP-keyed format without duplicating the prefix logic.

## Testing

Unit tests (`ratelimit_test.go`) cover failing open with the counter, the in-process fallback, its refill and its bound under a key flood, the 150 ms call timeout against a loopback Redis that never answers, the one-second breaker and its recovery, and a caller's own context error (not counted, breaker stays closed); no test needs the network; the login integration suite in core/identity covers the end-to-end effect.
