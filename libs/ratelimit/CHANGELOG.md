# Changelog — libs/ratelimit

All notable changes to this module. Versioning policy: `docs/guides/versioning.md`. A change that removes or alters an exported identifier, or alters behaviour this module's README documents, is a major-version change once the module is being tagged.

## [Unreleased]

- Schema redesign PR 11 review fix (2026-12-20): `Timeout` now really bounds a call to a hung Redis. go-redis ignored the context deadline on the connection (no `ContextTimeoutEnabled`), so a Redis that accepted and never answered held a login for the client's read timeout (seconds); `New` now copies a client without the option into one with it. The in-process fallback no longer clears its whole table when a key flood fills it: it evicts the least-limited keys, so a limited key keeps its limit. Tests: a loopback never-answering Redis replaces the network-dependent timeout test, plus breaker recovery, caller context error and key-flood tests.

- Each Redis call is bounded by `Timeout` (150 ms). A failed call is counted (`ratelimit_redis_unavailable_total`) and logged; `WithLocalFallback` limits in process while Redis is down (identity's login, signup and reset limits) instead of failing open.

- `Middleware` now sets `Retry-After` (whole seconds, at least 1) on the 429 it returns, taken from the limiter's own retry time. Calls made through `Allow` directly (per-account limits) are unchanged. Test: `TestAdversarial_Verify_RateLimitNotBypassedBySpoofedHeaders` asserts it.

- README: states which service binaries use the module (microservices split). No code change.

- Security: bumped indirect dependencies to clear govulncheck findings reachable from this module's code (golang.org/x/net v0.58.0 to v0.60.0 and github.com/quic-go/quic-go v0.59.0 to v0.59.1 where present; github.com/moby/go-archive v0.2.0 to v0.3.0, github.com/klauspost/compress v1.18.6 to v1.20.2 and github.com/moby/sys/user v0.4.0 to v0.4.1 where present, test-only via testcontainers). No API change.

- Added `Limiter.Check` (non-consuming budget check, for failure-only limits) and `AccountIPKey` (F-31). Existing API unchanged.

## [0.1.0] - not yet tagged

- Module created by the module split (ADR-0026, `docs/plans/module-split.md`). Nothing has been tagged; consumers reference it through a `replace` directive.
