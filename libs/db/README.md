# libs/db

The PostgreSQL connection (RFC §5.1 — Postgres is the single system of record). GORM provides the pool, transactions (`db.Transaction`) and query logging; every query in `core/` is hand-written SQL through `tx.Raw`/`tx.Exec` inside those transactions, with no GORM model CRUD or associations (RFC §5.9, `differences-from-requirements.md` DR-004 and its 2026-12-18 update).

**Used by** `libs/infra` (`Connect`) and `libs/testenv`; no service imports it directly. Every binary with a database reaches it through `libs/infra`, each connecting with its own per-service Postgres role (`POSTGRES_DSN`, `POSTGRES_SEARCH_PATH=<schema>,public`).

## What `Open` does beyond `gorm.Open`

- **Sizes the connection pool against the configured budget** (`MaxOpenConns`/`MaxIdleConns`, RFC §13.2) — pool sizing is a hard rule here, not a tuning afterthought: `MaxOpenConns × replicas` has to stay under Postgres's `max_connections` with headroom for migrations and operators.
- **Applies `search_path` as a DSN connection parameter, not a post-connect `SET`** (`dsnWithSearchPath`, ADR-0024) — a pool opens multiple physical connections, and `SET search_path` only affects the one connection that ran it. Putting it in the DSN makes pgx (the driver underneath `gorm.io/driver/postgres`) apply it as a startup parameter on every connection the pool opens, pooled or not. This is schema-per-service's actual enforcement mechanism: every `cmd/*` binary's `POSTGRES_SEARCH_PATH` env var flows through here.
- **Disables GORM's `AutoMigrate`** (`DisableForeignKeyConstraintWhenMigrating: true`) — the schema is owned entirely by `migrations/`, never inferred from Go structs.
- **Pings on open** with a bounded timeout, so a misconfigured DSN fails at boot with a clear error rather than surfacing as a mysterious failure on the first real query.

`Ping(ctx, gdb)` is the separate, lightweight function `/health/ready` calls on every request (`libs/router`) — never a query against a real table, just a connectivity check.

## Testing

`db_test.go` unit-tests the search_path guard (`normPath`, `searchPathErr`): behind PgBouncer the startup parameter is ignored and the role's default applies, so `Open` refuses a session `search_path` that is not `POSTGRES_SEARCH_PATH` (cosmetic spaces and quotes aside). The rest of `Open` (pool sizing, `search_path` injection, AutoMigrate disabled) is exercised indirectly by every integration test in the repo, all of which connect through it via `libs/testenv`.

## Tracing

`EnableTracing(gdb)` registers GORM callbacks that make each statement run under a request span a CLIENT child span (`SELECT courses`, `INSERT flow_results`, ...). Statement text carries bind placeholders, not values; an error records only its Go type, because a Postgres message can quote a row. A statement with no active span starts nothing. It is hand-written rather than `otelgorm`/the GORM OpenTelemetry plugin to avoid another module; `libs/infra` calls it only when tracing is on.
