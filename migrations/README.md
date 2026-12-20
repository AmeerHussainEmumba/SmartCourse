# Migrations

Schema lives here as versioned SQL, applied by [`golang-migrate`](https://github.com/golang-migrate/migrate) — not GORM `AutoMigrate` (ADR §19.15: `AutoMigrate` can't express partial unique indexes, check constraints, or enums, all of which enforce real invariants in this schema, e.g. the partial unique index `uq_enrollments_live` (one live enrollment per student and course) and `UNIQUE (course_id, slot)` on `course_versions` (at most one live and one draft version per course)), and not Liquibase (`docs/rfc/differences-from-requirements.md` DR-010/DR-013 — confirmed not a hard requirement).

## Schema-per-service (ADR-0024)

Five migration sets: `platform` for the extensions, then one per Postgres schema of the four services that use Postgres. The schema redesign (ADR-0040) replaced every earlier migration with one fresh `000001` per service; existing local data does not carry over (wipe the volume). Since then course has two more migrations, `000002_archive_cause` (DR-036) and `000003_role_change_seq` (the role-change step guard), so the course set has three. Audit has no Postgres tables (its store is MongoDB) and the orchestrator has no database.

| Directory | Schema | Owns |
|---|---|---|
| `platform/` | (none) | `000001` installs the `citext` and `pg_trgm` extensions into `public`. |
| `identity/` | `identity` | `roles` (three fixed rows), `users`, `user_roles`, `sessions`, `email_verification_tokens`, `password_reset_tokens`, `flow_results`, the `event_seq` sequence. |
| `course/` | `course` | `categories`, `courses`, `course_prerequisites`, `course_versions`, `modules`, `lessons`, `enrollments`, `lesson_progress`, `certificates`, `user_directory` (names from identity's events), `flow_results`, `idempotency_keys`, the `event_seq` sequence. `000002_archive_cause` adds `courses.archive_cause` (the demotion marker: `demoted` when the system archived the course because its instructor was demoted while active, NULL for every other archive, cleared on unarchive). `000003_role_change_seq` adds `role_change_seqs`: per user, the newest role change (identity's `event_seq` of `user_role_changed`) whose course side has run a step; each role-change course step raises it first, in its own statement, and stops when a newer change is already recorded, so a late step of an older change cannot undo a newer one. |
| `analytics/` | `analytics` | `user_mirror`, `course_mirror` (with deleted tombstones and a `published` flag: a course is counted only once it was published), `enrollment_mirror`, `workflow_failures`. Figures are counted on read; nothing is stored pre-aggregated. |
| `notification/` | `notification` | `recipients`, `deliveries`. |

**Fresh database only.** The redesign rewrote each schema's migrations from `000001`; a database that ran the old sets (with `refresh_tokens`, the outboxes and `processed_events`) cannot be migrated forward. Nothing is deployed, so the redesign starts from an empty database (`make migrate-down-all`, or a new volume, then `make migrate-up`).

## Integration tables

There is no outbox (ADR-0037) and no `processed_events` (ADR-0041): consumers are idempotent by their own keys (a mirror skips an event whose `event_seq` is not newer than the row's `last_event_seq`; keyed inserts use `ON CONFLICT DO NOTHING`). A service whose workflow steps change data (identity, course) owns a `flow_results` table, the stored result of each step, and an `event_seq` sequence, the ordering number each of its events carries.

## Per-service Postgres roles

`scripts/db-roles.sh` (called by `make migrate-up` after the migrations, by `make db-roles`, and by the compose postgres init the first time the volume is created) creates `svc_identity`, `svc_course`, `svc_analytics`, `svc_notification`: `LOGIN`, no superuser, owning nothing, `USAGE` and DML on their own schema's tables and sequences only (and on tables the owner creates later, through default privileges), `EXECUTE` on the `public` functions (`citext`, `pg_trgm`), a `CONNECTION LIMIT` (`SVC_<X>_CONN_LIMIT`), and a role-level `search_path` of `<schema>, public`. `REVOKE ALL ON SCHEMA <service schema> FROM PUBLIC` for every service schema. Passwords come from `SVC_<X>_PASSWORD` in the environment (dev values in `env.example`); no migration carries a password. The roles do not run migrations: the owner (`POSTGRES_DSN`) does, and must be the same login that runs the script so the default privileges apply to the tables it creates. `libs/testenv` (`TestRolesCannotTouchOtherServiceSchemas` and friends) fails if any role can reach another service's schema.

## Warning: the name-collision hazard

`flow_results` and `event_seq` exist in more than one schema (identity and course). Postgres resolves an unqualified name to the **first** schema on the `search_path` that has it, silently. A connection with a combined path (the retired shared-worker path `platform,course,analytics,public` is the example) would read and write the wrong service's tables without any error. Every binary and every test connection must have exactly one service schema on its path (`<schema>,public`); owner-side SQL qualifies the name. `libs/testenv` makes `Env.DB` (the owner) use `public` only so unqualified use fails loudly; see its README.

**No foreign key crosses a schema boundary.** `courses.instructor_id`, `enrollments.student_id`, and `idempotency_keys.user_id` are plain `UUID` columns, not `REFERENCES identity.users(id)`: no application code reads across that boundary. A caller's role and status come from its entry in the auth Redis on every request (ADR-0042), not from a join. A user is deleted with `PATCH /admin/users/{id}/role` and status `deleted`, which keeps the row (soft delete), so the ids other schemas hold never dangle; the role-change workflow withdraws a deleted student's enrollments and archives a deleted instructor's courses through course-api (a demoted instructor's live courses too, DR-036). See ADR-0024 for the reasoning. `platform` owns no tables: its one migration only installs the `citext` and `pg_trgm` extensions.

Each service's `search_path` is its role's default (`ALTER ROLE ... SET search_path`, set by `scripts/db-roles.sh`), so bare table names in the repositories resolve to the right schema without every query being hand-qualified. Behind PgBouncer in transaction pooling (ADR-0046) the `search_path` startup parameter is ignored, so the role default is what applies; `libs/db.Open` reads `SHOW search_path` at startup and refuses to start if it is not `POSTGRES_SEARCH_PATH` (wired through `libs/config`). It also passes the value as a startup parameter, which matters only for a direct connection. See `docker-compose.yml` and `Makefile`'s `run-*` targets for the value each binary uses.

## Running migrations

```
make migrate-up                              # applies all five sets in order, then creates the DB roles (see below)
make db-roles                                # (re)creates the per-service roles and grants only
make migrate-down service=course             # rolls back one migration for one service
make migrate-down-all                        # full teardown, all sets, reverse order (the roles stay) — local dev reset only
make migrate-create service=course name=add_something
```

`make migrate-up`'s order is fixed and matters: `platform` first (its migration installs `citext`/`pg_trgm`, which `identity` and `course` need), then `identity`, `course`, `analytics`, `notification`. Order everywhere: `platform identity course analytics notification` (the Makefile's `MIGRATION_SERVICES`). Each service is tracked by its own `x-migrations-table` (e.g. `course_schema_migrations`) so the independent sequences don't collide on a single shared `schema_migrations` row.

Under the hood these call `golang-migrate`'s CLI via `go run`, against `$POSTGRES_DSN` (see `env.example`). Migrations run as an explicit step, never automatically on service start (RFC §5.8) — an API replica starting mid-rolling-restart must not race another replica to alter a table.

Test code (`libs/testenv`) runs the same five migration sets (and the roles script), in the same order, against each test's own ephemeral `testcontainers-go` Postgres — see that package for why tests always apply every service's schema regardless of which module is under test (fixtures commonly span schemas).

## Rules for adding a migration

- Every migration has a tested `.down.sql`. If a table can't be cleanly dropped (e.g. it has dependents), the down migration should say so via a comment, not silently no-op.
- Never edit a migration that has already been applied anywhere outside your own local database. Add a new one.
- Constraints (`CHECK`, partial unique indexes, foreign keys) belong in the migration, not only in application code — see `uq_enrollments_live` (one live enrollment per student and course) and `course_versions UNIQUE (course_id, slot)` (one draft and one live version per course) for why: these are invariants the database enforces so a race in application code can't violate them. Foreign keys only within a service's own schema (ADR-0024) — never across one.
- A migration's first statement (after `CREATE SCHEMA IF NOT EXISTS <schema>`, only needed in a service's first-ever migration) should be `SET search_path TO <schema>, public;` — every file in this directory follows this, so table names stay unqualified and match what `core/*/repository/*/repository.go` actually queries.
