# Backup and restore runbook

Status: draft, pending review by the infrastructure owner. It says what each store holds, how to back it up, how to restore it and in which order. Nothing here is automated yet: the commands are for an operator, and the schedules are proposals.

## What holds what

| Store | Holds | Loss means | Backup |
|---|---|---|---|
| Postgres `smartcourse` (identity, course, analytics, notification schemas) | the system of record | everything | nightly `pg_dump` per schema, plus continuous WAL archiving in production |
| Postgres `temporal` | running workflows and their history | in-flight publishes, enrollments, archives and role changes | nightly `pg_dump` |
| MongoDB | parked events (`failed_events`), the 90-day event archive, the 120-day `audit_log` | parked events cannot be replayed; audit history | nightly `mongodump` |
| MinIO `smartcourse-assets` | lesson files | lesson content | bucket versioning, plus a nightly `mc mirror` to a second location |
| Redis auth | authorization entries (role and status per user) | nothing permanent: entries are rebuilt from identity on login and refresh | none (AOF and a standby cover restarts) |
| Redis queues | Asynq jobs and rate limits | queued mail and jobs; sweepers queue them again from Postgres | none (AOF covers restarts) |
| Redis cache | outline and dashboard caches | nothing: refilled from Postgres | none |
| Kafka | events in flight | events not yet consumed; the twice-daily stats check repairs the copies | none |

## Back up

Use direct Postgres connections, not PgBouncer. Run the commands as an operator role, not a service role.

```sh
# Postgres, one file per schema (custom format, restorable per schema)
for s in identity course analytics notification; do
  pg_dump "$POSTGRES_ADMIN_DSN" --schema="$s" --format=custom --file="smartcourse-$s-$(date +%F).dump"
done
pg_dump "$TEMPORAL_ADMIN_DSN" --format=custom --file="temporal-$(date +%F).dump"

# MongoDB
mongodump --uri="$MONGO_ADMIN_URI" --gzip --archive="mongo-$(date +%F).gz"

# MinIO (root or a read-only backup account)
mc mirror --overwrite local/smartcourse-assets backup/smartcourse-assets
```

Keep the dumps encrypted, off the hosts they came from. Dumps are kept 14 days and deleted after that (project owner's decision, 2026-12-22).

**The dumps hold personal data.** The identity dump holds every user's email, name and password hash; the course and notification dumps hold copies of names and emails; the MongoDB dump holds event payloads (names, emails) in the archive and in `failed_events`. So:

- A deleted account is gone from the live system at once. It stays in the dumps taken before the deletion until they are deleted, so it is fully gone from backups within 14 days. The privacy notice must state 14 days.
- Access to the dumps is restricted like access to production data: encrypted at rest, a named operator group, and every read logged.

Status: the project owner chose 14 days (2026-12-22). It is still to be confirmed with Emumba's retention-policy owner. No retention job exists yet: expired dumps must be deleted by hand until one does.

## Restore, in this order

1. **Postgres `smartcourse`.**
   - Restore the four schemas: `pg_restore --clean --if-exists --schema=<s>`.
   - Then run `scripts/db-roles.sh`, so the service roles' grants and search_path are in place.
2. **Postgres `temporal`.** Restore it before starting orchestrator-worker, so restored workflows resume.
3. **MongoDB.** Run `mongorestore --gzip --archive=...`. The TTL indexes expire anything already past 90 or 120 days.
4. **MinIO.** Mirror back, or restore object versions.
5. **Start the services.**
   - Redis starts empty. Users sign in again, because missing auth entries fail closed. Sweepers queue pending mail again.
6. **Re-apply what happened after the dump, before users are let in.** A restore rolls identity back to the dump's moment. Without this step, an account deleted after the dump comes back (a privacy breach), and a suspension or demotion made after the dump is undone (stale access).
   - Keep sign-in closed until this step is done (identity-api not routed).
   - List every `identity.user_role_changed` event with `occurred_at` after the dump time. The source is the MongoDB `events` archive if MongoDB was not restored; otherwise the `identity` Kafka topic within its retention. The events are full-state, so for each user only the newest one matters.
   - Apply each user's newest state through the admin API (`PATCH /admin/users/{id}/role`, which sets role and status: deleted, suspended, active). A user whose only later event is `identity.user_activated` signs up again. Each call runs the normal workflow, so the course side, the copies and the notifications follow. The route allows 30 calls a minute per admin.
   - Delete every row of `identity.sessions` and the outstanding verification and reset tokens (`identity.email_verification_tokens`, `identity.password_reset_tokens`), so no session or link revoked after the dump comes back. Everyone signs in again.
   - If neither source covers the whole gap (both lost, or the gap is longer than their retention), stop and escalate: the accounts changed in the gap cannot be known, so treat it as a privacy incident.
   - With continuous WAL archiving (production), restore to the latest point instead, and the gap is only the WAL not yet archived.
   - Status: procedure, not automated, not yet drilled.
7. **Run the stats check once.** Start `StatsCheckWorkflow` from the Temporal UI or CLI. This repairs analytics, the course user directory and notification recipients from the restored owners, so copies taken at a different moment converge.

## Drills

Restore the latest backups into a scratch environment once a quarter. Then run the E2E smoke scenarios (`make test-e2e` with `E2E_RUN=E01`) against it. Record the date, the time the restore took, and any step that failed.
