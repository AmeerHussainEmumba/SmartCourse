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

Keep the dumps encrypted, off the hosts they came from, for at least 30 days. Confirm the retention period with whoever owns Emumba's retention policy.

## Restore, in this order

1. **Postgres `smartcourse`.**
   - Restore the four schemas: `pg_restore --clean --if-exists --schema=<s>`.
   - Then run `scripts/db-roles.sh`, so the service roles' grants and search_path are in place.
2. **Postgres `temporal`.** Restore it before starting orchestrator-worker, so restored workflows resume.
3. **MongoDB.** Run `mongorestore --gzip --archive=...`. The TTL indexes expire anything already past 90 or 120 days.
4. **MinIO.** Mirror back, or restore object versions.
5. **Start the services.**
   - Redis starts empty. Users sign in again, because missing auth entries fail closed. Sweepers queue pending mail again.
6. **Run the stats check once.** Start `StatsCheckWorkflow` from the Temporal UI or CLI. This repairs analytics, the course user directory and notification recipients from the restored owners, so copies taken at a different moment converge.

## Drills

Restore the latest backups into a scratch environment once a quarter. Then run the E2E smoke scenarios (`make test-e2e` with `E2E_RUN=E01`) against it. Record the date, the time the restore took, and any step that failed.
