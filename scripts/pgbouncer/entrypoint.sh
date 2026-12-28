#!/bin/sh
# Writes PgBouncer's auth file from the role passwords in the environment
# (PgBouncer verifies SCRAM against plain-text entries and logs in to
# Postgres with them), then runs PgBouncer. Only the four service roles are
# listed: the Postgres superuser never goes through PgBouncer (migrations and
# operators connect to Postgres directly), so its password is not here.
set -eu
mkdir -p /tmp/pgbouncer
umask 077
{
  printf '"svc_identity" "%s"\n' "$SVC_IDENTITY_PASSWORD"
  printf '"svc_course" "%s"\n' "$SVC_COURSE_PASSWORD"
  printf '"svc_analytics" "%s"\n' "$SVC_ANALYTICS_PASSWORD"
  printf '"svc_notification" "%s"\n' "$SVC_NOTIFICATION_PASSWORD"
} > /tmp/pgbouncer/userlist.txt
exec pgbouncer /etc/pgbouncer/pgbouncer.ini
