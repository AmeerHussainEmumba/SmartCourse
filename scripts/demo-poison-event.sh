#!/usr/bin/env bash
# Produces ONE undecodable record (bytes that are not a schema-registry-framed
# event) to an event topic of the running compose stack, so that every consumer
# group on that topic cannot decode it, spends its retries and parks it in
# MongoDB failed_events (RFC §6.9). Use it to show the dead-letter path live:
#
#   scripts/demo-poison-event.sh              # topic course.events
#   scripts/demo-poison-event.sh identity.events
#
# Then list what was parked (admin token needed):
#   curl -sS localhost:8093/api/v1/admin/failed-events -H "Authorization: Bearer $ADMIN_TOKEN" | jq .
#
# The record is harmless: no handler runs, no aggregate changes, and a replay of
# it is refused (an undecodable record is never replayed). It only affects the
# topic's consumers' error counters; run it against a disposable stack.
# Uses the stack's own Kafka container; set COMPOSE_PROJECT_NAME if the stack
# was started under another project name.
set -euo pipefail
topic=${1:-course.events}
case "$topic" in
  identity.events|course.events|enrollment.events|progress.events) ;;
  *) echo "usage: $0 [identity.events|course.events|enrollment.events|progress.events]" >&2; exit 2 ;;
esac
marker="demo-poison-$(date +%s)"
printf '%s\n' "$marker" | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$topic"
echo "produced one undecodable record ($marker) to $topic; the consumers of $topic park it after their retries (a few seconds)"
