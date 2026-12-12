#!/usr/bin/env bash
# Fails if a service other than the orchestrator hosts a Temporal worker or owns a
# Kafka event producer (ADR-0039): the orchestrator is the only process that runs
# workflows and the only one that publishes domain events. A service's workers are
# consumers and jobs; a service reaches Temporal only as a client (start a workflow,
# read its status) and exposes its steps on an internal API.
#
#   1. no non-test file of services/* (except services/orchestrator) imports
#      go.temporal.io/sdk/worker
#   2. no non-test file of services/* (except services/orchestrator) builds a Kafka
#      producer or the event publisher: eventbus.NewPublisher / NewPublisherFor /
#      LazyPublisher / KafkaPublisherFactory, kafka.NewProducer
#
# One allowed exception, listed below: audit-api's admin replay publishes a parked
# record back to its consumer's retry.<consumer> topic (a repair tool, not a domain
# event; it never publishes to an event topic).
#
# Usage: scripts/check-orchestrator-only.sh
set -euo pipefail
cd "$(dirname "$0")/.."

# files (relative to the repo root) allowed to build a producer, with the reason
allowed_producer() {
  case "$1" in
    services/audit/cmd/audit-api/*) return 0 ;; # replay to retry.<consumer> only
    *) return 1 ;;
  esac
}

fail=0
files=$(find services -name '*.go' ! -name '*_test.go' ! -path 'services/orchestrator/*' | sort)

bad=$(grep -l '"go.temporal.io/sdk/worker"' $files 2>/dev/null || true)
if [ -n "$bad" ]; then
  echo "FAIL a service other than the orchestrator imports go.temporal.io/sdk/worker (hosts a Temporal worker):"
  echo "$bad" | sed 's/^/       /'
  fail=1
else
  echo "ok   no service but the orchestrator hosts a Temporal worker"
fi

hits=$(grep -nE 'eventbus\.(NewPublisher|NewPublisherFor|LazyPublisher|KafkaPublisherFactory)\b|kafka\.NewProducer\b' $files 2>/dev/null || true)
unexpected=""
while IFS= read -r line; do
  [ -z "$line" ] && continue
  f=${line%%:*}
  if ! allowed_producer "$f"; then unexpected="$unexpected$line"$'\n'; fi
done <<<"$hits"
if [ -n "$unexpected" ]; then
  echo "FAIL a service other than the orchestrator builds a Kafka producer or the event publisher:"
  printf '%s' "$unexpected" | sed 's/^/       /'
  fail=1
else
  echo "ok   the orchestrator is the only event producer (audit-api's replay to retry topics is the one listed exception)"
fi
exit $fail
