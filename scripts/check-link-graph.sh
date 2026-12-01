#!/usr/bin/env bash
# Fails if a service binary links a package it shouldn't — the regression test
# for the Week 2 review's point that every binary used to build every domain
# module (and the Temporal SDK) through one shared composition root. Each
# binary is built from inside its own module with GOWORK=off, exactly as its
# Dockerfile does. See docs/plans/module-split.md.
#
# Each rule is: <module dir> <binary> <forbidden package prefixes, comma-
# separated, relative to the repo module path> <forbid the Temporal SDK: yes|no>
# <package budget>
# Add a line here when a new binary is created. When a binary legitimately
# starts using another module, change its line in the same PR.
#
# Telemetry (ADR-0032, Phase 7): every binary links libs/telemetry, which pulls
# in the OpenTelemetry SDK, the OTLP/HTTP exporter (and with it gRPC and
# protobuf), the Prometheus client and the GORM/go-redis tracing hooks. That is
# allowed for all four, deliberately, and it is what moved identity-api from
# 388 to 553 packages (analytics-api 453 -> 618, course-api 655 -> 725, worker
# 747 -> 813, counts from `go list -deps`). The forbidden lists below still
# keep Temporal, Asynq, Kafka and other services out of identity-api and
# analytics-api: telemetry must not become the excuse for a larger graph.
# The package budget is the count at the time of writing plus about 5%; raise
# it in the same PR as the dependency that needs it, never silently.
# LINK_BUDGET_SLACK (default 0) is added to every budget; scripts/test-guards.sh
# sets it negative to prove the budget check fails.
set -euo pipefail

cd "$(dirname "$0")/.."
mod=github.com/AmeerHussainEmumba/SmartCourse

# analytics-api MAY link libs/mongostore (ADR-0031 deviation note): the Failed
# Events metric is served from failed_events. identity-api stays forbidden, and
# so does every other forbidden prefix below; course-api's rule is unchanged.
# identity-worker MAY link libs/mongostore (ADR-0031: it parks a poison identity.outbox
# row in failed_events); that took it from 640 to 671 packages, budget 705.
# course-api serves HTTP only and must not link Kafka (libs/kafka, libs/eventbus),
# Asynq, MongoDB or libs/jobs; those are course-worker's (docs/plans/microservices-split.md §6).
rules=(
  "services/identity  identity-api  services/course,services/analytics,libs/temporal,libs/mongostore,libs/asynqx,libs/kafka,libs/eventbus,libs/jobs  yes 580"
  "services/identity  identity-admin services/course,services/analytics,libs/temporal,libs/mongostore,libs/asynqx,libs/kafka,libs/eventbus,libs/jobs  yes 580"
  "services/identity  identity-worker services/course,services/analytics                                                 yes 705"
  "services/analytics analytics-api services/identity,services/course,libs/temporal,libs/asynqx,libs/kafka,libs/eventbus,libs/jobs   yes 650"
  "services/analytics analytics-worker services/identity,services/course,libs/temporal                             yes 695"
  "services/course    course-api    services/identity,services/analytics,libs/kafka,libs/eventbus,libs/asynqx,libs/mongostore,libs/jobs no  765"
  "services/course    course-worker services/identity,services/analytics                no  875"
  "services/publishing publishing-worker services/identity,services/course,services/analytics,libs/asynqx,libs/kafka,libs/eventbus,libs/events,libs/mongostore,libs/relay,libs/idempotency,libs/ratelimit no 612 github.com/(segmentio|twmb|confluentinc|IBM/sarama|hibiken/asynq|golang-migrate|jackc/pgx|redis/go-redis)/|gorm.io/|go.mongodb.org/mongo-driver/v2/mongo$"
  "services/audit     audit-api     services/identity,services/course,services/analytics,libs/temporal,libs/asynqx   yes 655"
  "services/audit     audit-worker  services/identity,services/course,services/analytics,libs/temporal,libs/asynqx   yes 630"
  "services/notification notification-worker services/identity,services/course,services/analytics,libs/temporal  yes 695"
)
# publishing-worker (Wave B5, tightened in Wave C5): no Kafka, Mongo, Asynq or
# migration code and no other service; Temporal is its whole job. The last column
# is an extra regex for third-party packages. Since libs/runtime stopped importing
# libs/infra (a binary opts in with runtime.WithDependencies(infra.Connect)) the
# Postgres driver (pgx, gorm) and go-redis are forbidden too: the binary has no
# database and links none. It was 648 packages while it linked them through
# libs/runtime -> libs/infra; 583 when measured in Wave C5 (budget is that plus
# about 5%). audit-api and audit-worker also dropped (650 -> 624, 651 -> 600) but
# still link go-redis and gorm through libs/eventbus and libs/relay, so they do not
# forbid them.
slack=${LINK_BUDGET_SLACK:-0}

fail=0
for rule in "${rules[@]}"; do
  read -r dir bin forbidden no_temporal budget extra <<<"$rule"
  deps=$(cd "$dir" && GOWORK=off go list -deps "./cmd/$bin")

  pattern="^${mod}/(${forbidden//,/|})(/|\$)"
  if [ "$no_temporal" = "yes" ]; then
    pattern="${pattern}|^go\\.temporal\\.io/"
  fi
  if [ -n "${extra:-}" ]; then
    pattern="${pattern}|^(${extra})"
  fi

  if hits=$(grep -E "$pattern" <<<"$deps"); then
    echo "FAIL $bin links packages it must not:"
    sed 's/^/  /' <<<"$hits" | head -10
    fail=1
  else
    count=$(wc -l <<<"$deps" | tr -d ' ')
    limit=$((budget + slack))
    if [ "$count" -gt "$limit" ]; then
      echo "FAIL $bin links $count packages, which exceeds its package budget of $limit (raise it deliberately in scripts/check-link-graph.sh)"
      fail=1
    else
      echo "ok   $bin ($count packages, budget $limit)"
    fi
  fi
done

exit $fail
