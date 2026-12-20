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
# identity-worker MAY link libs/mongostore (ADR-0031: it parks a poison identity
# event in failed_events). The identity binaries link the Temporal SDK since the
# identity events are published by workflows (ADR-0037): identity-api and
# identity-admin start them, identity-worker runs them (658, 657 and 766 packages
# when measured, budgets are that plus about 5%).
# 2026-12-18 (redesign): identity-api may link libs/asynqx, the queue client
# only: verification and reset mail is queued as an identity job after the
# commit (system design), and identity-worker sends it. The scheduled jobs
# (libs/jobs) stay forbidden; the link job is its own package
# (core/identity/jobs/linkmail) so identity-api does not pull them in.
# identity-api 703 packages when measured; budget 740.
# 2026-12-19: audit-api links the Temporal SDK (libs/temporal): a replay of a
# parked course side starts the workflow again (owner decision 2026-12-19). It
# starts workflows only; no worker (scripts/check-orchestrator-only.sh).
# Measured 727 packages; budget is that plus about 5%.
# course-api serves HTTP only and must not link Kafka (libs/kafka, libs/eventbus),
# Asynq, MongoDB or libs/jobs; those are course-worker's (docs/plans/microservices-split.md §6).
# 2026-12-17: course-api 765 -> 785. The role-folder layout (core/course/README.md)
# split four subject packages into about twenty of the module's own (754 -> 768
# linked); no new library or third-party package is linked.
rules=(
  "core/identity  identity-api  core/course,core/analytics,libs/mongostore,libs/kafka,libs/eventbus,libs/jobs  no  740"
  "core/identity  identity-admin core/course,core/analytics,libs/mongostore,libs/asynqx,libs/kafka,libs/eventbus,libs/jobs  no  690"
  "core/identity  identity-worker core/course,core/analytics                                                 no  805"
  "core/analytics analytics-api core/identity,core/course,libs/temporal,libs/asynqx,libs/kafka,libs/eventbus,libs/jobs   yes 650"
  "core/analytics analytics-worker core/identity,core/course,libs/temporal                             yes 695"
  "core/course    course-api    core/identity,core/analytics,libs/kafka,libs/eventbus,libs/asynqx,libs/mongostore,libs/jobs no  785"
  "core/course    course-worker core/identity,core/analytics                no  875"
  "core/audit     audit-api     core/identity,core/course,core/analytics,libs/asynqx   no  765"
  "core/audit     audit-worker  core/identity,core/course,core/analytics,libs/temporal,libs/asynqx   yes 630"
  "core/notification notification-worker core/identity,core/course,core/analytics,libs/temporal  yes 695"
  "core/orchestrator orchestrator-worker core/identity,core/course,core/analytics,core/audit,core/notification,libs/db,libs/cache,libs/auth,libs/idempotency,libs/asynqx,libs/jobs no 760 github\.com/AmeerHussainEmumba/SmartCourse/libs/infra$|github\.com/jackc/|gorm\.io/|github\.com/redis/|github\.com/go-redis/"
)
# The orchestrator has no database access (ADR-0039): it links no Postgres driver
# (jackc/pgx), no gorm package at all (the handler/delivery code, the consumers and
# the database step helpers live in eventing/delivery, eventbus/consume and
# eventflow/step, which it does not import), none of this repo's connector
# packages (libs/db, libs/cache, the root of libs/infra: the observe sub-package is
# what libs/runtime uses and is fine) and no Redis client. database/sql from the
# standard library is linked through Prometheus's collectors; it is not a driver.
# The last column of a rule is an optional extra regex for third-party packages.
# audit-api and audit-worker dropped (650 -> 624, 651 -> 600) but still link
# go-redis and gorm through libs/eventbus and libs/eventing, so they do not forbid
# them.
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
