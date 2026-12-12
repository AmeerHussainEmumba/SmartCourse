#!/usr/bin/env bash
# Mutation test for the module-boundary guards: copy the repo to a temp dir,
# inject one boundary violation at a time, and assert the right guard FAILS
# with the right message; then assert every guard PASSES on the clean tree.
# A guard that never fails is not a guard.
#
# Guards under test:
#   scripts/check-module-graph.sh       go.mod-level rules (who may require whom)
#   scripts/check-link-graph.sh         what each binary actually links
#   scripts/check-dockerfile-modules.sh Dockerfile COPY list vs replace closure
#   scripts/check-pending-e2e.sh        no E1 to E14 spec skipped as pending past its phase
#   scripts/check-e2e-map.sh            every e2e test mapped to services in test/e2e/scenario-map.json
#   scripts/check-dev-defaults.sh       dev defaults and credentials (checks A, B, C, D, G via tools/guardcheck);
#                                       every known bypass form of S-12 is a case below
#   GOWORK=off go build ./...           a module must build on its own
#
# Needs the Go module cache to already hold the repo's dependencies (the
# injections run `go mod tidy` offline, GOPROXY=off). A case whose setup
# cannot be completed offline is reported as SKIP, never as a pass.
#
# Usage: scripts/test-guards.sh [-k]     (-k keeps the temp dir for inspection)
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd -P)
keep=0; [ "${1:-}" = "-k" ] && keep=1
mod=github.com/AmeerHussainEmumba/SmartCourse

work=$(mktemp -d)
[ "$keep" -eq 1 ] || trap 'rm -rf "$work"' EXIT
echo "work dir: $work"

rsync -a --exclude .git --exclude '*.test' --exclude '.idea' "$root"/ "$work/base/"

pass=0; fail=0; skip=0
ok()   { echo "  PASS  $1"; pass=$((pass+1)); }
bad()  { echo "  FAIL  $1"; fail=$((fail+1)); }
skp()  { echo "  SKIP  $1"; skip=$((skip+1)); }

fresh() { rm -rf "$work/$1"; cp -R "$work/base" "$work/$1"; echo "$work/$1"; }

# expect_fail <label> <expected-regex> <dir> <command...>
expect_fail() {
  local label=$1 re=$2 dir=$3; shift 3
  local out rc
  out=$(cd "$dir" && "$@" 2>&1); rc=$?
  if [ $rc -eq 0 ]; then bad "$label: guard PASSED but must fail"; echo "$out" | tail -5 | sed 's/^/        /'
  elif ! grep -Eq "$re" <<<"$out"; then bad "$label: failed, but not with the expected message /$re/"; echo "$out" | tail -8 | sed 's/^/        /'
  else ok "$label"; fi
}

# expect_output <label> <expected-regex> <dir> <command...>: the output must match (the exit status is not checked)
expect_output() {
  local label=$1 re=$2 dir=$3; shift 3
  local out
  out=$(cd "$dir" && "$@" 2>&1)
  if grep -Eq "$re" <<<"$out"; then ok "$label"; else bad "$label: output lacks /$re/"; echo "$out" | tail -8 | sed 's/^/        /'; fi
}

expect_pass() {
  local label=$1 dir=$2; shift 2
  local out rc
  out=$(cd "$dir" && "$@" 2>&1); rc=$?
  if [ $rc -ne 0 ]; then bad "$label"; echo "$out" | tail -8 | sed 's/^/        /'; else ok "$label"; fi
}

# add a require+replace for another module of this repo to <modroot>/go.mod,
# the way `go get` / `go mod edit` would (a normal require-block entry)
add_dep() { # <modroot> <depdir e.g. services/course> <relpath e.g. ../course>
  (cd "$1" && GOWORK=off go mod edit -require="$mod/$2@v0.0.0" -replace="$mod/$2=$3")
}
TIDY_ERR=""
tidy_offline() { TIDY_ERR=$(cd "$1" && GOWORK=off GOFLAGS=-mod=mod GOPROXY=off go mod tidy 2>&1); }

echo
echo "== clean tree: every guard must pass =="
expect_pass "check-module-graph on the clean tree"      "$work/base" scripts/check-module-graph.sh
expect_pass "check-link-graph on the clean tree"        "$work/base" scripts/check-link-graph.sh
expect_pass "check-orchestrator-only on the clean tree" "$work/base" scripts/check-orchestrator-only.sh
expect_pass "check-dockerfile-modules on the clean tree" "$work/base" scripts/check-dockerfile-modules.sh
expect_pass "check-dev-defaults on the clean tree (S-12f: it used to exit 1 here)" "$work/base" scripts/check-dev-defaults.sh
for m in services/identity services/course services/analytics services/notification services/audit services/orchestrator; do
  expect_pass "standalone build of $m (GOWORK=off)" "$work/base/$m" env GOWORK=off go build ./...
done

echo
echo "== inject: identity's go.mod requires services/course =="
d=$(fresh c1); add_dep "$d/services/identity" services/course ../course
expect_fail "module graph rejects identity -> course" "FAIL services/identity requires services/course" "$d" scripts/check-module-graph.sh

echo
echo "== inject: a library requires a service =="
d=$(fresh c2); add_dep "$d/libs/auth" services/identity ../../services/identity
expect_fail "module graph rejects libs/auth -> services/identity" "FAIL libs/auth .*references a service or tool module" "$d" scripts/check-module-graph.sh

echo
echo "== inject: analytics requires identity (service -> service) =="
d=$(fresh c3); add_dep "$d/services/analytics" services/identity ../identity
expect_fail "module graph rejects analytics -> identity" "FAIL services/analytics requires services/identity" "$d" scripts/check-module-graph.sh

echo
echo "== inject: analytics-api imports the Temporal SDK =="
d=$(fresh c4)
cat >"$d/services/analytics/cmd/analytics-api/zz_inject.go" <<'EOF'
package main

import _ "go.temporal.io/sdk/client"
EOF
tsdk=$(awk '$1=="go.temporal.io/sdk" {print $2; exit}' "$d/services/course/go.mod")
(cd "$d/services/analytics" && GOWORK=off go mod edit -require="go.temporal.io/sdk@$tsdk")
if tidy_offline "$d/services/analytics"; then
  expect_fail "link graph rejects analytics-api -> go.temporal.io" "FAIL analytics-api links packages it must not" "$d" scripts/check-link-graph.sh
else skp "analytics-api imports temporal (go mod tidy offline failed: ${TIDY_ERR##*$'\n'})"; fi

echo
echo "== inject: identity-worker hosts a Temporal worker again =="
d=$(fresh c4b)
cat >"$d/services/identity/cmd/identity-worker/zz_inject.go" <<'EOF2'
package main

import _ "go.temporal.io/sdk/worker"
EOF2
expect_fail "orchestrator-only rejects a Temporal worker outside the orchestrator" "FAIL a service other than the orchestrator imports go.temporal.io/sdk/worker" "$d" scripts/check-orchestrator-only.sh

echo
echo "== inject: analytics-worker builds an event publisher =="
d=$(fresh c4c)
cat >"$d/services/analytics/cmd/analytics-worker/zz_inject.go" <<'EOF2'
package main

import "github.com/AmeerHussainEmumba/SmartCourse/libs/eventbus"

var _ = eventbus.NewPublisherFor
EOF2
expect_fail "orchestrator-only rejects a Kafka event producer outside the orchestrator" "FAIL a service other than the orchestrator builds a Kafka producer" "$d" scripts/check-orchestrator-only.sh

echo
echo "== inject: cmd/identity-api imports services/course =="
d=$(fresh c5)
cat >"$d/services/identity/cmd/identity-api/zz_inject.go" <<EOF
package main

import _ "$mod/services/course/course"
EOF
add_dep "$d/services/identity" services/course ../course
# course also needs libs/eventing and libs/temporal; without their replaces the standalone build already
# fails (a second guard layer), so give identity the full closure to test the link-graph rule itself
add_dep "$d/services/identity" libs/eventing ../../libs/eventing
add_dep "$d/services/identity" libs/temporal ../../libs/temporal
if tidy_offline "$d/services/identity"; then
  expect_fail "link graph rejects identity-api -> services/course" "FAIL identity-api links packages it must not" "$d" scripts/check-link-graph.sh
  expect_fail "module graph also rejects the go.mod edge"            "FAIL services/identity requires services/course" "$d" scripts/check-module-graph.sh
else skp "identity-api imports services/course (go mod tidy offline failed: ${TIDY_ERR##*$'\n'})"; fi

echo
echo "== inject: cmd/orchestrator-worker imports libs/db (the orchestrator has no database access, ADR-0039) =="
d=$(fresh c5b)
cat >"$d/services/orchestrator/cmd/orchestrator-worker/zz_inject.go" <<EOF
package main

import _ "$mod/libs/db"
EOF
add_dep "$d/services/orchestrator" libs/db ../../libs/db
if tidy_offline "$d/services/orchestrator"; then
  expect_fail "link graph rejects orchestrator-worker -> libs/db (a Postgres driver)" "FAIL orchestrator-worker links packages it must not" "$d" scripts/check-link-graph.sh
else skp "orchestrator-worker imports libs/db (go mod tidy offline failed: ${TIDY_ERR##*$'\n'})"; fi

echo
echo "== inject: cmd/orchestrator-worker imports gorm (no gorm package may be linked, ADR-0039) =="
d=$(fresh c5c)
cat >"$d/services/orchestrator/cmd/orchestrator-worker/zz_inject.go" <<'EOF'
package main

import _ "gorm.io/gorm"
EOF
gormv=$(awk '$1=="gorm.io/gorm" {print $2; exit}' "$d/services/course/go.mod")
(cd "$d/services/orchestrator" && GOWORK=off go mod edit -require="gorm.io/gorm@$gormv")
if tidy_offline "$d/services/orchestrator"; then
  expect_fail "link graph rejects orchestrator-worker -> gorm" "FAIL orchestrator-worker links packages it must not" "$d" scripts/check-link-graph.sh
else skp "orchestrator-worker imports gorm (go mod tidy offline failed: ${TIDY_ERR##*$'\n'})"; fi

echo
echo "== inject: service module loses the replace for a transitive lib =="
d=$(fresh c6)
grep -v "libs/ratelimit => " "$d/services/identity/go.mod" >"$d/services/identity/go.mod.new" && mv "$d/services/identity/go.mod.new" "$d/services/identity/go.mod"
expect_fail "standalone build of identity fails without the replace" "ratelimit|no required module|cannot find|reading|missing" "$d/services/identity" env GOWORK=off go build ./...
expect_fail "dockerfile check reports the REPLACE-GAP"          "REPLACE-GAP" "$d" scripts/check-dockerfile-modules.sh

echo
echo "== inject: Dockerfile misses a COPY / copies an extra module =="
d=$(fresh c7); grep -v "^COPY libs/ratelimit" "$d/Dockerfile.identity-api" >"$d/Dockerfile.new" && mv "$d/Dockerfile.new" "$d/Dockerfile.identity-api"
expect_fail "dockerfile check reports the MISSING copy" "MISSING from the Dockerfile" "$d" scripts/check-dockerfile-modules.sh
d=$(fresh c8); sed -i.bak 's#^COPY services/identity ./services/identity#COPY services/course ./services/course\nCOPY services/identity ./services/identity#' "$d/Dockerfile.identity-api" && rm -f "$d/Dockerfile.identity-api.bak"
expect_fail "dockerfile check reports the EXTRA copy" "EXTRA COPY" "$d" scripts/check-dockerfile-modules.sh

echo
echo "== inject: go.work lists a module whose replace target is gone =="
d=$(fresh c9); rm -rf "$d/libs/ratelimit"
expect_fail "standalone build of identity fails when a replaced lib is missing" "ratelimit|no such file|reading" "$d/services/identity" env GOWORK=off go build ./...

echo
echo "== inject: identity-api imports libs/mongostore (still forbidden) =="
d=$(fresh c11)
cat >"$d/services/identity/cmd/identity-api/zz_inject.go" <<EOF
package main

import _ "$mod/libs/mongostore"
EOF
add_dep "$d/services/identity" libs/mongostore ../../libs/mongostore
if tidy_offline "$d/services/identity"; then
  expect_fail "link graph rejects identity-api -> libs/mongostore" "FAIL identity-api links packages it must not" "$d" scripts/check-link-graph.sh
else skp "identity-api imports mongostore (go mod tidy offline failed: ${TIDY_ERR##*$'\n'})"; fi

echo
echo "== inject: analytics-api imports libs/mongostore (allowed, ADR-0031) and libs/asynqx (forbidden) =="
d=$(fresh c12)
out=$(cd "$d" && scripts/check-link-graph.sh 2>&1)
if grep -q "^ok   analytics-api" <<<"$out"; then ok "link graph lets analytics-api link libs/mongostore (it does on the clean tree)"; else bad "link graph rejects analytics-api"; echo "$out" | tail -5 | sed 's/^/        /'; fi
cat >"$d/services/analytics/cmd/analytics-api/zz_inject.go" <<EOF
package main

import _ "$mod/libs/asynqx"
EOF
add_dep "$d/services/analytics" libs/asynqx ../../libs/asynqx
if tidy_offline "$d/services/analytics"; then
  expect_fail "link graph rejects analytics-api -> libs/asynqx" "FAIL analytics-api links packages it must not" "$d" scripts/check-link-graph.sh
else skp "analytics-api imports asynqx (go mod tidy offline failed: ${TIDY_ERR##*$'\n'})"; fi

echo
echo "== telemetry in every binary is allowed, but the package budget is enforced =="
d=$(fresh c13)
out=$(cd "$d" && scripts/check-link-graph.sh 2>&1)
if grep -q "^ok   identity-api" <<<"$out" && grep -q "^ok   analytics-api" <<<"$out"; then ok "link graph lets identity-api and analytics-api link libs/telemetry and its OpenTelemetry/gRPC closure"; else bad "link graph rejects telemetry in identity-api or analytics-api"; echo "$out" | tail -5 | sed 's/^/        /'; fi
expect_fail "link graph fails when a binary exceeds its package budget" "exceeds its package budget" "$d" env LINK_BUDGET_SLACK=-200 scripts/check-link-graph.sh

echo
echo "== check-pending-e2e: a spec that goes back to a skip, a stale allowlist entry, a deleted spec =="
expect_pass "check-pending-e2e on the clean tree" "$work/base" scripts/check-pending-e2e.sh
d=$(fresh c14)
perl -0pi -e 's/(func TestE2E_E03_DuplicateDelivery\(t \*testing\.T\) \{\n)/$1\tt.Skip("pending: Phase 3 - back to a skip")\n/' "$d/test/e2e/scenarios_pipeline_e2e_test.go"
expect_fail "pending-e2e guard fails when E03 goes back to a skip" "FAIL E03 is still skipped as pending" "$d" scripts/check-pending-e2e.sh
d=$(fresh c15)
perl -0pi -e 's/(ALLOWED=")/$1\nE03 Phase-3/' "$d/scripts/check-pending-e2e.sh"
expect_fail "pending-e2e guard fails when an allowlisted spec is implemented but still listed" "FAIL E03 is implemented .* remove its line" "$d" scripts/check-pending-e2e.sh
d=$(fresh c16)
perl -0pi -e 's/func TestE2E_E05_KafkaDownThenUp/func notASpec_E05_KafkaDownThenUp/' "$d/test/e2e/scenarios_resilience_e2e_test.go"
expect_fail "pending-e2e guard fails when a spec is deleted" "FAIL E05: found 0 spec functions" "$d" scripts/check-pending-e2e.sh

echo
echo "== check-e2e-map: an e2e test with no map entry, a map entry with no test =="
expect_pass "check-e2e-map on the clean tree" "$work/base" scripts/check-e2e-map.sh
d=$(fresh m1)
printf '\nfunc TestE2E_E99_Unmapped(t *testing.T) {}\n' >>"$d/test/e2e/scenarios_pipeline_e2e_test.go"
expect_fail "e2e-map guard fails when an e2e test has no entry" "FAIL TestE2E_E99_Unmapped is an e2e test with no entry" "$d" scripts/check-e2e-map.sh
d=$(fresh m2)
perl -0pi -e 's/func TestE2E_E05_KafkaDownThenUp/func TestE2E_E05_Renamed/' "$d/test/e2e/scenarios_resilience_e2e_test.go"
expect_fail "e2e-map guard fails when the map names a renamed or deleted test" "names TestE2E_E05_KafkaDownThenUp, which is not" "$d" scripts/check-e2e-map.sh

echo
echo "== check-dev-defaults (S-12): every bypass form of the guard must still be caught =="
DD=scripts/check-dev-defaults.sh
# A: a service with a signing key must pin APP_ENV: development, in every form compose accepts
d=$(fresh dd1); perl -0pi -e 's/APP_ENV: development/APP_ENV: production/g' "$d/docker-compose.yml"
expect_fail "dev-defaults A: map-form APP_ENV: production" "FAIL \[A\]" "$d" $DD
d=$(fresh dd2); perl -0pi -e 's/\nvolumes:\n/\n  zz-list:\n    image: alpine:3.20\n    environment:\n      - APP_ENV=production\n      - JWT_SIGNING_KEY=local-dev-only-signing-key-do-not-use-elsewhere-32b\n\nvolumes:\n/' "$d/docker-compose.yml"
expect_fail "dev-defaults A: list-form environment with APP_ENV=production (S-12e)" "FAIL \[A\]" "$d" $DD
d=$(fresh dd3); perl -0pi -e 's/APP_ENV: development/APP_ENV: \$\{APP_ENV:-production\}/' "$d/docker-compose.yml"
expect_fail "dev-defaults A: APP_ENV from a substitution that defaults to production" "FAIL \[A\]" "$d" $DD
# B: a comment (or an unused list) is not a rejection of the published keys
d=$(fresh dd4); perl -0pi -e 's/var knownPlaceholderKeyMarkers = \[\]string\{.*?\n\}/var knownPlaceholderKeyMarkers = []string{} \/\/ production placeholder weak keys: replace-with local-dev-only/s' "$d/libs/config/config.go"
expect_fail "dev-defaults B: markers list emptied, a comment still says production and placeholder (S-12a)" "FAIL \[B\]" "$d" $DD
d=$(fresh dd5); perl -0pi -e 's/if reason := weakSigningKey\(cfg\.JWT\.SigningKey\); reason != ""/if reason := ""; reason != ""/' "$d/libs/config/config.go"
expect_fail "dev-defaults B: the check is no longer called" "FAIL \[B\]" "$d" $DD
# C: credential literals in every string form
d=$(fresh dd6); printf 'package inject\n\nconst dbPassword = `hunter2hunter2hunter2`\n' >"$d/libs/errors/zz_inject.go"
expect_fail "dev-defaults C: raw (backtick) string credential (S-12d)" "FAIL \[C\]" "$d" $DD
d=$(fresh dd7); printf 'package inject\n\nvar apiKey = "sk_live_" + `0123456789abcdef`\n' >"$d/libs/errors/zz_inject.go"
expect_fail "dev-defaults C: concatenated credential" "FAIL \[C\]" "$d" $DD
d=$(fresh dd8); printf 'package inject\n\nvar secretKey = []byte(`hunter2hunter2hunter2`)\n' >"$d/libs/errors/zz_inject.go"
expect_fail "dev-defaults C: []byte conversion of a credential" "FAIL \[C\]" "$d" $DD
d=$(fresh dd9); printf 'package inject\n\nvar cfg = struct{ Password string }{Password: "hunter2hunter2"}\n' >"$d/libs/errors/zz_inject.go"
expect_fail "dev-defaults C: struct field credential" "FAIL \[C\]" "$d" $DD
# D: a comment mentioning APP_ENV is not a refusal to seed in production
d=$(fresh dd10); perl -0pi -e 's/env != "" && env != "development"/false \/* APP_ENV env production *\//' "$d/tools/seed/main.go"
expect_fail "dev-defaults D: the environment check disabled, comments still mention APP_ENV (S-12b)" "FAIL \[D\]" "$d" $DD
# G: ports published beyond loopback, inline and list form
d=$(fresh dd11); perl -0pi -e 's/\["127\.0\.0\.1:5433:5432"\]/["5433:5432"]/' "$d/docker-compose.yml"
expect_fail "dev-defaults G: inline ports on all interfaces next to default credentials (S-12c)" "FAIL \[G\]" "$d" $DD
d=$(fresh dd12); perl -0pi -e 's/- "127\.0\.0\.1:9002:9000"/- "9002:9000"/' "$d/docker-compose.yml"
expect_fail "dev-defaults G: list-form port on all interfaces" "FAIL \[G\]" "$d" $DD
d=$(fresh dd13); perl -0pi -e 's/\["127\.0\.0\.1:27017:27017"\]/["27017:27017"]/' "$d/docker-compose.yml"
expect_output "dev-defaults G: a port without credentials in its service is a WARN" "WARN \[G\]" "$d" $DD

echo
echo "== known weakness probe (informational, not counted as pass/fail) =="
d=$(fresh c10)
printf '\nrequire %s/services/course v0.0.0\n' "$mod" >>"$d/services/identity/go.mod"
if (cd "$d" && scripts/check-module-graph.sh >/dev/null 2>&1); then
  echo "  GAP   check-module-graph.sh does not see a single-line 'require <mod> <ver>' directive (it only scans"
  echo "        'require (' blocks): identity -> services/course slipped through. go get/go mod edit write block"
  echo "        entries, so this needs a hand-edited go.mod, but the guard should still handle it."
else
  echo "  ok    single-line require directives are detected"
fi

echo
echo "summary: $pass passed, $fail failed, $skip skipped"
[ "$fail" -eq 0 ]
