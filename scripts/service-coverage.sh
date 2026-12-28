#!/usr/bin/env bash
# Per-service statement coverage by test tier (`make coverage`).
#
# For every service module (core/<svc>) it runs, with the workspace off
# (GOWORK=off) and -coverpkg=./... so a test in one package counts toward
# every package of the module it executes:
#
#   unit         go test -count=1 -coverpkg=./... ./...
#   integration  go test -count=1 -tags=integration -coverpkg=./... ./...
#                (unit tests run in it too; needs Docker for testcontainers)
#
# and merges the profiles block by block (a block counts as covered when any
# tier ran it). The E2E column merges in the profile of the last
# `make test-e2e-cover` run ($E2E_PROFILE, default
# test/e2e/.cover/report/profile.txt); without it the column prints "-".
#
# Printed table: service, statements, unit, unit+integration,
# unit+integration+E2E, target. The E2E counters are only as fresh as that
# run: re-run `make test-e2e-cover` after a production code change.
#
# Excluded from every column (the only exclusion): the test support packages
# core/<svc>/test/... (coursetest, identitytest, miniotest). They are fixtures
# imported only by _test.go files, never linked into a service binary.
#
# Environment:
#   COVER_TIERS   tiers to run (default "unit integration"; "unit" needs no Docker)
#   COVER_OUT     output directory (default .cover); profiles <svc>.<tier>.out,
#                 logs <svc>.<tier>.log, merged <svc>.merged.out, table.txt
#   E2E_PROFILE   merged E2E text profile (scripts/e2e-coverage-report.sh)
#   COVER_TARGET  target percentage (default 90)
#   COVER_SERVICES services to measure (default every core/<svc> with a go.mod)
#
# Exit status: 1 when a go test run fails, else 0 (a service under the target
# does not fail the run; the table shows it).
set -uo pipefail

cd "$(dirname "$0")/.."
root=$(pwd)
out=${COVER_OUT:-$root/.cover}
tiers=${COVER_TIERS:-unit integration}
e2e=${E2E_PROFILE:-$root/test/e2e/.cover/report/profile.txt}
target=${COVER_TARGET:-90}
mkdir -p "$out"
out=$(cd "$out" && pwd)

services=${COVER_SERVICES:-}
if [ -z "$services" ]; then
  for d in core/*/; do [ -f "$d/go.mod" ] && services="$services $(basename "$d")"; done
fi

prefix=github.com/AmeerHussainEmumba/SmartCourse/core/
fail=0

for svc in $services; do
  for tier in $tiers; do
    tags=
    [ "$tier" = integration ] && tags=-tags=integration
    echo "=== $svc $tier" >&2
    (cd "core/$svc" && GOWORK=off go test -count=1 $tags -coverpkg=./... \
      -coverprofile="$out/$svc.$tier.out" ./... > "$out/$svc.$tier.log" 2>&1) \
      || { echo "FAIL $svc $tier: see $out/$svc.$tier.log" >&2; fail=1; }
  done
done

# pct <svc> <profile>...: statement coverage of the union of the profiles'
# blocks of core/<svc>, test support packages excluded. A block is keyed by
# file:range and counts as covered when any profile has a non-zero count.
pct() {
  local svc=$1; shift
  local files=()
  for f in "$@"; do [ -s "$f" ] && files+=("$f"); done
  [ ${#files[@]} -gt 0 ] || { echo "-"; return; }
  awk -v p="$prefix$svc/" '
    FNR == 1 { next }
    index($1, p) == 1 && substr($1, length(p) + 1) !~ /^test\// {
      if (!($1 in n)) n[$1] = $2
      if ($3 > 0) hit[$1] = 1
    }
    END {
      for (k in n) { s += n[k]; if (k in hit) c += n[k] }
      if (s == 0) print "-"; else printf "%.1f%%\n", 100 * c / s
    }' "${files[@]}"
}

stmts() {
  awk -v p="$prefix$1/" 'FNR > 1 && index($1, p) == 1 && substr($1, length(p) + 1) !~ /^test\// { n[$1] = $2 }
    END { for (k in n) s += n[k]; print s + 0 }' "${@:2}" 2>/dev/null
}

{
  printf '%-13s %6s %8s %13s %18s %7s\n' service stmts unit unit+integ unit+integ+e2e target
  for svc in $services; do
    u=$out/$svc.unit.out; i=$out/$svc.integration.out
    [ -f "$u" ] || u=/dev/null
    [ -f "$i" ] || i=/dev/null
    ui=-; [ -s "$i" ] && ui=$(pct "$svc" "$u" "$i")
    uie=-; [ -s "$i" ] && [ -s "$e2e" ] && uie=$(pct "$svc" "$u" "$i" "$e2e")
    all=("$u" "$i"); [ -s "$e2e" ] && all+=("$e2e")
    printf '%-13s %6s %8s %13s %18s %6s%%\n' "$svc" "$(stmts "$svc" "${all[@]}")" \
      "$(pct "$svc" "$u")" "$ui" "$uie" "$target"
  done
  [ -s "$e2e" ] && echo "E2E profile: $e2e ($(date -r "$e2e" -u +%Y-%m-%dT%H:%MZ 2>/dev/null || stat -c %y "$e2e"))" \
    || echo "E2E profile: none at $e2e (run make test-e2e-cover)"
} | tee "$out/table.txt"

# Merged profile per service, for go tool cover -func/-html.
for svc in $services; do
  files=()
  for f in "$out/$svc.unit.out" "$out/$svc.integration.out" "$e2e"; do [ -s "$f" ] && files+=("$f"); done
  [ ${#files[@]} -gt 0 ] || continue
  {
    echo "mode: set"
    awk -v p="$prefix$svc/" 'FNR > 1 && index($1, p) == 1 && substr($1, length(p) + 1) !~ /^test\// {
        k = $1 " " $2; if (!(k in c) || $3 > c[k]) c[k] = $3 }
      END { for (k in c) print k, (c[k] > 0 ? 1 : 0) }' "${files[@]}" | sort
  } > "$out/$svc.merged.out"
done
echo "merged profiles: $out/<svc>.merged.out (cd core/<svc> && GOWORK=off go tool cover -func=$out/<svc>.merged.out)"

exit $fail
