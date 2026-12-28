#!/usr/bin/env bash
# Turns the counters the instrumented service binaries wrote during an E2E run
# (E2E_COVER=1, GOCOVERDIR=<in>; test/e2e/harness/cover.go) into a report:
#
#   <out>/profile.txt        merged text profile of every core/ module
#   <out>/summary.txt        per-module and per-package statement coverage,
#                            with and without cmd/ (main and wiring)
#   <out>/<svc>.func.txt     per-function listing (go tool cover -func)
#   <out>/<svc>.html         annotated source (go tool cover -html)
#
# Usage: scripts/e2e-coverage-report.sh <covdata dir> [out dir]
# (`make test-e2e-cover` runs the suite and then this.)
set -euo pipefail

cd "$(dirname "$0")/.."
root=$(pwd)
in=${1:?usage: $0 <covdata dir> [out dir]}
out=${2:-$in/report}
in=$(cd "$in" && pwd)
mkdir -p "$out"
out=$(cd "$out" && pwd)

ls "$in"/covcounters.* >/dev/null 2>&1 || { echo "FAIL no counter files in $in (did the binaries exit through SIGTERM?)"; exit 1; }

prefix=github.com/AmeerHussainEmumba/SmartCourse/core/
go tool covdata textfmt -i="$in" -o "$out/profile.raw"
# textfmt can repeat a block once per binary that links the package: keep one
# line per block, counted when any binary ran it.
{
  head -1 "$out/profile.raw"
  tail -n +2 "$out/profile.raw" | awk '{ k = $1 " " $2; if (!(k in c) || $3 > c[k]) c[k] = $3 } END { for (k in c) print k, c[k] }' | sort
} > "$out/profile.txt"
rm -f "$out/profile.raw"

{
  echo "E2E coverage of the service modules ($(date -u +%Y-%m-%dT%H:%MZ), $(ls "$in"/covcounters.* | wc -l | tr -d ' ') counter files)"
  echo
  printf '%-14s %8s %8s %7s   %s\n' module stmts covered pct "pct without cmd/"
  tail -n +2 "$out/profile.txt" | awk -v p="$prefix" '
    index($1, p) == 1 {
      path = substr($1, length(p) + 1); split(path, seg, "/"); m = seg[1]
      n = $2; hit = ($3 > 0)
      s[m] += n; c[m] += n * hit
      if (path !~ "^" m "/cmd/") { s2[m] += n; c2[m] += n * hit }
      S += n; C += n * hit; if (path !~ "^" m "/cmd/") { S2 += n; C2 += n * hit }
    }
    END {
      for (m in s) printf "%-14s %8d %8d %6.1f%%   %6.1f%%\n", m, s[m], c[m], 100 * c[m] / s[m], (s2[m] ? 100 * c2[m] / s2[m] : 0)
      printf "%-14s %8d %8d %6.1f%%   %6.1f%%\n", "TOTAL", S, C, 100 * C / S, (S2 ? 100 * C2 / S2 : 0)
    }' | sort -f
  echo
  printf '%-70s %6s %6s %7s\n' package stmts uncov pct
  tail -n +2 "$out/profile.txt" | awk -v p="$prefix" '
    index($1, p) == 1 {
      f = substr($1, length(p) + 1); sub(/:.*/, "", f); pkg = f; sub(/\/[^\/]*$/, "", pkg)
      s[pkg] += $2; if ($3 > 0) c[pkg] += $2
    }
    END { for (k in s) printf "%-70s %6d %6d %6.1f%%\n", k, s[k], s[k] - c[k], 100 * c[k] / s[k] }' | sort
} > "$out/summary.txt"

for dir in core/*/; do
  svc=$(basename "$dir")
  [ -f "$dir/go.mod" ] || continue
  prof="$out/$svc.profile"
  { echo "mode: atomic"; grep "^${prefix}${svc}/" "$out/profile.txt" || true; } > "$prof"
  [ "$(wc -l < "$prof")" -gt 1 ] || continue
  (cd "$root/$dir" && GOWORK=off go tool cover -func="$prof" > "$out/$svc.func.txt" && GOWORK=off go tool cover -html="$prof" -o "$out/$svc.html")
done

cat "$out/summary.txt"
echo
echo "per-function listings and HTML: $out/<module>.func.txt, $out/<module>.html"
