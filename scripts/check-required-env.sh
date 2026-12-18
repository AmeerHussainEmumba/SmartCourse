#!/usr/bin/env bash
# Proves RFC §11.8 / acceptance row X-6-ENV for every binary: each required
# variable, when unset, stops the process at start-up with an error that names
# it, and no server is started.
#
# For each of the eleven binaries the script
#   1. builds it (GOWORK=off, in its own module, into a temp dir),
#   2. reads the groups the binary asks libs/config for from its
#      config.Requirements{...} literal (so the list cannot drift from the code)
#      and expands them to variables the way libs/config/config.go does,
#   3. starts the binary with a complete dummy environment taken from
#      env.example, once per required variable with that one variable unset,
#   4. asserts the process exits non-zero within TIMEOUT_S seconds, its output
#      names the variable, and it never says it is listening.
# Configuration is validated before any connection is made, so no Docker and no
# running service is needed; a binary that gets past validation would try to
# connect, miss the time limit and be reported as FAIL.
#
# A binary that requires no variable (Requirements{}) has nothing to unset and
# is reported as such.
#
# Usage: scripts/check-required-env.sh        (exit 1 if any FAIL)
#        TIMEOUT_S=10 scripts/check-required-env.sh   (default 5)
set -uo pipefail
here=$(cd "$(dirname "$0")/.." && pwd -P)
cd "$here" || { echo "FAIL [tooling] cannot enter $here"; exit 1; }

if ! command -v go >/dev/null 2>&1; then
  echo "FAIL [tooling] go is not installed"; exit 1
fi

timeout_s=${TIMEOUT_S:-5}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/check-required-env.XXXXXX") || { echo "FAIL [tooling] mktemp"; exit 1; }
trap 'rm -rf "$tmp"' EXIT

fails=0
fail() { echo "FAIL [$1] $2"; fails=$((fails+1)); }
ok()   { echo "ok   [$1] $2"; }

# binary name -> module directory (the cmd is <dir>/cmd/<name>)
binaries="identity-api:core/identity identity-worker:core/identity identity-admin:core/identity
course-api:core/course course-worker:core/course
analytics-api:core/analytics analytics-worker:core/analytics
notification-worker:core/notification
audit-api:core/audit audit-worker:core/audit
orchestrator-worker:core/orchestrator"

# Variables each libs/config group requires (libs/config/config.go, Requirements).
# Kafka implies KafkaBrokers; Argon only validates optional ARGON2_* settings.
group_vars() {
  case "$1" in
    Postgres)     echo POSTGRES_DSN POSTGRES_SEARCH_PATH ;;
    Redis)        echo REDIS_AUTH_ADDR REDIS_QUEUES_ADDR REDIS_CACHE_ADDR ;;
    MinIO)        echo MINIO_ENDPOINT MINIO_ACCESS_KEY_ID MINIO_SECRET_ACCESS_KEY ;;
    JWT)          echo JWT_PUBLIC_KEYS ;;
    JWTSigner)    echo JWT_PRIVATE_KEY REFRESH_TOKEN_KEY ;;
    Kafka)        echo KAFKA_BROKERS SCHEMA_REGISTRY_URL ;;
    KafkaBrokers) echo KAFKA_BROKERS ;;
    Mongo)        echo MONGO_URI ;;
    TemporalCodec) echo TEMPORAL_PAYLOAD_KEY ;;
    InternalAPIServer) echo INTERNAL_API_SIGNING_KEY ;;
    InternalAPIClient) echo INTERNAL_API_COURSE_URL INTERNAL_API_COURSE_SIGNING_KEY INTERNAL_API_IDENTITY_URL INTERNAL_API_IDENTITY_SIGNING_KEY \
                         INTERNAL_API_ANALYTICS_URL INTERNAL_API_ANALYTICS_SIGNING_KEY INTERNAL_API_NOTIFICATION_URL INTERNAL_API_NOTIFICATION_SIGNING_KEY ;;
    Argon)        ;;
    *) echo "UNKNOWN_GROUP_$1" ;;
  esac
}

# Value of a variable in env.example, active or commented out (`# VAR=value`).
example_value() {
  sed -n -E "s/^(# )?$1=(.*)$/\2/p" env.example | head -1
}

for entry in $binaries; do
  name=${entry%%:*}; dir=${entry#*:}
  cmd="$dir/cmd/$name"

  # ---- required variables, from the code ---------------------------------
  lit=$(grep -rhoE --include='*.go' --exclude='*_test.go' 'config\.Requirements\{[^}]*\}' "$cmd" | head -1)
  if [ -z "$lit" ]; then fail "$name" "no config.Requirements{...} literal found under $cmd"; continue; fi
  vars=""
  for g in $(grep -oE '[A-Za-z]+: *true' <<<"$lit" | cut -d: -f1); do
    vars="$vars $(group_vars "$g")"
  done
  # identity-admin reads its credentials before it loads configuration (main.go run()).
  if [ "$name" = identity-admin ]; then vars="$vars IDENTITY_ADMIN_EMAIL IDENTITY_ADMIN_PASSWORD"; fi
  vars=$(tr ' ' '\n' <<<"$vars" | sed '/^$/d' | sort -u | tr '\n' ' ')

  if [ -z "${vars// /}" ]; then
    ok "$name" "requires no variable (${lit#config.}); nothing to unset"
    continue
  fi

  # ---- build -------------------------------------------------------------
  if ! build_out=$(cd "$dir" && GOWORK=off go build -o "$tmp/$name" "./cmd/$name" 2>&1); then
    fail "$name" "go build failed: $build_out"; continue
  fi

  # ---- complete dummy environment from env.example -----------------------
  envargs=(APP_ENV=development "PATH=$PATH" "HOME=${HOME:-/}")
  bad=""
  for v in $vars; do
    val=$(example_value "$v")
    if [ -z "$val" ]; then bad="$bad $v"; fi
    envargs+=("$v=$val")
  done
  if [ -n "$bad" ]; then fail "$name" "env.example has no value for:$bad"; continue; fi

  # ---- unset each required variable in turn ------------------------------
  for v in $vars; do
    runenv=()
    for kv in "${envargs[@]}"; do
      case "$kv" in "$v="*) ;; *) runenv+=("$kv") ;; esac
    done
    out="$tmp/$name.$v.out"
    env -i "${runenv[@]}" "$tmp/$name" >"$out" 2>&1 </dev/null &
    pid=$!
    waited=0
    while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt $((timeout_s * 10)) ]; do
      sleep 0.1; waited=$((waited+1))
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
      fail "$name" "$v unset: still running after ${timeout_s}s (did not fail fast)"
      continue
    fi
    wait "$pid"; rc=$?
    if [ "$rc" -eq 0 ]; then
      fail "$name" "$v unset: exited 0"
    elif ! grep -q "$v" "$out"; then
      fail "$name" "$v unset: exit $rc but the output does not name it: $(head -c 300 "$out" | tr '\n' ' ')"
    elif grep -qiE 'listening|serving|started' "$out"; then
      fail "$name" "$v unset: output suggests a server started: $(head -c 300 "$out" | tr '\n' ' ')"
    else
      ok "$name" "$v unset: exit $rc in <=$((waited / 10 + 1))s, error names it"
    fi
  done
done

echo
echo "required-env check: $fails FAIL"
[ "$fails" -eq 0 ]
