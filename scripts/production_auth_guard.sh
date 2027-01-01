#!/usr/bin/env bash
# Production auth policy must reject implicit/default credentials before bind.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${HYRXMQ_LISTEN_BIN:-$ROOT/build/hyrxmq-listen}"

if [[ ! -x "$BIN" ]]; then
  echo "error: listener binary not found or not executable: $BIN" >&2
  exit 127
fi

run_rejected() {
  local label="$1"
  local expected="$2"
  shift 2
  local output_file
  output_file="$(mktemp)"
  set +e
  timeout 10s "$@" >"$output_file" 2>&1
  local status=$?
  set -e

  if [[ "$status" -eq 0 ]] || ! grep -Fq "$expected" "$output_file"; then
    cat "$output_file" >&2
    rm -f "$output_file"
    echo "FAIL: production auth guard did not reject $label" >&2
    exit 1
  fi
  if grep -Fq '"message":"listener.started"' "$output_file"; then
    cat "$output_file" >&2
    rm -f "$output_file"
    echo "FAIL: listener bound despite rejected $label" >&2
    exit 1
  fi
  rm -f "$output_file"
}

run_rejected "missing explicit credential source" \
  "explicit production credentials are required" \
  env -u HYRXMQ_USERS -u HYRXMQ_USERS_FILE \
    HYRXMQ_REQUIRE_EXPLICIT_AUTH=true HYRXMQ_PORT=5672 "$BIN"

run_rejected "built-in admin/password credential" \
  "built-in development credentials are forbidden" \
  env -u HYRXMQ_USERS_FILE \
    HYRXMQ_REQUIRE_EXPLICIT_AUTH=true HYRXMQ_PORT=5672 \
    HYRXMQ_USERS=admin:password "$BIN"

echo "PRODUCTION_AUTH_GUARD=PASS"
