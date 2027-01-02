#!/usr/bin/env bash
# Verify the broker accepts supported persistence modes and rejects invalid combinations.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${HYRXMQ_LISTEN_BIN:-$ROOT/build/hyrxmq-listen}"

if [[ ! -x "$BIN" ]]; then
  echo "error: listener binary not found or not executable: $BIN" >&2
  exit 127
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

validate_mode() {
  local mode="$1"
  local expected_path="$2"
  local output="$tmp/validate-$mode.log"
  if [[ "$expected_path" == "yes" && "$mode" == "rust-wal" ]]; then
    HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$tmp/$mode" HYRXMQ_CHECKPOINT_RECORDS=3 "$BIN" config validate >"$output" 2>&1
  elif [[ "$expected_path" == "yes" ]]; then
    HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$tmp/$mode" "$BIN" config validate >"$output" 2>&1
  else
    HYRXMQ_STORAGE_MODE="$mode" "$BIN" config validate >"$output" 2>&1
  fi
  grep -Fq "HYRXMQ_CONFIG_VALID=PASS" "$output"
  grep -Fq "storage_mode=$mode" "$output"
}

validate_mode disabled no
validate_mode memory no
validate_mode file yes
validate_mode rust-wal yes

reject_config() {
  local mode="$1"
  local path="$2"
  local output="$tmp/reject.log"
  set +e
  HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$path" "$BIN" config validate >"$output" 2>&1
  local status=$?
  set -e
  if [[ "$status" -eq 0 ]]; then
    cat "$output" >&2
    echo "FAIL: invalid persistence configuration accepted: mode=$mode path=$path" >&2
    exit 1
  fi
}
reject_config invalid ""
reject_config file ""
reject_config rust-wal ""

# An explicit disabled override must remain valid even when a file-backed
# path is present in the underlying versioned configuration.
HYRXMQ_STORAGE_MODE=disabled HYRXMQ_STORAGE_PATH="$tmp/dormant" "$BIN" config validate >"$tmp/disabled-override.log" 2>&1
grep -Fq "storage_mode=disabled" "$tmp/disabled-override.log"

echo "PERSISTENCE_MODE_CONFIGURATION=PASS"
