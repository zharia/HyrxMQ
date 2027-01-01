#!/usr/bin/env bash
# Verify the listen binary rejects every storage mode except the in-memory default before binding.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${HYRXMQ_LISTEN_BIN:-$ROOT/build/hyrxmq-listen}"

if [[ ! -x "$BIN" ]]; then
  echo "error: listener binary not found or not executable: $BIN" >&2
  exit 127
fi

for mode in memory file rust-wal invalid typo rustwal; do
  output_file="$(mktemp)"
  set +e
  HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_PORT=5672 timeout 10s "$BIN" >"$output_file" 2>&1
  status=$?
  set -e

  if [[ "$status" -eq 0 ]]; then
    cat "$output_file" >&2
    rm -f "$output_file"
    echo "FAIL: invalid storage mode '$mode' was accepted" >&2
    exit 1
  fi

  if ! grep -Fq "unsupported HYRXMQ_STORAGE_MODE '$mode'" "$output_file"; then
    cat "$output_file" >&2
    rm -f "$output_file"
    echo "FAIL: invalid storage mode '$mode' did not produce the expected validation error" >&2
    exit 1
  fi

  if grep -Fq '"message":"listener.started"' "$output_file"; then
    cat "$output_file" >&2
    rm -f "$output_file"
    echo "FAIL: listener bound despite invalid storage mode '$mode'" >&2
    exit 1
  fi

  rm -f "$output_file"
done

reject_legacy_setting() {
  local setting="$1"
  local value="$2"
  local expected="$3"
  local output_file
  output_file="$(mktemp)"
  set +e
  env HYRXMQ_STORAGE_MODE=disabled "$setting=$value" HYRXMQ_PORT=5672 timeout 10s "$BIN" >"$output_file" 2>&1
  local status=$?
  set -e
  if [[ "$status" -eq 0 ]] || ! grep -Fq "$expected" "$output_file" || grep -Fq "listening on" "$output_file"; then
    cat "$output_file" >&2
    rm -f "$output_file"
    echo "FAIL: legacy setting $setting was not rejected before listener bind" >&2
    exit 1
  fi
  rm -f "$output_file"
}

reject_legacy_setting HYRXMQ_STORAGE_PATH /tmp/hyrxmq "unsupported HYRXMQ_STORAGE_PATH"
reject_legacy_setting HYRXMQ_CHECKPOINT_RECORDS 10 "unsupported HYRXMQ_CHECKPOINT_RECORDS"
reject_legacy_setting HYRXMQ_WAL_SEGMENT_BYTES 1048576 "unsupported HYRXMQ_WAL_SEGMENT_BYTES"

echo "STORAGE_MODE_FAIL_CLOSED=PASS"
