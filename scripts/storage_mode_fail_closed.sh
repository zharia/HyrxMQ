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
    HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$tmp/$mode" HYRXMQ_CHECKPOINT_RECORDS=3 HYRXMQ_WAL_SEGMENT_BYTES=1048576 "$BIN" config validate >"$output" 2>&1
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

# File mode cannot silently ignore Rust-WAL-only checkpoint/segment tuning.
for setting in checkpoint segment; do
  output="$tmp/reject-file-$setting.log"
  set +e
  if [[ "$setting" == "checkpoint" ]]; then
    HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$tmp/file.wal" HYRXMQ_CHECKPOINT_RECORDS=3 "$BIN" config validate >"$output" 2>&1
  else
    HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$tmp/file.wal" HYRXMQ_WAL_SEGMENT_BYTES=1048576 "$BIN" config validate >"$output" 2>&1
  fi
  status=$?
  set -e
  if [[ "$status" -eq 0 ]]; then
    cat "$output" >&2
    echo "FAIL: file mode accepted Rust-WAL-only $setting tuning" >&2
    exit 1
  fi
done

# Explicit volatile modes ignore malformed dormant WAL tuning as well as the
# dormant storage path: disabling persistence must fail closed, not parse it.
HYRXMQ_STORAGE_MODE=disabled HYRXMQ_STORAGE_PATH="$tmp/dormant" HYRXMQ_CHECKPOINT_RECORDS=not-an-int HYRXMQ_WAL_SEGMENT_BYTES=not-an-int "$BIN" config validate >"$tmp/disabled-override.log" 2>&1
grep -Fq "storage_mode=disabled" "$tmp/disabled-override.log"

# An explicit disabled override must remain valid even when a file-backed
# path is present in the underlying versioned configuration.
HYRXMQ_STORAGE_MODE=disabled HYRXMQ_STORAGE_PATH="$tmp/dormant" "$BIN" config validate >"$tmp/disabled-override.log" 2>&1
grep -Fq "storage_mode=disabled" "$tmp/disabled-override.log"

echo "PERSISTENCE_MODE_CONFIGURATION=PASS"
