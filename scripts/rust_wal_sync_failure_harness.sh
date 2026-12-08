#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FIXTURE="$ROOT/build/rust-wal-sync-failure"
BIN="$FIXTURE/rust-wal-sync-failure-test"
SHIM="$FIXTURE/rust-wal-sync-failure-inject.so"
fail() { echo "RUST_WAL_SYNC_FAILURE=FAIL ($*)" >&2; exit 1; }
command -v gcc >/dev/null 2>&1 || fail "gcc unavailable"
rm -rf "$FIXTURE"
mkdir -p "$FIXTURE"
gcc -shared -fPIC -O2 -Wall -Wextra -Werror scripts/rust_wal_sync_failure_inject.c -o "$SHIM"
pixi run bash scripts/mojo_rust_link.sh build -I src -I vendor/flare tests/phase10/rust_wal_sync_failure_test.mojo -o "$BIN"
LD_PRELOAD="$SHIM" "$BIN"
echo "RUST_WAL_SYNC_FAILURE=PASS"
