#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FIXTURE="$ROOT/build/router-checkpoint-filesystem-failure"
BIN="$FIXTURE/router-checkpoint-filesystem-failure-test"
SHIM="$FIXTURE/checkpoint-filesystem-failure-inject.so"
fail() { echo "ROUTER_CHECKPOINT_FILESYSTEM_FAILURE=FAIL ($*)" >&2; exit 1; }
command -v gcc >/dev/null 2>&1 || fail "gcc unavailable"
rm -rf "$FIXTURE"
mkdir -p "$FIXTURE"
gcc -shared -fPIC -O2 -Wall -Wextra -Werror scripts/checkpoint_filesystem_failure_inject.c -o "$SHIM"
pixi run bash scripts/mojo_rust_link.sh build -I src -I vendor/flare tests/phase10/router_checkpoint_filesystem_failure_test.mojo -o "$BIN"
LD_PRELOAD="$SHIM" "$BIN"
echo "ROUTER_CHECKPOINT_FILESYSTEM_FAILURE=PASS"
