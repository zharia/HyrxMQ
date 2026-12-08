#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FIXTURE="$ROOT/build/checkpoint-process-crash"
WRITER="$ROOT/build/checkpoint-process-crash-writer"
READER="$ROOT/build/checkpoint-process-crash-reader"
SHIM="$ROOT/build/checkpoint-process-crash-inject.so"
PID=""

cleanup() {
    if [ -n "$PID" ]; then kill -9 "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; fi
}
trap cleanup EXIT INT TERM
fail() { echo "CHECKPOINT_PROCESS_CRASH=FAIL ($*)"; exit 1; }

command -v gcc >/dev/null 2>&1 || fail "gcc unavailable"
mkdir -p "$ROOT/build"
pixi run bash scripts/mojo_rust_link.sh build -I src -I vendor/flare tests/phase10/checkpoint_process_crash_writer.mojo -o "$WRITER"
pixi run bash scripts/mojo_rust_link.sh build -I src -I vendor/flare tests/phase10/checkpoint_process_crash_reader.mojo -o "$READER"
gcc -shared -fPIC -O2 -Wall -Wextra -Werror scripts/checkpoint_process_crash_inject.c -o "$SHIM"

run_case() {
    local op="$1" at="$2" when="$3"
    local marker="$ROOT/build/checkpoint-crash.marker"
    local log="$ROOT/build/checkpoint-crash-writer.log"
    rm -rf "$FIXTURE" "$marker" "$log"
    mkdir -p "$FIXTURE"
    env LD_PRELOAD="$SHIM" HYRX_CKP_CRASH_OP="$op" HYRX_CKP_CRASH_AT="$at" \
        HYRX_CKP_CRASH_WHEN="$when" HYRX_CKP_CRASH_MARKER="$marker" \
        "$WRITER" >"$log" 2>&1 &
    PID=$!
    local i=0
    while [ "$i" -lt 300 ]; do
        [ -s "$marker" ] && break
        if ! kill -0 "$PID" 2>/dev/null; then cat "$log" >&2; fail "$op#$at $when: writer exited before hook"; fi
        sleep 0.05
        i=$((i + 1))
    done
    [ -s "$marker" ] || { cat "$log" >&2; fail "$op#$at $when: hook timeout"; }
    kill -9 "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
    PID=""
    "$READER" >"$log" 2>&1 || { cat "$log" >&2; fail "$op#$at $when: fresh-process recovery"; }
    echo "checkpoint crash: $op#$at $when recovered"
}

# First publication: temp fsync=1, commit directory fsync=2, temp-to-current
# rename=1. Replacement: temp fsync=3, backup directory=4, commit directory=5,
# cleanup directory=6; its renames are counts 2 and 3.
for when in before after; do
    for at in 3 4 5 6; do run_case fsync "$at" "$when"; done
    for at in 2 3; do run_case rename "$at" "$when"; done
    run_case unlink 1 "$when"
done
echo "CHECKPOINT_PROCESS_CRASH=PASS (14 syscall boundaries)"
