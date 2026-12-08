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
pixi run mojo build -I src -I vendor/flare tests/phase10/checkpoint_process_crash_writer.mojo -o "$WRITER"
pixi run mojo build -I src -I vendor/flare tests/phase10/checkpoint_process_crash_reader.mojo -o "$READER"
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

# First publication: fsync 1..3. Replacement: temp=4, backup dir=5,
# commit dir=6, cleanup dir=7. Rename and unlink counts are replacement-only.
for when in before after; do
    for at in 4 5 6 7; do run_case fsync "$at" "$when"; done
    for at in 1 2; do run_case rename "$at" "$when"; done
    run_case unlink 1 "$when"
done
echo "CHECKPOINT_PROCESS_CRASH=PASS (14 syscall boundaries)"
