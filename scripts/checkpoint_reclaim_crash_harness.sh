#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FIXTURE="$ROOT/build/checkpoint-reclaim-crash-fixture"
BIN="$ROOT/rust/hyrxmq-persistence-ffi/target/release/checkpoint_reclaim_crash"
SHIM="$ROOT/build/checkpoint-reclaim-crash-inject.so"
PID=""

cleanup() {
    if [ -n "$PID" ]; then kill -9 "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; fi
}
trap cleanup EXIT INT TERM
fail() { echo "CHECKPOINT_RECLAIM_CRASH=FAIL ($*)"; exit 1; }

command -v gcc >/dev/null 2>&1 || fail "gcc unavailable"
cargo build --release --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml --bin checkpoint_reclaim_crash
mkdir -p "$ROOT/build"
gcc -shared -fPIC -O2 -Wall -Wextra -Werror \
    scripts/checkpoint_reclaim_crash_inject.c -o "$SHIM"

run_case() {
    local op="$1" at="$2" when="$3"
    local marker="$ROOT/build/checkpoint-reclaim-crash.marker"
    local log="$ROOT/build/checkpoint-reclaim-crash.log"
    rm -rf "$FIXTURE" "$marker" "$log"
    mkdir -p "$FIXTURE"
    "$BIN" seed "$FIXTURE" >"$log" 2>&1 || { cat "$log" >&2; fail "fixture seed"; }

    env LD_PRELOAD="$SHIM" HYRX_RECLAIM_CRASH_OP="$op" \
        HYRX_RECLAIM_CRASH_AT="$at" HYRX_RECLAIM_CRASH_WHEN="$when" \
        HYRX_RECLAIM_CRASH_MARKER="$marker" \
        "$BIN" reclaim "$FIXTURE" >"$log" 2>&1 &
    PID=$!

    local i=0
    while [ "$i" -lt 300 ]; do
        [ -s "$marker" ] && break
        if ! kill -0 "$PID" 2>/dev/null; then cat "$log" >&2; fail "$op#$at $when: reclaimer exited before hook"; fi
        sleep 0.05
        i=$((i + 1))
    done
    [ -s "$marker" ] || { cat "$log" >&2; fail "$op#$at $when: hook timeout"; }
    kill -9 "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
    PID=""

    "$BIN" verify "$FIXTURE" >"$log" 2>&1 || { cat "$log" >&2; fail "$op#$at $when: suffix recovery"; }
    echo "checkpoint reclaim crash: $op#$at $when recovered"
}

# Two covered segments are deleted in ascending order. Test both sides of
# each unlink and both sides of each corresponding parent-directory fsync.
for when in before after; do
    for at in 1 2; do
        run_case unlink "$at" "$when"
        run_case dirsync "$at" "$when"
    done
done

echo "CHECKPOINT_RECLAIM_CRASH=PASS (8 deletion/directory-sync boundaries)"
