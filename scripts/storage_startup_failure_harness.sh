#!/usr/bin/env bash
# Selected durable storage must fail visibly at startup; never fall back to
# volatile mode or start a listener against an unusable/corrupt journal.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BIN="$ROOT/build/hyrxmq-listen"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-storage-startup.XXXXXX")"
PID=""
trap 'if [ -n "$PID" ]; then kill -9 "$PID" 2>/dev/null || true; wait "$PID" 2>/dev/null || true; fi; chmod -R u+rwx "$TMP" 2>/dev/null || true; rm -rf "$TMP"' EXIT INT TERM
fail() { echo "STORAGE_STARTUP_FAILURE=FAIL ($*)" >&2; exit 1; }
[ -x "$BIN" ] || fail "listener binary missing"

expect_failure() {
    local mode="$1" path="$2" label="$3"
    local log="$TMP/$label.log"
    local port=$((41000 + RANDOM % 18000))
    env HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$port" \
        HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$path" \
        "$BIN" >"$log" 2>&1 &
    PID=$!
    sleep 0.8
    if kill -0 "$PID" 2>/dev/null; then
        kill -9 "$PID" 2>/dev/null || true
        wait "$PID" 2>/dev/null || true
        PID=""
        cat "$log" >&2
        fail "$label unexpectedly reached a running listener"
    fi
    set +e
    wait "$PID"
    status=$?
    set -e
    PID=""
    [ "$status" -ne 0 ] || fail "$label exited successfully"
    if grep -Fq '"listener.started"' "$log"; then
        cat "$log" >&2
        fail "$label emitted listener.started despite invalid storage"
    fi
    grep -Eiq 'error|failed|corrupt|invalid|storage|journal|WAL' "$log" || {
        cat "$log" >&2
        fail "$label failed without an observable diagnostic"
    }
    echo "STORAGE_STARTUP_FAILURE_CASE=$label PASS exit=$status"
}

expect_startup_success() {
    local mode="$1" path="$2" journal="$3" persistence="$4"
    local log="$TMP/$mode-startup.log"
    local port=$((41000 + RANDOM % 18000))
    local -a extra=()
    if [ "$mode" = "rust-wal" ]; then
        extra+=(HYRXMQ_WAL_SEGMENT_BYTES=1048576)
    fi
    env HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$port" \
        HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$path" \
        "${extra[@]}" "$BIN" >"$log" 2>&1 &
    PID=$!
    local i=0
    while [ "$i" -lt 80 ]; do
        if grep -Fq 'listener.started' "$log"; then break; fi
        if ! kill -0 "$PID" 2>/dev/null; then cat "$log" >&2; fail "$mode valid startup exited"; fi
        sleep 0.05
        i=$((i + 1))
    done
    grep -Fq 'storage.mode.selected' "$log" || { cat "$log" >&2; fail "$mode missing selected-mode event"; }
    grep -Fq 'listener.started' "$log" || { cat "$log" >&2; fail "$mode missing listener-started event"; }
    for event in storage.mode.selected listener.started; do
        line="$(grep -F "$event" "$log" | tail -n1)"
        [[ "$line" == *"\"storage_mode\":\"$mode\""* ]] || fail "$mode $event has wrong storage_mode"
        [[ "$line" == *"\"journal_enabled\":$journal"* ]] || fail "$mode $event has wrong journal_enabled"
        [[ "$line" == *"\"persistence_enabled\":$persistence"* ]] || fail "$mode $event has wrong persistence_enabled"
    done
    kill "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
    PID=""
    echo "STORAGE_STARTUP_EVENTS=$mode PASS journal=$journal persistence=$persistence"
}

expect_startup_success disabled "" false false
expect_startup_success memory "" true false
expect_startup_success file "$TMP/valid-file.journal" true true
expect_startup_success rust-wal "$TMP/valid-rustwal" true true

# A file backend cannot use a directory as its journal file.
mkdir "$TMP/file-is-directory"
expect_failure file "$TMP/file-is-directory" file_path_is_directory

# A Rust-WAL directory cannot be backed by a regular file.
: > "$TMP/rustwal-is-file"
expect_failure rust-wal "$TMP/rustwal-is-file" rustwal_path_is_file

# Inaccessible durable directory. CI runs as an unprivileged runner; retain a
# skip only for root environments where chmod(000) cannot exercise EACCES.
if [ "$(id -u)" -ne 0 ]; then
    mkdir "$TMP/inaccessible"
    chmod 000 "$TMP/inaccessible"
    expect_failure rust-wal "$TMP/inaccessible" rustwal_path_inaccessible
    chmod 700 "$TMP/inaccessible"
else
    echo "STORAGE_STARTUP_FAILURE_CASE=rustwal_path_inaccessible SKIP(root)"
fi

# A structurally valid outer WAL containing invalid inner HyrxMQ journal bytes
# must fail closed during broker recovery.
cargo build --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml \
    --release --features test-hooks --bin checkpoint_reclaim_crash
CORRUPT="$TMP/corrupt-rustwal"
rust/hyrxmq-persistence-ffi/target/release/checkpoint_reclaim_crash seed "$CORRUPT"
python3 - "$CORRUPT" <<'PY'
import pathlib, sys
files = sorted((pathlib.Path(sys.argv[1]) / "wal").glob("*.log"))
assert len(files) >= 3, f"seed did not rotate across enough WAL segments: {len(files)}"
path = files[0]
data = bytearray(path.read_bytes())
assert len(data) > 30, "seeded segment unexpectedly short"
data[-1] ^= 0x80
path.write_bytes(data)
print("CORRUPT_INNER_WAL_FIXTURE=READY")
PY
expect_failure rust-wal "$CORRUPT" rustwal_corrupt_outer_crc

echo "STORAGE_STARTUP_FAILURE=PASS"
