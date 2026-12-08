#!/usr/bin/env bash
# M1.2 — deterministic process-kill tests at WAL fsync and recovery-read boundaries.
#
# IMPORTANT: SIGKILL does not simulate power loss. The host kernel page cache
# survives a broker process death. These tests establish process-crash
# consistency and that the completed fsync boundary is actually reached; they
# do not claim to validate controller/device power-loss behaviour.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BROKER="$ROOT/build/hyrxmq-listen"
SHIM="$ROOT/build/m1_2_crash_inject.so"
TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-m1-2.XXXXXX")"
BROKER_PID=""
PY="${PYTHON:-python3}"

cleanup() {
    if [ -n "$BROKER_PID" ]; then kill -9 "$BROKER_PID" 2>/dev/null || true; fi
    wait 2>/dev/null || true
    rm -rf "$TMPROOT"
}
trap cleanup EXIT INT TERM

fail() {
    echo "M1_2_CRASH_HARNESS=FAIL ($*)"
    exit 1
}

if [ ! -x "$BROKER" ]; then
    pixi run hyrxmq-listen || fail "listener build"
fi
[ -x "$BROKER" ] || fail "listener binary missing"
command -v gcc >/dev/null 2>&1 || fail "gcc unavailable"
"$PY" -c 'import pika' >/dev/null 2>&1 || fail "pika unavailable"

mkdir -p "$ROOT/build"
gcc -shared -fPIC -O2 -Wall -Wextra \
    scripts/m1_2_crash_inject.c -o "$SHIM" || fail "compile crash shim"

free_port() {
    "$PY" - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

wait_port() {
    local port="$1" i=0
    while [ "$i" -lt 200 ]; do
        if "$PY" - "$port" <<'PY' >/dev/null 2>&1
import socket, sys
s = socket.socket()
s.settimeout(0.2)
try:
    s.connect(("127.0.0.1", int(sys.argv[1])))
except OSError:
    sys.exit(1)
s.close()
PY
        then return 0; fi
        sleep 0.05
        i=$((i + 1))
    done
    return 1
}

wait_marker() {
    local marker="$1" i=0
    while [ "$i" -lt 300 ]; do
        [ -s "$marker" ] && return 0
        if [ -n "$BROKER_PID" ] && ! kill -0 "$BROKER_PID" 2>/dev/null; then
            return 1
        fi
        sleep 0.05
        i=$((i + 1))
    done
    return 1
}

start_broker() {
    local port="$1" wal="$2" log="$3" mode="${4:-none}" marker="${5:-}"
    if [ "$mode" = "fsync-before" ]; then
        env LD_PRELOAD="$SHIM" HYRXMQ_TEST_FSYNC_PHASE=before \
            HYRXMQ_TEST_WAL_PATH="$wal" HYRXMQ_TEST_MARKER="$marker" \
            HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$port" \
            HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$wal" \
            "$BROKER" >"$log" 2>&1 &
    elif [ "$mode" = "fsync-after" ]; then
        env LD_PRELOAD="$SHIM" HYRXMQ_TEST_FSYNC_PHASE=after \
            HYRXMQ_TEST_WAL_PATH="$wal" HYRXMQ_TEST_MARKER="$marker" \
            HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$port" \
            HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$wal" \
            "$BROKER" >"$log" 2>&1 &
    elif [ "$mode" = "recovery-pread" ]; then
        env LD_PRELOAD="$SHIM" HYRXMQ_TEST_PREAD_AFTER_BYTES=8192 \
            HYRXMQ_TEST_WAL_PATH="$wal" HYRXMQ_TEST_MARKER="$marker" \
            HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$port" \
            HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$wal" \
            "$BROKER" >"$log" 2>&1 &
    else
        env HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$port" \
            HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$wal" \
            "$BROKER" >"$log" 2>&1 &
    fi
    BROKER_PID=$!
}

kill_broker() {
    if [ -n "$BROKER_PID" ]; then
        kill -9 "$BROKER_PID" 2>/dev/null || true
        wait "$BROKER_PID" 2>/dev/null || true
        BROKER_PID=""
    fi
}

publish_messages() {
    local port="$1" count="$2" queue="$3"
    "$PY" - "$port" "$count" "$queue" <<'PY'
import sys
import pika
port, count, queue = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=15,
))
ch = conn.channel()
# The broker's default queue capacity is 1,024. Give this test queue a
# deliberate headroom limit so the 2,500-message recovery fixture is intact.
ch.queue_declare(
    queue=queue, durable=True,
    arguments={"x-max-length": count + 100},
)
for i in range(count):
    ch.basic_publish(
        exchange="", routing_key=queue,
        body=("m1.2-%08d-" % i).encode() + b"x" * 64,
        properties=pika.BasicProperties(delivery_mode=2),
    )
conn.close()
print("PUBLISHED=%d" % count)
PY
}

consume_count() {
    local port="$1" queue="$2"
    "$PY" - "$port" "$queue" <<'PY'
import sys
import pika
port, queue = int(sys.argv[1]), sys.argv[2]
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=20,
))
ch = conn.channel()
# Bound outstanding deliveries and ACK each one so the broker's prefetch
# window cannot cap the observation at its default delivery limit.
ch.basic_qos(prefetch_count=256)
count = 0
for method, props, body in ch.consume(queue, inactivity_timeout=2, auto_ack=False):
    if method is None:
        break
    count += 1
    ch.basic_ack(method.delivery_tag)
ch.cancel()
conn.close()
print(count)
PY
}

verify_recovery() {
    local wal="$1" queue="$2" expected="$3" dir="$4"
    local port
    port="$(free_port)"
    start_broker "$port" "$wal" "$dir/recover.log"
    wait_port "$port" || { cat "$dir/recover.log" >&2; fail "recovery broker failed to listen"; }
    local got
    got="$(consume_count "$port" "$queue")" || fail "consume after recovery"
    kill_broker
    echo "m1.2: queue=$queue expected=$expected recovered=$got"
    [ "$got" = "$expected" ] || fail "recovered $got, expected $expected"
}

run_fsync_case() {
    local phase="$1" dir="$TMPROOT/fsync-$1"
    mkdir -p "$dir"
    local wal="$dir/wal.log" marker="$dir/fsync.marker" port
    port="$(free_port)"

    start_broker "$port" "$wal" "$dir/initial.log" "$phase" "$marker"
    wait_port "$port" || { cat "$dir/initial.log" >&2; fail "$phase initial startup"; }
    publish_messages "$port" 32 "flush-q" || fail "$phase publish"
    # The graceful path exits the accept loop and calls flush_storage()->fsync.
    kill -TERM "$BROKER_PID" 2>/dev/null || fail "$phase SIGTERM"
    wait_marker "$marker" || { cat "$dir/initial.log" >&2; fail "$phase fsync hook not reached"; }
    local observed
    observed="$(cat "$marker")"
    case "$phase:$observed" in
        fsync-before:fsync-before-syscall|fsync-after:fsync-after-syscall) ;;
        *) fail "$phase unexpected marker '$observed'" ;;
    esac
    kill_broker
    verify_recovery "$wal" "flush-q" 32 "$dir"
    echo "m1.2: $phase boundary verified ($observed)"
}

run_recovery_kill_case() {
    local dir="$TMPROOT/recovery"
    mkdir -p "$dir"
    local wal="$dir/wal.log" marker="$dir/recovery.marker" port
    port="$(free_port)"

    start_broker "$port" "$wal" "$dir/seed.log"
    wait_port "$port" || { cat "$dir/seed.log" >&2; fail "seed startup"; }
    publish_messages "$port" 2500 "recovery-q" || fail "seed publish"
    kill_broker

    local before_hash bytes
    before_hash="$(sha256sum "$wal" | awk '{print $1}')"
    bytes="$(stat -c %s "$wal")"
    [ "$bytes" -gt 8192 ] || fail "seed WAL too small for recovery interruption"

    # The preload shim pauses after the first 8192 bytes have been read from
    # this WAL during MessageJournal.replay(). Kill while recovery is active.
    port="$(free_port)"
    start_broker "$port" "$wal" "$dir/interrupted-recovery.log" "recovery-pread" "$marker"
    wait_marker "$marker" || {
        cat "$dir/interrupted-recovery.log" >&2
        fail "recovery pread hook not reached"
    }
    [ "$(cat "$marker")" = "pread-during-journal-recovery" ] || fail "wrong recovery marker"
    kill_broker

    local after_hash
    after_hash="$(sha256sum "$wal" | awk '{print $1}')"
    [ "$before_hash" = "$after_hash" ] || fail "WAL mutated by interrupted recovery"

    verify_recovery "$wal" "recovery-q" 2500 "$dir"
    echo "m1.2: interrupted recovery read at $bytes WAL bytes; WAL unchanged"
}

run_fsync_case "fsync-before"
run_fsync_case "fsync-after"
run_recovery_kill_case

echo "M1_2_CRASH_HARNESS=PASS (pre-fsync, post-fsync, interrupted recovery)"
