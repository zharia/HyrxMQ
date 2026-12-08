#!/usr/bin/env bash
# End-to-end listener test for the opt-in Rust WAL MessageJournal backend.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BROKER="$ROOT/build/hyrxmq-listen"
TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-rustwal.XXXXXX")"
LOG="$TMPROOT/broker.log"
PORT=""
PID=""

cleanup() {
    if [ -n "$PID" ]; then
        kill -9 "$PID" 2>/dev/null || true
        wait "$PID" 2>/dev/null || true
    fi
    rm -rf "$TMPROOT"
}
trap cleanup EXIT INT TERM
fail() { echo "RUST_WAL_BROKER=FAIL ($*)"; cat "$LOG" >&2 || true; exit 1; }

command -v python >/dev/null 2>&1 || fail "python unavailable"
python -c 'import pika' >/dev/null 2>&1 || fail "pika unavailable"
[ -x "$BROKER" ] || fail "listener binary missing"
mkdir -p "$ROOT/build"
cp "$ROOT/vendor/libflare_tls.so" "$ROOT/build/libflare_tls.so" || fail "could not stage flare TLS runtime"

PORT="$(python - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"

wait_port() {
    local tries=100 i=0
    while [ "$i" -lt "$tries" ]; do
        if python - "$PORT" <<'PY' >/dev/null 2>&1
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

start_broker() {
    env HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$PORT" \
        HYRXMQ_STORAGE_MODE=rust-wal HYRXMQ_STORAGE_PATH="$TMPROOT/wal" \
        HYRXMQ_WAL_SEGMENT_BYTES=256 HYRXMQ_CHECKPOINT_RECORDS=2 \
        "$BROKER" >>"$LOG" 2>&1 &
    PID=$!
    wait_port || fail "broker failed to start in rust-wal mode"
}

stop_broker() {
    kill -TERM "$PID" 2>/dev/null || fail "broker process already exited"
    local i=0
    while kill -0 "$PID" 2>/dev/null && [ "$i" -lt 100 ]; do
        sleep 0.05
        i=$((i + 1))
    done
    if kill -0 "$PID" 2>/dev/null; then
        kill -9 "$PID" 2>/dev/null || true
        wait "$PID" 2>/dev/null || true
        PID=""
        fail "graceful shutdown timed out"
    fi
    wait "$PID" || fail "broker exited unsuccessfully"
    PID=""
}

publish_message() {
    local body="$1"
    python - "$PORT" "$body" <<'PY'
import sys, pika
port, body = int(sys.argv[1]), sys.argv[2].encode()
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.confirm_delivery()
ch.basic_publish(
    exchange="", routing_key="rust-wal-q", body=body,
    properties=pika.BasicProperties(delivery_mode=2),
)
conn.close()
PY
}

consume_expected() {
    local expected="$1"
    python - "$PORT" "$expected" <<'PY'
import sys, pika
port, expected = int(sys.argv[1]), sys.argv[2].encode()
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
method, props, body = ch.basic_get("rust-wal-q", auto_ack=False)
assert method is not None, "expected durable message was not recovered"
assert body == expected, (body, expected)
ch.basic_ack(method.delivery_tag)
conn.close()
PY
}

start_broker
python - "$PORT" <<'PY'
import sys, pika
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=int(sys.argv[1]),
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.queue_declare(queue="rust-wal-q", durable=True)
conn.close()
PY
publish_message "before-restart"
[ -f "$TMPROOT/wal/hyrxmq-state.checkpoint" ] || fail "record threshold did not publish a checkpoint before shutdown"
stop_broker
[ -f "$TMPROOT/wal/hyrxmq-state.checkpoint" ] || fail "graceful shutdown did not publish a checkpoint"

start_broker
consume_expected "before-restart"
publish_message "after-restart"
stop_broker
[ -f "$TMPROOT/wal/hyrxmq-state.checkpoint" ] || fail "second graceful shutdown did not retain a checkpoint"

start_broker
consume_expected "after-restart"
stop_broker

echo "RUST_WAL_BROKER=PASS (durable publish, restart recovery, ordinal continuation)"
