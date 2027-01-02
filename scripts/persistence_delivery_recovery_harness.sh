#!/usr/bin/env bash
# Verify durable delivery, ACK, requeue/redelivery and crash recovery for both
# persistent HyrxMQ journal backends.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BROKER="$ROOT/build/hyrxmq-listen"
TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-delivery-recovery.XXXXXX")"
PID=""
PORT=""

cleanup() {
    if [ -n "$PID" ]; then
        kill -9 "$PID" 2>/dev/null || true
        wait "$PID" 2>/dev/null || true
    fi
    rm -rf "$TMPROOT"
}
trap cleanup EXIT INT TERM
fail() { echo "PERSISTENCE_DELIVERY_RECOVERY=FAIL ($*)" >&2; exit 1; }

[ -x "$BROKER" ] || fail "listener binary missing"
command -v python >/dev/null 2>&1 || fail "python unavailable"
python -c 'import pika' >/dev/null 2>&1 || fail "pika unavailable"
cp "$ROOT/vendor/libflare_tls.so" "$ROOT/build/libflare_tls.so"

PORT="$(python - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"

wait_port() {
    local i=0
    while [ "$i" -lt 200 ]; do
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
        if [ -n "$PID" ] && ! kill -0 "$PID" 2>/dev/null; then
            cat "$TMPROOT/broker.log" >&2 || true
            return 1
        fi
        sleep 0.05
        i=$((i + 1))
    done
    return 1
}

start_broker() {
    local mode="$1"
    local path="$TMPROOT/$mode"
    local log="$TMPROOT/broker.log"
    local -a extra=()
    if [ "$mode" = "rust-wal" ]; then
        extra+=(HYRXMQ_WAL_SEGMENT_BYTES=256 HYRXMQ_CHECKPOINT_RECORDS=0)
    fi
    env HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$PORT" \
        HYRXMQ_STORAGE_MODE="$mode" HYRXMQ_STORAGE_PATH="$path" \
        "${extra[@]}" "$BROKER" >>"$log" 2>&1 &
    PID=$!
    wait_port || fail "$mode broker did not start"
}

crash_broker() {
    kill -9 "$PID" 2>/dev/null || fail "broker already exited before forced stop"
    wait "$PID" 2>/dev/null || true
    PID=""
}

run_backend() {
    local mode="$1"
    local queue="durable-recovery-$mode"

    start_broker "$mode"
    python - "$PORT" "$queue" <<'PY'
import sys, pika
port, queue = int(sys.argv[1]), sys.argv[2]
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.queue_declare(queue=queue, durable=True)
ch.confirm_delivery()
for body in (b"message-1", b"message-2", b"message-3"):
    ch.basic_publish(
        exchange="", routing_key=queue, body=body,
        properties=pika.BasicProperties(delivery_mode=2),
    )
method, props, body = ch.basic_get(queue, auto_ack=False)
assert method is not None and body == b"message-1" and not method.redelivered, (method, body)
ch.basic_ack(method.delivery_tag)

method, props, body = ch.basic_get(queue, auto_ack=False)
assert method is not None and body == b"message-2" and not method.redelivered, (method, body)
ch.basic_nack(method.delivery_tag, requeue=True)

method, props, body = ch.basic_get(queue, auto_ack=False)
assert method is not None and body == b"message-2" and method.redelivered, (method, body)
ch.basic_ack(method.delivery_tag)

method, props, body = ch.basic_get(queue, auto_ack=False)
assert method is not None and body == b"message-3" and not method.redelivered, (method, body)
# Leave the third durable delivery unsettled. Closing the connection forces
# broker-side requeue; the subsequent process kill tests recovery from journal.
conn.close()
print("PRE_CRASH_DELIVERY=PASS ack=message-1 requeue_redelivery=message-2 unacked=message-3")
PY

    # Allow the listener to process the peer close and persist the requeue.
    sleep 0.2
    crash_broker
    start_broker "$mode"
    python - "$PORT" "$queue" <<'PY'
import sys, pika
port, queue = int(sys.argv[1]), sys.argv[2]
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
method, props, body = ch.basic_get(queue, auto_ack=False)
assert method is not None, "durable unacked message was lost on restart"
assert body == b"message-3", ("recovery order/body mismatch", body)
assert method.redelivered, "recovered unacked delivery must be marked redelivered"
ch.basic_ack(method.delivery_tag)
method, props, body = ch.basic_get(queue, auto_ack=True)
assert method is None, ("unexpected duplicate or reordered message", body)
conn.close()
print("POST_CRASH_RECOVERY=PASS recovered=message-3 redelivered=true no_duplicate=true")
PY
    crash_broker
    echo "PERSISTENCE_DELIVERY_RECOVERY_BACKEND=$mode PASS"
}

run_backend file
run_backend rust-wal
echo "PERSISTENCE_DELIVERY_RECOVERY=PASS (file,rust-wal)"
