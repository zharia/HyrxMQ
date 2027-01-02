#!/usr/bin/env bash
# Deterministic ENOSPC containment for native file and Rust WAL backends.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BROKER="$ROOT/build/hyrxmq-listen"
TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-enospc.XXXXXX")"
SHIM="$TMPROOT/enospc-inject.so"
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
fail() { echo "ENOSPC_FAILURE_HARNESS=FAIL ($*)" >&2; exit 1; }

[ -x "$BROKER" ] || fail "listener binary missing"
command -v gcc >/dev/null 2>&1 || fail "gcc unavailable"
python -c 'import pika' >/dev/null 2>&1 || fail "pika unavailable"
gcc -shared -fPIC -O2 -Wall -Wextra -Werror scripts/enospc_failure_inject.c -o "$SHIM"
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
    local mode="$1" storage="$2" trigger="$3"
    local -a extra=()
    if [ "$mode" = "rust-wal" ]; then
        extra+=(HYRXMQ_WAL_SEGMENT_BYTES=1048576 HYRXMQ_CHECKPOINT_RECORDS=0)
    fi
    env LD_PRELOAD="$SHIM" HYRX_ENOSPC_PATH_PREFIX="$storage" \
        HYRX_ENOSPC_TRIGGER="$trigger" HYRXMQ_HOST=127.0.0.1 \
        HYRXMQ_PORT="$PORT" HYRXMQ_STORAGE_MODE="$mode" \
        HYRXMQ_STORAGE_PATH="$storage" "${extra[@]}" \
        "$BROKER" >>"$TMPROOT/broker.log" 2>&1 &
    PID=$!
    wait_port || fail "$mode broker failed to start"
}

crash_broker() {
    kill -9 "$PID" 2>/dev/null || fail "broker already exited"
    wait "$PID" 2>/dev/null || true
    PID=""
}

run_backend() {
    local mode="$1"
    local storage="$TMPROOT/$mode"
    local trigger="$TMPROOT/$mode.trigger"
    local queue="enospc-$mode"

    start_broker "$mode" "$storage" "$trigger"
    python - "$PORT" "$queue" <<'PY'
import sys, pika
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=int(sys.argv[1]),
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.queue_declare(queue=sys.argv[2], durable=True)
conn.close()
print("DURABLE_QUEUE_SETUP=PASS")
PY

    # Activate ENOSPC only after the durable queue declaration has committed.
    : > "$trigger"
    python - "$PORT" "$queue" <<'PY'
import sys, pika
port, queue = int(sys.argv[1]), sys.argv[2]
try:
    conn = pika.BlockingConnection(pika.ConnectionParameters(
        host="127.0.0.1", port=port,
        credentials=pika.PlainCredentials("admin", "password"),
        connection_attempts=1, socket_timeout=5,
    ))
    ch = conn.channel()
    ch.confirm_delivery()
    ch.basic_publish(
        exchange="", routing_key=queue, body=b"must-not-be-committed",
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()
    print("ENOSPC_PUBLISH_FAILED=False")
    sys.exit(1)
except pika.exceptions.ConnectionClosedByBroker as exc:
    print("ENOSPC_PUBLISH_FAILED=True reply_code=%s reply_text=%s" % (
        exc.reply_code, exc.reply_text
    ))
    if exc.reply_code != 541 or "INTERNAL_ERROR" not in exc.reply_text:
        sys.exit(1)
except Exception as exc:
    print("ENOSPC_WRONG_FAILURE=%s" % type(exc).__name__)
    sys.exit(1)
PY

    sleep 0.2
    kill -0 "$PID" 2>/dev/null || fail "$mode broker died after ENOSPC"
    python - "$PORT" <<'PY'
import sys, pika
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=int(sys.argv[1]),
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
conn.close()
print("BROKER_HEALTH_AFTER_ENOSPC=PASS")
PY

    # Remove the injector before recovery. The rejected publish must not appear.
    rm -f "$trigger"
    crash_broker
    start_broker "$mode" "$storage" "$trigger"
    python - "$PORT" "$queue" <<'PY'
import sys, pika
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=int(sys.argv[1]),
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
method, props, body = ch.basic_get(sys.argv[2], auto_ack=True)
assert method is None, ("failed durable publish was recovered as a message", body)
conn.close()
print("FAILED_PUBLISH_NOT_RECOVERED=PASS")
PY
    crash_broker
    echo "ENOSPC_BACKEND=$mode PASS"
}

run_backend file
run_backend rust-wal
echo "ENOSPC_FAILURE_HARNESS=PASS (file,rust-wal)"
