#!/usr/bin/env bash
# M1.3 — inject EROFS on a live WAL append through the real listener/Router path.
#
# The broker starts with a writable WAL and declares a durable queue. The
# preload shim then fails the next WAL pwrite with errno=EROFS. The test proves
# the client sees the failed durable publish, the WAL remains byte-identical,
# and the broker continues accepting fresh AMQP connections.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BROKER="$ROOT/build/hyrxmq-listen"
SHIM="$ROOT/build/m1_2_crash_inject.so"
TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-erofs.XXXXXX")"
BROKER_PID=""
PY="${PYTHON:-python3}"

cleanup() {
    if [ -n "$BROKER_PID" ]; then kill -9 "$BROKER_PID" 2>/dev/null || true; fi
    wait 2>/dev/null || true
    rm -rf "$TMPROOT"
}
trap cleanup EXIT INT TERM

fail() {
    echo "EROFS_FAILURE_HARNESS=FAIL ($*)"
    exit 1
}

[ -x "$BROKER" ] || { pixi run hyrxmq-listen || fail "listener build"; }
[ -x "$BROKER" ] || fail "listener binary missing"
"$PY" -c 'import pika' >/dev/null 2>&1 || fail "pika unavailable"

mkdir -p "$ROOT/build"
if [ ! -f "$SHIM" ]; then
    gcc -shared -fPIC -O2 -Wall -Wextra \
        scripts/m1_2_crash_inject.c -o "$SHIM" || fail "compile injection shim"
fi

WAL="$TMPROOT/wal.log"
LOG="$TMPROOT/broker.log"
PORT="$("$PY" - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"

env LD_PRELOAD="$SHIM" HYRXMQ_TEST_WAL_PATH="$WAL" \
    HYRXMQ_TEST_PWRITE_FAIL_AFTER=1 \
    HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$PORT" \
    HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$WAL" \
    "$BROKER" >"$LOG" 2>&1 &
BROKER_PID=$!

wait_port() {
    local i=0
    while [ "$i" -lt 200 ]; do
        if "$PY" - "$PORT" <<'PY' >/dev/null 2>&1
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

wait_port || { cat "$LOG" >&2; fail "broker startup"; }

# The durable declaration is the first WAL pwrite and must succeed.
"$PY" - "$PORT" <<'PY'
import sys
import pika
port = int(sys.argv[1])
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.queue_declare(queue="erofs-q", durable=True)
conn.close()
print("DURABLE_QUEUE_SETUP=ok")
PY
[ "$?" -eq 0 ] || fail "durable queue setup"

before_size="$(stat -c %s "$WAL")"
before_hash="$(sha256sum "$WAL" | awk '{print $1}')"
[ "$before_size" -gt 0 ] || fail "initial WAL is empty"

# The next journal append is the persistent MSG record. The shim returns
# EROFS; publisher confirms must surface the failed durable publish.
"$PY" - "$PORT" <<'PY'
import sys
import pika
port = int(sys.argv[1])
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.confirm_delivery()
try:
    ch.basic_publish(
        exchange="", routing_key="erofs-q", body=b"erofs-injected",
        properties=pika.BasicProperties(delivery_mode=2),
    )
    print("PUBLISH_FAILED=False")
    conn.close()
    sys.exit(1)
except pika.exceptions.ConnectionClosedByBroker as exc:
    print("PUBLISH_FAILED=True (%s reply_code=%s reply_text=%s)" % (
        type(exc).__name__, exc.reply_code, exc.reply_text
    ))
    if exc.reply_code != 541 or "INTERNAL_ERROR" not in exc.reply_text:
        sys.exit(1)
    sys.exit(0)
except Exception as exc:
    print("PUBLISH_FAILED_WRONG_ERROR=True (%s)" % type(exc).__name__)
    sys.exit(1)
PY
[ "$?" -eq 0 ] || fail "EROFS was not mapped to connection.close 541 INTERNAL_ERROR"

sleep 0.2
kill -0 "$BROKER_PID" 2>/dev/null || fail "broker process exited"

# A fresh connection proves that the failed WAL append did not take down the
# listener. The existing durable queue must remain visible.
"$PY" - "$PORT" <<'PY'
import sys
import pika
port = int(sys.argv[1])
conn = pika.BlockingConnection(pika.ConnectionParameters(
    host="127.0.0.1", port=port,
    credentials=pika.PlainCredentials("admin", "password"),
    connection_attempts=1, socket_timeout=5,
))
ch = conn.channel()
ch.queue_declare(queue="erofs-q", durable=True, passive=True)
conn.close()
print("HEALTH=ok")
PY
[ "$?" -eq 0 ] || fail "broker failed fresh-connection health check"

after_size="$(stat -c %s "$WAL")"
after_hash="$(sha256sum "$WAL" | awk '{print $1}')"
[ "$before_size" = "$after_size" ] || fail "WAL size changed ($before_size -> $after_size)"
[ "$before_hash" = "$after_hash" ] || fail "WAL hash changed after failed append"

echo "EROFS_FAILURE_HARNESS=PASS (client failure surfaced; broker healthy; WAL unchanged)"
