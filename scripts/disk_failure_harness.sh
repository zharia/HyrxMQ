#!/usr/bin/env bash
# disk_failure_harness.sh — filesystem-failure behaviour for HyrxMQ (M1.3).
#
#  1. start the broker with a writable file-backed WAL and declare a durable
#     queue so the WAL contains a valid topology record;
#  2. stop the broker, make the existing WAL read-only (chmod 400) and its
#     directory non-writable (chmod 500), then restart against the same file;
#  3. publish a persistent message with publisher confirms enabled; open_append
#     must fail with EACCES, and the client must observe the failed operation;
#  4. verify the broker process remains alive, accepts a fresh AMQP connection,
#     and the WAL byte count is unchanged;
#  5. restore permissions and clean up.
#
# Usage: bash scripts/disk_failure_harness.sh
# Exit 0 iff EACCES is surfaced, no partial WAL growth occurs, and the broker
# remains available after the failed durable append.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BROKER="$ROOT/build/hyrxmq-listen"

BROKER_PID=""
TMPROOT=""

cleanup() {
    if [ -n "$BROKER_PID" ]; then kill -9 "$BROKER_PID" 2>/dev/null; fi
    if [ -n "$TMPROOT" ] && [ -d "$TMPROOT" ]; then
        chmod -R u+rwX "$TMPROOT" 2>/dev/null || true
        rm -rf "$TMPROOT"
    fi
    wait 2>/dev/null
}
trap cleanup EXIT INT TERM

build_broker() {
    if [ ! -x "$BROKER" ]; then
        echo "disk-failure: broker missing — building"
        if command -v pixi >/dev/null 2>&1; then
            pixi run hyrxmq-listen
        else
            mkdir -p "$ROOT/build"
            bash scripts/mojo_rust_link.sh build -I src -I vendor/flare src/hyrxmq/main_listen.mojo -o "$BROKER"
        fi
    else
        echo "disk-failure: broker present at $BROKER"
    fi
    [ -x "$BROKER" ] || { echo "disk-failure: broker build FAILED" >&2; return 1; }

    # The listener dlopens this runtime library relative to build/.
    mkdir -p "$ROOT/build"
    if [ ! -f "$ROOT/build/libflare_tls.so" ]; then
        cp "$ROOT/vendor/libflare_tls.so" "$ROOT/build/libflare_tls.so" || return 1
    fi
    return 0
}

VENV="${TMPDIR:-/tmp}/hyrxmq-pika-venv"
resolve_python() {
    if [ -n "${PYTHON:-}" ]; then
        PY="$PYTHON"
        return 0
    fi
    if python3 -c 'import pika' >/dev/null 2>&1; then
        PY=python3
        return 0
    fi
    if [ -x "$VENV/bin/python" ] && "$VENV/bin/python" -c 'import pika' >/dev/null 2>&1; then
        PY="$VENV/bin/python"
        return 0
    fi
    echo "disk-failure: pika not found — creating venv at $VENV" >&2
    python3 -m venv "$VENV" >/dev/null 2>&1 || return 1
    "$VENV/bin/pip" install -q pika >/dev/null 2>&1 || return 1
    PY="$VENV/bin/python"
    return 0
}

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
    local host="$1" port="$2" tries="${3:-100}"
    local i=0
    while [ "$i" -lt "$tries" ]; do
        if python3 - "$host" "$port" <<'PY' >/dev/null 2>&1
import socket, sys
s = socket.socket()
s.settimeout(0.2)
try:
    s.connect((sys.argv[1], int(sys.argv[2])))
except OSError:
    sys.exit(1)
s.close()
PY
        then
            return 0
        fi
        sleep 0.05
        i=$((i + 1))
    done
    return 1
}

# ---- main --------------------------------------------------------------------
if ! build_broker; then
    echo "DISK_FAILURE_HARNESS=FAIL (build)"
    exit 1
fi
if ! resolve_python; then
    echo "DISK_FAILURE_HARNESS=FAIL (no pika)"
    exit 1
fi

TMPROOT="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-diskfail.XXXXXX")"
RODIR="$TMPROOT/readonly"
mkdir -p "$RODIR"
WAL="$RODIR/wal.log"
LOG="$TMPROOT/broker.log"
PORT="$(free_port)"

# chmod 500 does NOT deny writes to root. When run as root (common in
# containers), run the broker as nobody so the permissions test is genuine.
if [ "$(id -u)" -eq 0 ]; then
    if ! command -v setpriv >/dev/null 2>&1 || ! getent passwd nobody >/dev/null 2>&1; then
        echo "DISK_FAILURE_HARNESS=FAIL (cannot drop root privileges for EACCES test)" >&2
        exit 1
    fi
    NOBODY_UID="$(id -u nobody)"
    NOBODY_GID="$(id -g nobody)"
    chown -R "$NOBODY_UID:$NOBODY_GID" "$TMPROOT"
    chmod 755 "$TMPROOT"
    BROKER_RUN=(setpriv --reuid="$NOBODY_UID" --regid="$NOBODY_GID" --clear-groups env)
else
    BROKER_RUN=(env)
fi

start_broker() {
    "${BROKER_RUN[@]}" HYRXMQ_HOST=127.0.0.1 HYRXMQ_PORT="$PORT" \
        HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH="$WAL" \
        "$BROKER" >>"$LOG" 2>&1 &
    BROKER_PID=$!
    if ! wait_port 127.0.0.1 "$PORT"; then
        echo "disk-failure: broker did not become ready" >&2
        cat "$LOG" >&2
        return 1
    fi
    return 0
}

# First create a valid durable queue and WAL record while the directory is
# writable. Then restart with the existing WAL readable but not writable. This
# isolates the message-append failure from queue-declaration failure.
chmod 700 "$RODIR"
if ! start_broker; then
    echo "DISK_FAILURE_HARNESS=FAIL (initial start)"
    exit 1
fi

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
ch.queue_declare(queue="disk-q", durable=True)
conn.close()
print("DURABLE_QUEUE_SETUP=ok")
PY
setup_rc=$?
if [ "$setup_rc" -ne 0 ] || [ ! -f "$WAL" ]; then
    echo "DISK_FAILURE_HARNESS=FAIL (could not prepare durable WAL)"
    exit 1
fi

# Abruptly stop the broker; restart against the same WAL. The broker identity
# can read the existing file but cannot open it for append.
kill -9 "$BROKER_PID" 2>/dev/null
wait "$BROKER_PID" 2>/dev/null
BROKER_PID=""
before_size="$(stat -c %s "$WAL")"
chmod 400 "$WAL"
chmod 500 "$RODIR"

if ! start_broker; then
    echo "DISK_FAILURE_HARNESS=FAIL (read-only restart)"
    exit 1
fi
echo "disk-failure: broker restarted with read-only WAL (bytes=$before_size)"

# This publish targets the already-declared durable queue. Its WAL append must
# fail at open_append; a successful return would acknowledge an unpersisted
# durable message.
"$PY" - "$PORT" <<'PY'
import sys
import pika
port = int(sys.argv[1])
try:
    conn = pika.BlockingConnection(pika.ConnectionParameters(
        host="127.0.0.1", port=port,
        credentials=pika.PlainCredentials("admin", "password"),
        connection_attempts=1, socket_timeout=5,
    ))
    ch = conn.channel()
    ch.confirm_delivery()
    ch.basic_publish(
        exchange="", routing_key="disk-q", body=b"disk-failure",
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()
    print("PUBLISH_RAISED=False")
    sys.exit(1)
except pika.exceptions.ConnectionClosedByBroker as exc:
    print("PUBLISH_RAISED=True (%s reply_code=%s reply_text=%s)" % (
        type(exc).__name__, exc.reply_code, exc.reply_text
    ))
    if exc.reply_code != 541 or "INTERNAL_ERROR" not in exc.reply_text:
        sys.exit(1)
    sys.exit(0)
except Exception as exc:
    print("PUBLISH_RAISED_WRONG_ERROR=True (%s)" % type(exc).__name__)
    sys.exit(1)
PY
pub_rc=$?
publish_failed="no"
[ "$pub_rc" -eq 0 ] && publish_failed="yes"

sleep 0.2
alive="no"
if kill -0 "$BROKER_PID" 2>/dev/null; then alive="yes"; fi
echo "disk-failure: broker process alive=$alive"

# A fresh client connection must still negotiate after the failed durable
# publish; this distinguishes a contained write failure from broker death.
health="no"
"$PY" - "$PORT" <<'PY'
import sys
import pika
port = int(sys.argv[1])
try:
    conn = pika.BlockingConnection(pika.ConnectionParameters(
        host="127.0.0.1", port=port,
        credentials=pika.PlainCredentials("admin", "password"),
        connection_attempts=1, socket_timeout=5,
    ))
    ch = conn.channel()
    assert ch.is_open and conn.is_open
    conn.close()
    print("HEALTH=ok")
except Exception as exc:
    print("HEALTH=fail:%s" % type(exc).__name__)
    sys.exit(1)
PY
health_rc=$?
[ "$health_rc" -eq 0 ] && health="yes"

after_size="$(stat -c %s "$WAL")"
echo "disk-failure: publish_failed=$publish_failed health=$health WAL_before=$before_size WAL_after=$after_size"

kill -9 "$BROKER_PID" 2>/dev/null
wait "$BROKER_PID" 2>/dev/null
BROKER_PID=""

# Restore write access so the EXIT trap can remove the temporary tree.
chmod 600 "$WAL"
chmod 700 "$RODIR"

if [ "$alive" = "yes" ] && [ "$health" = "yes" ] &&
   [ "$publish_failed" = "yes" ] && [ "$before_size" = "$after_size" ]; then
    echo "DISK_FAILURE_HARNESS=PASS (EACCES on durable append; broker alive and serving)"
    exit 0
else
    echo "DISK_FAILURE_HARNESS=FAIL (alive=$alive health=$health publish_failed=$publish_failed WAL_before=$before_size WAL_after=$after_size)"
    exit 1
fi
