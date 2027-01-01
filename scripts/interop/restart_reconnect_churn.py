#!/usr/bin/env python3
"""Exercise repeated broker restarts and client reconnects against a Docker broker.

The broker is deliberately volatile: every process replacement must discard
its queue topology and messages. The client must reconnect, observe that the
old queue no longer exists, recreate it, and complete a publish/get/ack cycle.

Required environment: pika installed; Docker CLI access; a running container
name passed as argv[1]. Optional HYRXMQ_CHURN_CYCLES (default 10),
HYRXMQ_AMQP_HOST (default 127.0.0.1), HYRXMQ_AMQP_PORT (default 5673),
HYRXMQ_AMQP_USER and HYRXMQ_AMQP_PASSWORD.
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
import uuid

import pika


HOST = os.environ.get("HYRXMQ_AMQP_HOST", "127.0.0.1")
PORT = int(os.environ.get("HYRXMQ_AMQP_PORT", "5673"))
USER = os.environ.get("HYRXMQ_AMQP_USER", "admin")
PASSWORD = os.environ.get("HYRXMQ_AMQP_PASSWORD", "")
CYCLES = int(os.environ.get("HYRXMQ_CHURN_CYCLES", "10"))
QUEUE = "hyrxmq-restart-churn-" + uuid.uuid4().hex


def wait_healthy(container: str, timeout: float = 90.0) -> None:
    deadline = time.monotonic() + timeout
    last_state = "unknown"
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["docker", "inspect", "--format={{.State.Health.Status}}", container],
            check=False, capture_output=True, text=True,
        )
        last_state = result.stdout.strip() or result.stderr.strip() or "unknown"
        if result.returncode == 0 and last_state == "healthy":
            return
        if result.returncode == 0 and last_state == "unhealthy":
            logs = subprocess.run(
                ["docker", "logs", "--tail", "80", container],
                check=False, capture_output=True, text=True,
            )
            raise RuntimeError(
                f"container became unhealthy: {container}\n{logs.stdout}\n{logs.stderr}"
            )
        time.sleep(1)
    raise TimeoutError(f"{container} did not become healthy; last state={last_state}")


def connect() -> pika.BlockingConnection:
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=HOST,
            port=PORT,
            virtual_host="/",
            credentials=pika.PlainCredentials(USER, PASSWORD),
            connection_attempts=5,
            retry_delay=1,
            socket_timeout=5,
            blocked_connection_timeout=5,
            heartbeat=5,
        )
    )


def exercise_round(round_number: int) -> None:
    connection = connect()
    try:
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE, durable=False, auto_delete=False)
        body = f"round-{round_number}".encode()
        channel.basic_publish(exchange="", routing_key=QUEUE, body=body)
        method, _properties, received = channel.basic_get(queue=QUEUE, auto_ack=False)
        if method is None or received != body:
            raise AssertionError(
                f"round {round_number}: publish/get mismatch; "
                f"method={method!r}, body={received!r}, expected={body!r}"
            )
        channel.basic_ack(method.delivery_tag)
        empty, _properties, _body = channel.basic_get(queue=QUEUE, auto_ack=False)
        if empty is not None:
            raise AssertionError(f"round {round_number}: queue not empty after ack")
        print(f"ROUND_{round_number}=PASS publish/get/ack")
    finally:
        connection.close()


def assert_state_was_lost() -> None:
    connection = connect()
    try:
        channel = connection.channel()
        try:
            channel.queue_declare(queue=QUEUE, passive=True)
        except pika.exceptions.ChannelClosedByBroker as exc:
            if exc.reply_code != 404:
                raise AssertionError(
                    f"expected 404 for pre-restart queue, got {exc.reply_code}: {exc.reply_text}"
                ) from exc
        else:
            raise AssertionError("queue topology survived broker process replacement")
    finally:
        connection.close()


def main() -> int:
    if len(sys.argv) != 2:
        print(f"usage: {sys.argv[0]} CONTAINER_NAME", file=sys.stderr)
        return 2
    if CYCLES < 1 or CYCLES > 100:
        print("HYRXMQ_CHURN_CYCLES must be between 1 and 100", file=sys.stderr)
        return 2
    container = sys.argv[1]
    try:
        wait_healthy(container)
        for cycle in range(1, CYCLES + 1):
            exercise_round(cycle)
            subprocess.run(["docker", "restart", container], check=True, timeout=120)
            wait_healthy(container)
            assert_state_was_lost()
            print(f"RESTART_{cycle}=PASS volatile topology absent; client reconnected")
        # Prove the same client can resume useful work after the final restart.
        exercise_round(CYCLES + 1)
    except Exception as exc:
        print(f"RECONNECT_CHURN=FAIL {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(f"RECONNECT_CHURN=PASS cycles={CYCLES} queue={QUEUE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
