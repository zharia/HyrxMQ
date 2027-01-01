#!/usr/bin/env python3
"""Run Node, Java and Go clients through repeated volatile broker replacement."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import pika

ROOT = Path(__file__).resolve().parents[2]
HOST = os.environ.get("HYRXMQ_AMQP_HOST", "127.0.0.1")
PORT = int(os.environ.get("HYRXMQ_AMQP_PORT", "5702"))
USER = os.environ.get("HYRXMQ_AMQP_USER", "admin")
PASSWORD = os.environ.get("HYRXMQ_AMQP_PASSWORD", "")
CYCLES = int(os.environ.get("HYRXMQ_CLIENT_CHURN_CYCLES", "3"))
NODE_MODULES = Path(os.environ.get("NODE_INTEROP_DIR", "/tmp/node-interop")) / "node_modules"
JAVA_CACHE = Path(os.environ.get("JAVA_INTEROP_CACHE", "/tmp/hyrxmq-java-interop"))
GO_BIN = Path(os.environ.get("GO_INTEROP_BIN", "/tmp/go_interop"))
CONTAINER = "hyrxmq-pika-lifecycle"
AMQP_TIMEOUT = 8


def run(command: list[str], env: dict[str, str], label: str, timeout: int = 180) -> None:
    result = subprocess.run(
        command, cwd=ROOT, env=env, text=True, capture_output=True,
        timeout=timeout, check=False,
    )
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    if result.returncode != 0:
        raise RuntimeError(f"{label} exited {result.returncode}")
    print(f"{label}=PASS")


def wait_healthy() -> None:
    deadline = time.monotonic() + 90
    last = "unknown"
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["docker", "inspect", "--format={{.State.Health.Status}}", CONTAINER],
            check=False, capture_output=True, text=True,
        )
        last = result.stdout.strip() or result.stderr.strip() or "unknown"
        if result.returncode == 0 and last == "healthy":
            return
        if result.returncode == 0 and last == "unhealthy":
            logs = subprocess.run(
                ["docker", "logs", "--tail", "80", CONTAINER],
                check=False, capture_output=True, text=True,
            )
            raise RuntimeError(f"broker unhealthy: {logs.stdout}\n{logs.stderr}")
        time.sleep(1)
    raise TimeoutError(f"broker failed to become healthy; state={last}")


def pika_connection() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=HOST, port=PORT, virtual_host="/",
        credentials=pika.PlainCredentials(USER, PASSWORD),
        connection_attempts=3, retry_delay=0.5, socket_timeout=AMQP_TIMEOUT,
        blocked_connection_timeout=AMQP_TIMEOUT, heartbeat=2,
    ))


def seed_sentinel(queue: str) -> None:
    connection = pika_connection()
    try:
        channel = connection.channel()
        channel.queue_declare(queue=queue, durable=False, auto_delete=False)
        channel.basic_publish("", queue, b"must-disappear-with-process")
    finally:
        connection.close()


def assert_sentinel_lost(queue: str) -> None:
    connection = pika_connection()
    try:
        channel = connection.channel()
        try:
            channel.queue_declare(queue=queue, passive=True)
        except pika.exceptions.ChannelClosedByBroker as exc:
            if exc.reply_code != 404:
                raise AssertionError(
                    f"sentinel passive declare returned {exc.reply_code}, expected 404"
                ) from exc
        else:
            raise AssertionError("pre-restart queue survived broker process replacement")
    finally:
        connection.close()


def prepare_java(tmp: Path) -> tuple[list[str], str]:
    client_jar = JAVA_CACHE / "amqp-client-5.21.0.jar"
    slf4j_jar = JAVA_CACHE / "slf4j-api-1.7.36.jar"
    for jar in (client_jar, slf4j_jar):
        if not jar.is_file():
            raise FileNotFoundError(f"Java interop dependency not found: {jar}")
    java_dir = tmp / "java"
    java_dir.mkdir()
    classpath = f"{client_jar}:{slf4j_jar}"
    run(["javac", "-cp", classpath, "-d", str(java_dir),
         str(ROOT / "scripts/interop/JavaInterop.java")],
        os.environ.copy(), "JAVA_CHURN_COMPILE")
    return ["java", "-cp", f"{java_dir}:{classpath}", "JavaInterop"], classpath


def main() -> int:
    if CYCLES < 1 or CYCLES > 10:
        print("HYRXMQ_CLIENT_CHURN_CYCLES must be between 1 and 10", file=sys.stderr)
        return 2
    required = (shutil.which("node"), shutil.which("java"), shutil.which("javac"))
    if not all(required):
        raise RuntimeError("node, java and javac are required for cross-client churn")
    if not (NODE_MODULES / "amqplib").is_dir():
        raise FileNotFoundError(f"amqplib modules missing: {NODE_MODULES}")
    if not GO_BIN.is_file():
        raise FileNotFoundError(f"Go interop binary missing: {GO_BIN}")

    env = os.environ.copy()
    env.update(
        HYRX_HOST=HOST, HYRX_PORT=str(PORT), HYRX_USER=USER, HYRX_PASS=PASSWORD,
        NODE_PATH=str(NODE_MODULES), GO_INTEROP_BIN=str(GO_BIN),
    )
    with tempfile.TemporaryDirectory(prefix="hyrxmq-cross-client-churn-") as temp:
        java_command, _ = prepare_java(Path(temp))
        wait_healthy()
        for cycle in range(1, CYCLES + 1):
            sentinel = f"hyrxmq-client-churn-{uuid.uuid4().hex}"
            seed_sentinel(sentinel)
            subprocess.run(["docker", "restart", CONTAINER], check=True, timeout=120)
            wait_healthy()
            assert_sentinel_lost(sentinel)
            print(f"CYCLE_{cycle}_VOLATILE_RESET=PASS")

            run(["node", str(ROOT / "scripts/interop/node_interop.js")],
                env, f"CYCLE_{cycle}_NODE")
            run(java_command, env, f"CYCLE_{cycle}_JAVA")
            run([str(GO_BIN)], env, f"CYCLE_{cycle}_GO")

    print(f"CROSS_CLIENT_RESTART_RECONNECT=PASS cycles={CYCLES}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"CROSS_CLIENT_RESTART_RECONNECT=FAIL {type(exc).__name__}: {exc}",
              file=sys.stderr)
        raise SystemExit(1)
