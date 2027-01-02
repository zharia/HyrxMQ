#!/usr/bin/env python3
"""Runtime JSON logging and per-connection correlation probe for hyrxmq-listen."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path

import pika


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def run_case(
    binary: Path,
    level: str,
    expect_connection_records: bool,
    expect_method_records: bool,
) -> list[dict]:
    port = free_port()
    env = os.environ.copy()
    env.update(
        HYRXMQ_HOST="127.0.0.1",
        HYRXMQ_PORT=str(port),
        HYRXMQ_LOG_LEVEL=level,
        HYRXMQ_STORAGE_MODE="disabled",
        HYRXMQ_USERS="logging-probe:probe-secret",
    )
    proc = subprocess.Popen(
        [str(binary.resolve())],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        # Use the first authenticated AMQP connection as the readiness
        # check itself. A throwaway TCP probe would create a third accepted
        # connection and distort the exact two-client correlation assertion.
        connections = []
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not connections:
            if proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup: {proc.stdout.read()}")
            try:
                connection = pika.BlockingConnection(pika.ConnectionParameters(
                    host="127.0.0.1",
                    port=port,
                    credentials=pika.PlainCredentials("logging-probe", "probe-secret"),
                    heartbeat=0,
                    connection_attempts=1,
                    socket_timeout=4,
                ))
                connections.append(connection)
            except Exception:
                time.sleep(0.1)
        if not connections:
            raise TimeoutError("broker did not accept an authenticated AMQP connection")

        # Hold two real AMQP connections open concurrently, then interleave
        # protocol operations. The log check proves lifecycle and
        # method-dispatch records retain distinct per-connection identities.
        try:
            for index in range(1, 2):
                connection = pika.BlockingConnection(pika.ConnectionParameters(
                    host="127.0.0.1",
                    port=port,
                    credentials=pika.PlainCredentials("logging-probe", "probe-secret"),
                    heartbeat=0,
                    connection_attempts=1,
                    socket_timeout=4,
                ))
                connections.append(connection)

            for index, connection in enumerate(connections):
                channel = connection.channel()
                queue = f"logging-probe-{level.lower()}-{index}"
                channel.queue_declare(queue=queue, exclusive=True, auto_delete=True)
                channel.basic_publish("", queue, f"logging-probe-body-{index}".encode())
                method, _properties, body = channel.basic_get(queue=queue, auto_ack=False)
                assert method is not None
                assert body == f"logging-probe-body-{index}".encode()
                channel.basic_ack(method.delivery_tag)
        finally:
            for connection in reversed(connections):
                try:
                    connection.close()
                except Exception:
                    pass
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
        output, _ = proc.communicate(timeout=8)

    records = []
    for line in output.splitlines():
        if not line.startswith("{"):
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise AssertionError(f"invalid structured log record: {line!r}") from exc

    connection_records = [
        record for record in records
        if record.get("message") in ("connection.accepted", "connection.closed")
    ]
    method_records = [
        record for record in records
        if record.get("message") == "amqp.method.dispatched"
    ]
    if expect_connection_records:
        accepted = [r for r in connection_records if r["message"] == "connection.accepted"]
        closed = [r for r in connection_records if r["message"] == "connection.closed"]
        assert len(accepted) >= 2, f"expected two accepted connections; output={output!r}"
        assert len(closed) >= 2, f"expected two closed connections; output={output!r}"
        accepted_ids = {r.get("correlation_id") for r in accepted}
        closed_ids = {r.get("correlation_id") for r in closed}
        assert len(accepted_ids) >= 2, f"expected distinct concurrent connection IDs: {accepted_ids}"
        assert "" not in accepted_ids and None not in accepted_ids
        assert accepted_ids <= closed_ids, "connection IDs did not correlate each accept with its close"
        assert not any("probe-secret" in json.dumps(r) for r in records)
    else:
        assert not connection_records, f"{level} threshold failed to filter INFO events"

    if expect_method_records:
        assert method_records, f"missing AMQP method-dispatch records; output={output!r}"
        accepted_ids = {
            r.get("correlation_id") for r in connection_records
            if r.get("message") == "connection.accepted"
        }
        method_ids = {r.get("correlation_id") for r in method_records}
        correlated_client_ids = accepted_ids & method_ids
        assert len(correlated_client_ids) >= 2, (
            "both concurrent AMQP sessions must emit method events under their "
            f"own accepted connection IDs; accepted={accepted_ids}, methods={method_ids}"
        )
        assert method_ids <= accepted_ids, (
            "protocol method event references a connection without a lifecycle accept"
        )
        assert all(
            "class_id" in r.get("fields", {}) and "method_id" in r.get("fields", {})
            for r in method_records
        ), "protocol method coordinates missing from nested fields object"

        broker_messages = {
            "queue.declared",
            "message.publish.routed",
            "delivery.ack.requested",
        }
        broker_records = [
            record for record in records
            if record.get("message") in broker_messages
        ]
        broker_ids = {record.get("correlation_id") for record in broker_records}
        assert correlated_client_ids <= broker_ids, (
            "broker-operation records lost correlation for one or more AMQP sessions"
        )
        for correlation_id in correlated_client_ids:
            seen = {
                record.get("message") for record in broker_records
                if record.get("correlation_id") == correlation_id
            }
            assert broker_messages <= seen, (
                f"broker operation events incomplete for {correlation_id}: {seen}"
            )
    else:
        assert not method_records, f"{level} threshold failed to filter DEBUG method events"
    return records


def run_storage_mode_probe(
    binary: Path,
    root: Path,
    mode: str,
    journal_enabled: bool,
    persistence_enabled: bool,
) -> None:
    port = free_port()
    storage_path = root / f"{mode}.wal" if mode == "file" else root / mode
    env = os.environ.copy()
    env.update(
        HYRXMQ_HOST="127.0.0.1",
        HYRXMQ_PORT=str(port),
        HYRXMQ_LOG_LEVEL="INFO",
        HYRXMQ_STORAGE_MODE=mode,
        HYRXMQ_STORAGE_PATH=str(storage_path),
        HYRXMQ_USERS="logging-probe:probe-secret",
    )
    env.pop("HYRXMQ_CHECKPOINT_RECORDS", None)
    env.pop("HYRXMQ_WAL_SEGMENT_BYTES", None)
    if mode in ("disabled", "memory"):
        # Prove that explicit volatile modes ignore dormant, malformed WAL
        # tuning instead of accidentally parsing or opening it.
        env["HYRXMQ_CHECKPOINT_RECORDS"] = "not-an-integer"
        env["HYRXMQ_WAL_SEGMENT_BYTES"] = "not-an-integer"
    elif mode == "rust-wal":
        env["HYRXMQ_CHECKPOINT_RECORDS"] = "2"
        env["HYRXMQ_WAL_SEGMENT_BYTES"] = "1048576"

    proc = subprocess.Popen(
        [str(binary.resolve())],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    connection = None
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                connection = pika.BlockingConnection(pika.ConnectionParameters(
                    host="127.0.0.1",
                    port=port,
                    credentials=pika.PlainCredentials("logging-probe", "probe-secret"),
                    heartbeat=0,
                    connection_attempts=1,
                    socket_timeout=2,
                ))
                break
            except Exception:
                time.sleep(0.1)
        if connection is None:
            raise TimeoutError(f"{mode} storage mode did not accept an AMQP connection")
        connection.close()
        connection = None
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
        output, _ = proc.communicate(timeout=8)

    records = []
    for line in output.splitlines():
        if line.startswith("{"):
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as exc:
                raise AssertionError(f"invalid {mode} startup log: {line!r}") from exc

    for event in ("storage.mode.selected", "listener.started"):
        matching = [record for record in records if record.get("message") == event]
        assert len(matching) == 1, f"{mode}: expected one {event}; output={output!r}"
        fields = matching[0].get("fields", {})
        assert fields.get("storage_mode") == mode, (
            f"{mode}: {event} reports wrong storage mode: {fields}"
        )
        assert fields.get("journal_enabled") is journal_enabled, (
            f"{mode}: {event} reports wrong journal_enabled: {fields}"
        )
        assert fields.get("persistence_enabled") is persistence_enabled, (
            f"{mode}: {event} reports wrong persistence_enabled: {fields}"
        )
    assert "probe-secret" not in output, f"{mode}: credentials leaked into logs"
    print(f"storage_mode_startup_{mode}=PASS")


def main() -> int:
    binary = Path(os.environ.get("HYRXMQ_LISTEN_BIN", "build/hyrxmq-listen"))
    if not binary.is_file():
        raise FileNotFoundError(binary)
    with tempfile.TemporaryDirectory(prefix="hyrxmq-logging-") as temp:
        root = Path(temp)
        run_case(binary, "INFO", True, False)
        run_case(binary, "DEBUG", True, True)
        run_case(binary, "WARN", False, False)
        run_storage_mode_probe(binary, root, "disabled", False, False)
        run_storage_mode_probe(binary, root, "memory", True, False)
        run_storage_mode_probe(binary, root, "file", True, True)
        run_storage_mode_probe(binary, root, "rust-wal", True, True)
    print("RUNTIME_STRUCTURED_LOGGING=PASS")
    print("connection_correlation=PASS")
    print("protocol_method_correlation=PASS")
    print("broker_operation_correlation=PASS")
    print("multi_connection_correlation=PASS")
    print("severity_filtering=PASS")
    print("secret_absence=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
