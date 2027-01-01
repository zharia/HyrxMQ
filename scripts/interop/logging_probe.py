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


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def run_case(binary: Path, level: str, expect_connection_records: bool) -> list[dict]:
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
        deadline = time.monotonic() + 15
        connected = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup: {proc.stdout.read()}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    connected = True
                break
            except OSError:
                time.sleep(0.1)
        if not connected:
            raise TimeoutError("broker did not bind its listener")
        time.sleep(0.25)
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
    if expect_connection_records:
        accepted = [r for r in connection_records if r["message"] == "connection.accepted"]
        closed = [r for r in connection_records if r["message"] == "connection.closed"]
        assert accepted, f"missing connection.accepted record; output={output!r}"
        assert closed, f"missing connection.closed record; output={output!r}"
        accepted_ids = {r.get("correlation_id") for r in accepted}
        closed_ids = {r.get("correlation_id") for r in closed}
        assert "" not in accepted_ids and None not in accepted_ids
        assert accepted_ids & closed_ids, "connection ID did not correlate accept and close"
        assert not any("probe-secret" in json.dumps(r) for r in records)
    else:
        assert not connection_records, f"{level} threshold failed to filter INFO events"
    return records


def main() -> int:
    binary = Path(os.environ.get("HYRXMQ_LISTEN_BIN", "build/hyrxmq-listen"))
    if not binary.is_file():
        raise FileNotFoundError(binary)
    with tempfile.TemporaryDirectory(prefix="hyrxmq-logging-"):
        run_case(binary, "INFO", True)
        run_case(binary, "WARN", False)
    print("RUNTIME_STRUCTURED_LOGGING=PASS")
    print("connection_correlation=PASS")
    print("severity_filtering=PASS")
    print("secret_absence=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
