#!/usr/bin/env python3
"""Bounded SIGTERM shutdown qualification with an active AMQP TCP peer."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import time
from pathlib import Path


AMQP_HEADER = b"AMQP\x00\x00\x09\x01"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def main() -> int:
    binary = Path(os.environ.get("HYRXMQ_LISTEN_BIN", "build/hyrxmq-listen"))
    if not binary.is_file():
        raise FileNotFoundError(binary)
    port = free_port()
    env = os.environ.copy()
    env.update(
        HYRXMQ_HOST="127.0.0.1",
        HYRXMQ_PORT=str(port),
        HYRXMQ_STORAGE_MODE="disabled",
        HYRXMQ_USERS="shutdown-probe:probe-secret",
    )
    proc = subprocess.Popen(
        [str(binary.resolve())],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    peer = None
    try:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup: {proc.stdout.read()}")
            try:
                peer = socket.create_connection(("127.0.0.1", port), timeout=0.5)
                break
            except OSError:
                time.sleep(0.1)
        if peer is None:
            raise TimeoutError("broker did not bind")
        peer.settimeout(2.0)
        peer.sendall(AMQP_HEADER)
        start = peer.recv(4096)
        assert start, "broker did not return connection.start after AMQP header"

        started = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        try:
            output, _ = proc.communicate(timeout=3.0)
        except subprocess.TimeoutExpired as exc:
            raise AssertionError("broker did not stop within the 3-second bound") from exc
        elapsed = time.monotonic() - started
        assert proc.returncode == 0, f"broker exited {proc.returncode}: {output}"

        peer.settimeout(1.0)
        try:
            remaining = peer.recv(4096)
        except socket.timeout as exc:
            raise AssertionError("active peer socket was not closed on shutdown") from exc
        assert remaining == b"", f"peer received unexpected bytes after shutdown: {remaining!r}"
        assert elapsed < 3.0, f"shutdown exceeded the 3-second bound: {elapsed:.3f}s"
        print(f"BOUNDED_ACTIVE_CONNECTION_SHUTDOWN=PASS elapsed={elapsed:.3f}s")
        print("active_peer_closed=PASS")
        print("volatile_state_contract=unchanged")
        return 0
    finally:
        if peer is not None:
            peer.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
