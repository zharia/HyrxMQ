#!/usr/bin/env python3
"""Live SIGHUP credential rotation qualification for hyrxmq-listen."""

from __future__ import annotations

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
        return sock.getsockname()[1]


def connect(port: int, username: str, password: str, timeout: float = 2.0):
    params = pika.ConnectionParameters(
        host="127.0.0.1",
        port=port,
        credentials=pika.PlainCredentials(username, password),
        connection_attempts=1,
        socket_timeout=timeout,
        stack_timeout=timeout,
        blocked_connection_timeout=timeout,
    )
    return pika.BlockingConnection(params)


def wait_ready(port: int, username: str, password: str) -> None:
    deadline = time.monotonic() + 15
    last_error = None
    while time.monotonic() < deadline:
        try:
            conn = connect(port, username, password)
            conn.close()
            return
        except Exception as exc:  # startup race only
            last_error = exc
            time.sleep(0.2)
    raise RuntimeError(f"broker did not become ready: {last_error!r}")


def wait_for_auth(port: int, username: str, password: str, accepted: bool) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            conn = connect(port, username, password)
            conn.close()
            if accepted:
                return
        except pika.exceptions.ProbableAuthenticationError:
            if not accepted:
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise AssertionError(
        f"credential acceptance did not converge: {username!r}, accepted={accepted}"
    )


def main() -> int:
    binary = Path(os.environ.get("HYRXMQ_LISTEN_BIN", "build/hyrxmq-listen"))
    if not binary.is_file():
        raise FileNotFoundError(binary)

    with tempfile.TemporaryDirectory(prefix="hyrxmq-rotation-") as tmp:
        root = Path(tmp)
        credential_file = root / "users.conf"
        credential_file.write_text("rotation-user:old-secret\n")
        credential_file.chmod(0o600)
        port = free_port()
        env = os.environ.copy()
        env.update(
            HYRXMQ_HOST="127.0.0.1",
            HYRXMQ_PORT=str(port),
            HYRXMQ_USERS_FILE=str(credential_file),
            HYRXMQ_STORAGE_MODE="disabled",
        )
        proc = subprocess.Popen(
            [str(binary.resolve())],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            wait_ready(port, "rotation-user", "old-secret")
            original_pid = proc.pid

            replacement = root / "users.next"
            replacement.write_text("rotation-user:new-secret\n")
            replacement.chmod(0o600)
            os.replace(replacement, credential_file)
            os.kill(proc.pid, signal.SIGHUP)
            wait_for_auth(port, "rotation-user", "new-secret", True)
            wait_for_auth(port, "rotation-user", "old-secret", False)
            assert proc.poll() is None and proc.pid == original_pid

            # A malformed replacement must not evict the last known-good table.
            replacement.write_text("this-is-not-a-user-record\n")
            replacement.chmod(0o600)
            os.replace(replacement, credential_file)
            os.kill(proc.pid, signal.SIGHUP)
            time.sleep(0.5)
            wait_for_auth(port, "rotation-user", "new-secret", True)
            assert proc.poll() is None and proc.pid == original_pid

            print("CREDENTIAL_ROTATION=PASS")
            print("startup_file=PASS")
            print("sighup_rotation_without_restart=PASS")
            print("superseded_credential_rejected=PASS")
            print("malformed_reload_preserves_active_table=PASS")
            return 0
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            if proc.stdout:
                output = proc.stdout.read()
                if proc.returncode not in (0, None):
                    print(output)


if __name__ == "__main__":
    raise SystemExit(main())
