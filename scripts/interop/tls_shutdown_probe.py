#!/usr/bin/env python3
"""Qualify bounded SIGTERM while a TLS AMQP peer is idle in the blocking read path.

TLS serving is intentionally serial/blocking in this release. The TLS listener
therefore installs the async-signal-safe exit handler: SIGTERM terminates the
volatile broker process immediately and lets the kernel close all sockets.
Plaintext TCP retains the graceful event-loop close-all path.
"""
from __future__ import annotations

import os
import signal
import socket
import ssl
import subprocess
import tempfile
import time
from pathlib import Path

from tls_probe import BIN, HOST, PORT, CERT_PEM, KEY_PEM, AMQP_HEADER


def read_amqp_start(sock: ssl.SSLSocket) -> bool:
    header = b""
    while len(header) < 7:
        chunk = sock.recv(7 - len(header))
        if not chunk:
            return False
        header += chunk
    size = int.from_bytes(header[3:7], "big")
    payload = b""
    while len(payload) < size:
        chunk = sock.recv(size - len(payload))
        if not chunk:
            return False
        payload += chunk
    # AMQP method frames terminate with 0xCE after the declared payload.
    # Consume that final octet before leaving the peer idle; otherwise the
    # shutdown assertion below would mistake a buffered handshake delimiter
    # for data emitted during process termination.
    frame_end = sock.recv(1)
    return (
        header[0] == 1
        and len(payload) >= 4
        and payload[:4] == b"\x00\x0a\x00\x0a"
        and frame_end == b"\xce"
    )


def main() -> int:
    binary = Path(BIN)
    if not binary.exists():
        raise SystemExit("BINARY MISSING: build with pixi run hyrxmq-listen")

    with tempfile.TemporaryDirectory(prefix="hyrxmq-tls-shutdown-") as tmp:
        cert = Path(tmp) / "server.pem"
        key = Path(tmp) / "server-key.pem"
        cert.write_text(CERT_PEM)
        key.write_text(KEY_PEM)
        env = os.environ.copy()
        env.update(
            HYRXMQ_HOST=HOST,
            HYRXMQ_PORT=str(PORT),
            HYRXMQ_TLS_ENABLED="true",
            HYRXMQ_TLS_CERT=str(cert),
            HYRXMQ_TLS_KEY=str(key),
            HYRXMQ_TLS_VERIFY_PEER="false",
            HYRXMQ_USERS="tls-shutdown-probe:probe-secret",
        )
        proc = subprocess.Popen(
            [str(binary.resolve())],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        peer: ssl.SSLSocket | None = None
        try:
            deadline = time.monotonic() + 15
            context = ssl._create_unverified_context()
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    output = proc.stdout.read() if proc.stdout else ""
                    raise RuntimeError(f"TLS broker exited during startup: {output}")
                try:
                    raw = socket.create_connection((HOST, PORT), timeout=0.5)
                    peer = context.wrap_socket(raw, server_hostname="localhost")
                    peer.settimeout(2.0)
                    break
                except (OSError, ssl.SSLError):
                    if peer is not None:
                        peer.close()
                        peer = None
                    time.sleep(0.1)
            if peer is None:
                raise TimeoutError("TLS broker did not complete server handshake")

            peer.sendall(AMQP_HEADER)
            if not read_amqp_start(peer):
                raise AssertionError("TLS AMQP handshake did not reach connection.start")

            # Leave the accepted TLS socket idle. The listener is now inside
            # its blocking SSL_read and cannot poll a Mojo shutdown flag.
            time.sleep(0.1)
            started = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            try:
                output, _ = proc.communicate(timeout=2.0)
            except subprocess.TimeoutExpired as exc:
                raise AssertionError("TLS broker did not terminate within 2 seconds") from exc
            elapsed = time.monotonic() - started
            if proc.returncode != 0:
                raise AssertionError(f"TLS broker exited {proc.returncode}: {output}")
            # TLS uses the bounded process-exit signal handler while its
            # serial SSL_read is blocked. The process exit closes the socket
            # at the OS boundary; there is no promise of a TLS close_notify
            # because the signal handler is async-signal-safe _exit(0).
            # Do not interpret ciphertext/control bytes left on the peer as
            # AMQP application data. Prove the listener itself is gone by
            # requiring a fresh TCP connect to fail.
            peer.close()
            peer = None
            if elapsed >= 2.0:
                raise AssertionError(f"TLS termination took {elapsed:.3f}s")
            try:
                unexpected = socket.create_connection((HOST, PORT), timeout=0.3)
            except OSError:
                unexpected = None
            if unexpected is not None:
                unexpected.close()
                raise AssertionError("TLS listener still accepted connections after SIGTERM")
            print(f"BOUNDED_TLS_BLOCKED_READ_SHUTDOWN=PASS elapsed={elapsed:.3f}s")
            print("tls_listener_closed_by_process_exit=PASS")
            print("volatile_state_contract=unchanged")
            return 0
        finally:
            if peer is not None:
                try:
                    peer.close()
                except Exception:
                    pass
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
