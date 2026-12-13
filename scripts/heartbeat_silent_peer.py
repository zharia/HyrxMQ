#!/usr/bin/env python3
"""Live AMQP silent-peer heartbeat expiry qualification."""
from __future__ import annotations
import os
import socket
import struct
import sys
import time


def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        part = sock.recv(size - len(chunks))
        if not part:
            raise AssertionError("broker closed during AMQP handshake")
        chunks.extend(part)
    return bytes(chunks)


def recv_frame(sock: socket.socket) -> tuple[int, int, bytes]:
    frame_type, channel, size = struct.unpack(">BHI", recv_exact(sock, 7))
    payload = recv_exact(sock, size)
    if recv_exact(sock, 1) != b"\xce":
        raise AssertionError("invalid AMQP frame terminator")
    return frame_type, channel, payload


def send_method(sock: socket.socket, class_id: int, method_id: int, args: bytes) -> None:
    payload = struct.pack(">HH", class_id, method_id) + args
    sock.sendall(struct.pack(">BHI", 1, 0, len(payload)) + payload + b"\xce")


def shortstr(value: bytes) -> bytes:
    if len(value) > 255:
        raise ValueError("AMQP short string exceeds 255 bytes")
    return bytes([len(value)]) + value


def next_method(sock: socket.socket, expected: tuple[int, int]) -> bytes:
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        frame_type, channel, payload = recv_frame(sock)
        if frame_type == 8:
            continue
        if frame_type != 1 or channel != 0 or len(payload) < 4:
            raise AssertionError("unexpected AMQP handshake frame")
        method = struct.unpack(">HH", payload[:4])
        if method != expected:
            raise AssertionError(f"expected {expected}, received {method}")
        return payload[4:]
    raise AssertionError(f"timed out waiting for {expected}")


def handshake(sock: socket.socket, username: str, password: str) -> None:
    sock.sendall(b"AMQP\x00\x00\x09\x01")
    next_method(sock, (10, 10))
    response = b"\x00" + username.encode() + b"\x00" + password.encode()
    start_ok = (
        struct.pack(">I", 0) + shortstr(b"PLAIN")
        + struct.pack(">I", len(response)) + response + shortstr(b"en_US")
    )
    send_method(sock, 10, 11, start_ok)
    tune = next_method(sock, (10, 30))
    if len(tune) != 8:
        raise AssertionError(f"unexpected connection.tune payload length: {len(tune)}")
    channel_max, frame_max, server_heartbeat = struct.unpack(">HIH", tune)
    if server_heartbeat != 1:
        raise AssertionError(f"server advertised heartbeat {server_heartbeat}, expected 1")
    send_method(sock, 10, 31, struct.pack(">HIH", channel_max, frame_max, 1))
    send_method(sock, 10, 40, shortstr(b"/") + shortstr(b"") + b"\x00")
    next_method(sock, (10, 41))


def main() -> int:
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 5674
    username = os.environ.get("HYRXMQ_AMQP_USER", "admin")
    # The Docker qualification job uses this deliberately disposable test-only
    # credential. Local runs may override it without changing the harness.
    password = os.environ.get("HYRXMQ_AMQP_PASSWORD", "ci-test-only-credential")
    with socket.create_connection((host, port), timeout=5) as sock:
        sock.settimeout(8)
        handshake(sock, username, password)
        deadline = time.monotonic() + 7
        while time.monotonic() < deadline:
            try:
                data = sock.recv(4096)
            except socket.timeout:
                break
            if data == b"":
                print("AMQP_SILENT_PEER_HEARTBEAT_EXPIRY=PASS")
                return 0
            # Ignore server heartbeats; this client deliberately sends nothing.
        raise AssertionError("broker did not close the silent peer within the deadline")


if __name__ == "__main__":
    raise SystemExit(main())
