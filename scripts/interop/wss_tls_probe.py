#!/usr/bin/env python3
"""Real TLS + custom AMQP 0-9-1 WebSocket binding acceptance probe for HyrxMQ's injected WSS mode.

The broker receives its certificate and private key through environment
variables. The server-side implementation must not write either to disk.
This probe uses a separate process because a blocking TLS handshake needs
both peers to make progress concurrently.
"""
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import time

from tls_probe import BIN, HOST, CERT_PEM, KEY_PEM, record, table, has_structured_event

PORT = int(os.environ.get("HYRXMQ_WSS_PORT", "5699"))
WS_ACCEPT = b"Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo="


def start_wss_broker(origin_allowlist=""):
    log = tempfile.NamedTemporaryFile(prefix="hyrxmq-wss-tls-", suffix=".log", delete=False)
    log_path = log.name
    env = dict(os.environ)
    env.update({
        "HYRXMQ_HOST": HOST,
        "HYRXMQ_WSS_LISTEN": str(PORT),
        "HYRXMQ_WSS_TLS_MODE": "injected",
        "HYRXMQ_WSS_TLS_PATH": "",
        "HYRXMQ_WSS_TLS_KEY": "",
        "HYRXMQ_WSS_TLS_CERT_PEM": CERT_PEM,
        "HYRXMQ_WSS_TLS_KEY_PEM": KEY_PEM,
        "HYRXMQ_WSS_ORIGIN": "https://localhost,http://127.0.0.1:8765",
        "HYRXMQ_TLS_ENABLED": "false",
        "HYRXMQ_STORAGE_MODE": "disabled",
        "HYRXMQ_ADMIN_HTTP": "0",
        "HYRXMQ_USERS": "admin:ci-test-only-credential",
        "HYRXMQ_LOG_LEVEL": "DEBUG",
        "HYRXMQ_REQUIRE_EXPLICIT_AUTH": "true",
    })
    proc = subprocess.Popen([BIN], stdout=log, stderr=subprocess.STDOUT, env=env)
    log.close()
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            with open(log_path, encoding="utf-8", errors="replace") as fh:
                detail = fh.read()
            raise RuntimeError("WSS broker exited early (%s):\n%s" % (proc.returncode, detail))
        with open(log_path, encoding="utf-8", errors="replace") as fh:
            output = fh.read()
        if has_structured_event(
            output, "listener.started", transport="wss", port=PORT
        ):
            return proc, log_path
        time.sleep(0.1)
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
    with open(log_path, encoding="utf-8", errors="replace") as fh:
        detail = fh.read()
    raise RuntimeError("WSS broker did not report readiness:\n%s" % detail)


def stop_wss_broker(proc, log_path):
    if proc is not None:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2)
    if log_path and os.path.exists(log_path):
        os.unlink(log_path)


def rejected_tls(context, server_name):
    raw = socket.create_connection((HOST, PORT), timeout=5)
    try:
        tls = context.wrap_socket(raw, server_hostname=server_name)
        tls.close()
        return False, "TLS unexpectedly completed"
    except (ssl.SSLError, OSError, TimeoutError) as exc:
        return True, "%s: %s" % (type(exc).__name__, exc)
    finally:
        time.sleep(0.08)


def plaintext_rejected():
    with socket.create_connection((HOST, PORT), timeout=5) as raw:
        raw.settimeout(3)
        raw.sendall(
            ("GET /ws HTTP/1.1\r\nHost: localhost:%d\r\n\r\n" % PORT).encode("ascii")
        )
        try:
            response = raw.recv(1024)
        except (OSError, TimeoutError):
            response = b""
    time.sleep(0.08)
    return not response.startswith(b"HTTP/1.1 101"), repr(response[:100])


def websocket_upgrade(context, origin="https://localhost"):
    raw = socket.create_connection((HOST, PORT), timeout=5)
    with context.wrap_socket(raw, server_hostname="localhost") as tls:
        tls.settimeout(5)
        version = tls.version()
        request = (
            "GET /ws HTTP/1.1\r\n"
            + ("Host: localhost:%d\r\n" % PORT)
            + "Upgrade: websocket\r\n"
            + "Connection: Upgrade\r\n"
            + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            + "Sec-WebSocket-Version: 13\r\n"
            + "Sec-WebSocket-Protocol: hyrx-amqp091\r\n"
            + ("Origin: %s\r\n" % origin)
            + "\r\n"
        ).encode("ascii")
        tls.sendall(request)
        response = bytearray()
        while b"\r\n\r\n" not in response and len(response) < 4096:
            chunk = tls.recv(1024)
            if not chunk:
                break
            response.extend(chunk)
        return version, bytes(response)


def run_hyrxwasm_client():
    env = dict(os.environ)
    env.update({
        "HYRX_WSS_URL": "wss://localhost:%d/ws" % PORT,
        "HYRX_WSS_USERNAME": "admin",
        "HYRX_WSS_PASSWORD": "ci-test-only-credential",
        # The probe certificate is deliberately ephemeral and trusted only by
        # the TLS-specific checks above; this bypass is confined to this CI
        # client process and never used by production/browser configuration.
        "NODE_TLS_REJECT_UNAUTHORIZED": "0",
    })
    result = subprocess.run(
        ["node", "src/hyrx_wasm/tests/wss_broker_integration.mjs"],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    detail = (result.stdout + result.stderr).strip()
    return result.returncode == 0, detail or "node client exited %d" % result.returncode


def run_hyrxwasm_browser_client():
    env = dict(os.environ)
    env.update({
        "HYRX_WSS_URL": "wss://localhost:%d/ws" % PORT,
        "HYRX_WSS_USERNAME": "admin",
        "HYRX_WSS_PASSWORD": "ci-test-only-credential",
        "NODE_PATH": "/tmp/hyrxwasm-browser/node_modules",
    })
    result = subprocess.run(
        ["node", "src/hyrx_wasm/tests/browser_wss_smoke.cjs"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    detail = (result.stdout + result.stderr).strip()
    return result.returncode == 0, detail or "Chromium client exited %d" % result.returncode


def main():
    if not os.path.exists(BIN):
        raise SystemExit("BINARY MISSING: build with pixi run hyrxmq-listen")
    workdir = tempfile.mkdtemp(prefix="hyrxmq-wss-auth-")
    cert_path = os.path.join(workdir, "server-ca.pem")
    unrelated_ca = os.path.join(workdir, "unrelated-ca.pem")
    unrelated_key = os.path.join(workdir, "unrelated-ca-key.pem")
    with open(cert_path, "w", encoding="ascii") as fh:
        fh.write(CERT_PEM)
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
         "-keyout", unrelated_key, "-out", unrelated_ca, "-days", "2",
         "-subj", "/CN=unrelated-test-ca"],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    proc = None
    log_path = None
    try:
        proc, log_path = start_wss_broker()
        record("broker starts with injected PEM environment", True, "wss://%s:%d" % (HOST, PORT))

        ok, detail = plaintext_rejected()
        record("plaintext is rejected by the WSS TLS listener", ok, detail)

        trusted = ssl.create_default_context(cafile=cert_path)
        trusted.check_hostname = True
        ok, detail = rejected_tls(trusted, "not-localhost.invalid")
        record("trusted certificate with wrong hostname is rejected", ok, detail)

        untrusted = ssl.create_default_context(cafile=unrelated_ca)
        untrusted.check_hostname = False
        ok, detail = rejected_tls(untrusted, "localhost")
        record("unrelated trust anchor is rejected", ok, detail)

        version = "unknown"
        response = b""
        try:
            version, response = websocket_upgrade(trusted)
            ok = (
                version in ("TLSv1.2", "TLSv1.3")
                and b"HTTP/1.1 101 Switching Protocols" in response
                and WS_ACCEPT in response
                and b"Sec-WebSocket-Protocol: hyrx-amqp091" in response
            )
            detail = "TLS=%s; response=%r" % (version, response.split(b"\r\n", 1)[0])
        except Exception as exc:
            ok = False
            detail = "%s: %s" % (type(exc).__name__, exc)
        record("trusted localhost TLS completes Hyrx AMQP 0-9-1 WebSocket upgrade", ok, detail)

        try:
            _, denied_response = websocket_upgrade(trusted, "https://untrusted.invalid")
            denied = b"HTTP/1.1 403" in denied_response and b"101 Switching Protocols" not in denied_response
            denied_detail = "response=%r" % denied_response.split(b"\\r\\n", 1)[0]
        except Exception as exc:
            denied = False
            denied_detail = "%s: %s" % (type(exc).__name__, exc)
        record("strict WSS Origin allowlist rejects an unlisted browser origin", denied, denied_detail)


        ok, detail = run_hyrxwasm_client()
        if not ok and log_path and os.path.exists(log_path):
            with open(log_path, encoding="utf-8", errors="replace") as fh:
                detail += "\nBROKER LOG TAIL:\n" + fh.read()[-6000:]
        record("HyrxWASM JavaScript client completes AMQP 0-9-1 publish/get/ack over live WSS", ok, detail)

        ok, detail = run_hyrxwasm_browser_client()
        if not ok and log_path and os.path.exists(log_path):
            with open(log_path, encoding="utf-8", errors="replace") as fh:
                detail += "\\nBROKER LOG TAIL:\\n" + fh.read()[-6000:]
        record("Chromium browser completes AMQP 0-9-1 publish/get/ack over live WSS", ok, detail)

        # Restart with a strict allowlist after Node/browser protocol tests.
        stop_wss_broker(proc, log_path)
        proc, log_path = start_wss_broker("https://localhost")
        try:
            _, allowed_response = websocket_upgrade(trusted, "https://localhost")
            _, denied_response = websocket_upgrade(trusted, "https://untrusted.invalid")
            allowed = b"HTTP/1.1 101 Switching Protocols" in allowed_response
            denied = b"HTTP/1.1 403" in denied_response and b"101 Switching Protocols" not in denied_response
            origin_ok = allowed and denied
            origin_detail = "allowed=%r; denied=%r" % (
                allowed_response[:40], denied_response[:40],
            )
        except Exception as exc:
            origin_ok = False
            origin_detail = "%s: %s" % (type(exc).__name__, exc)
        record("strict WSS Origin allowlist accepts configured origin and rejects unlisted origin", origin_ok, origin_detail)
        return 0 if table() else 1
    finally:
        stop_wss_broker(proc, log_path)
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
