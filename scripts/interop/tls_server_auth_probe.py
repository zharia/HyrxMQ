#!/usr/bin/env python3
"""Verify broker certificate authentication for HyrxMQ's AMQPS listener.

The existing tls_probe.py proves encrypted AMQP and server-side mTLS policy,
but deliberately uses CERT_NONE for its client. This companion probe exercises
normal client-side PKI verification: trusted certificate succeeds, wrong
hostname fails, and an unrelated trust anchor fails.

Run from the repository root:
    pixi run python scripts/interop/tls_server_auth_probe.py
"""
import os
import socket
import ssl
import subprocess
import tempfile

from tls_probe import (
    BIN, HOST, PORT, CERT_PEM, KEY_PEM,
    AMQP_HEADER, start_broker, stop_broker, record, table,
)


def read_frame(sock):
    header = b""
    while len(header) < 7:
        chunk = sock.recv(7 - len(header))
        if not chunk:
            return None, b""
        header += chunk
    size = int.from_bytes(header[3:7], "big")
    payload = b""
    while len(payload) < size:
        chunk = sock.recv(size - len(payload))
        if not chunk:
            return None, payload
        payload += chunk
    return header[0], payload


def amqp_start(sock):
    sock.sendall(AMQP_HEADER)
    frame_type, payload = read_frame(sock)
    return frame_type == 1 and len(payload) >= 4 and payload[:4] == b"\x00\x0a\x00\x0a"


def main():
    if not os.path.exists(BIN):
        raise SystemExit("BINARY MISSING: build with pixi run hyrxmq-listen")

    workdir = tempfile.mkdtemp(prefix="hyrxmq-server-auth-")
    cert_path = os.path.join(workdir, "server.pem")
    key_path = os.path.join(workdir, "server-key.pem")
    unrelated_ca = os.path.join(workdir, "unrelated-ca.pem")
    unrelated_key = os.path.join(workdir, "unrelated-ca-key.pem")
    with open(cert_path, "w") as fh:
        fh.write(CERT_PEM)
    with open(key_path, "w") as fh:
        fh.write(KEY_PEM)

    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
         "-keyout", unrelated_key, "-out", unrelated_ca, "-days", "2",
         "-subj", "/CN=unrelated-test-ca"],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )

    proc = None
    try:
        proc, _ = start_broker(cert_path, key_path, verify_peer="false")
        record("AMQPS broker starts", True, "listener ready")

        trusted = ssl.create_default_context(cafile=cert_path)
        trusted.check_hostname = True
        try:
            with trusted.wrap_socket(
                socket.create_connection((HOST, PORT), timeout=6),
                server_hostname="localhost",
            ) as tls:
                tls.settimeout(5)
                ok = tls.version() in ("TLSv1.2", "TLSv1.3") and amqp_start(tls)
                record("trusted CA + matching hostname completes AMQP",
                       ok, "version=%s" % tls.version())
        except Exception as exc:
            record("trusted CA + matching hostname completes AMQP", False,
                   "%s: %s" % (type(exc).__name__, exc))

        wrong_host = ssl.create_default_context(cafile=cert_path)
        wrong_host.check_hostname = True
        rejected = False
        try:
            with wrong_host.wrap_socket(
                socket.create_connection((HOST, PORT), timeout=6),
                server_hostname="not-localhost.invalid",
            ) as tls:
                tls.settimeout(3)
                rejected = not amqp_start(tls)
        except ssl.SSLCertVerificationError as exc:
            rejected = True
            detail = str(exc)
        except (ssl.SSLError, OSError, TimeoutError) as exc:
            rejected = True
            detail = str(exc)
        else:
            detail = "connection completed without hostname rejection"
        record("hostname mismatch is rejected", rejected, detail)

        untrusted = ssl.create_default_context(cafile=unrelated_ca)
        untrusted.check_hostname = False
        rejected = False
        try:
            with untrusted.wrap_socket(
                socket.create_connection((HOST, PORT), timeout=6),
                server_hostname="localhost",
            ) as tls:
                tls.settimeout(3)
                rejected = not amqp_start(tls)
        except (ssl.SSLCertVerificationError, ssl.SSLError, OSError, TimeoutError) as exc:
            rejected = True
            detail = str(exc)
        else:
            detail = "connection completed with unrelated trust anchor"
        record("untrusted issuer is rejected", rejected, detail)

        # OpenSSL must reject an expired server leaf even when it is
        # signed by the trusted CA and has the expected hostname. Generate
        # explicit historical validity dates with openssl ca; openssl req's
        # -days option rejects negative values on current OpenSSL releases.
        expired_cert = os.path.join(workdir, "expired-server.pem")
        expired_key = os.path.join(workdir, "expired-server-key.pem")
        expired_csr = os.path.join(workdir, "expired-server.csr")
        ca_cert = os.path.join(workdir, "expired-server-ca.pem")
        ca_key = os.path.join(workdir, "expired-server-ca-key.pem")
        ca_config = os.path.join(workdir, "expired-server-ca.cnf")
        ca_index = os.path.join(workdir, "expired-server-ca-index.txt")
        ca_serial = os.path.join(workdir, "expired-server-ca-serial")
        ca_newcerts = os.path.join(workdir, "expired-server-ca-newcerts")
        try:
            os.makedirs(ca_newcerts, exist_ok=True)
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", ca_key, "-out", ca_cert, "-days", "3650",
                 "-subj", "/CN=expired-server-test-ca",
                 "-addext", "basicConstraints=critical,CA:TRUE",
                 "-addext", "keyUsage=critical,keyCertSign,cRLSign,digitalSignature"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            with open(ca_index, "w"):
                pass
            with open(ca_serial, "w") as serial_file:
                serial_file.write("2000" + chr(10))
            with open(ca_config, "w") as config:
                config.write(
                    chr(10).join([
                        "[ca]",
                        "default_ca = CA_default",
                        "[CA_default]",
                        "dir = " + workdir,
                        "database = " + ca_index,
                        "new_certs_dir = " + ca_newcerts,
                        "certificate = " + ca_cert,
                        "private_key = " + ca_key,
                        "serial = " + ca_serial,
                        "default_md = sha256",
                        "default_days = 365",
                        "policy = policy_any",
                        "unique_subject = no",
                        "copy_extensions = copy",
                        "[policy_any]",
                        "commonName = supplied",
                        "[server_ext]",
                        "basicConstraints=critical,CA:FALSE",
                        "keyUsage=critical,digitalSignature,keyEncipherment",
                        "extendedKeyUsage=serverAuth",
                        "subjectAltName=DNS:localhost",
                    ]) + chr(10)
                )
            subprocess.run(
                ["openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", expired_key, "-out", expired_csr,
                 "-subj", "/CN=localhost",
                 "-addext", "subjectAltName=DNS:localhost"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            subprocess.run(
                ["openssl", "ca", "-batch", "-notext", "-config", ca_config,
                 "-in", expired_csr, "-out", expired_cert,
                 "-startdate", "20200101000000Z", "-enddate", "20200102000000Z",
                 "-extensions", "server_ext"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            stop_broker(proc)
            proc = None
            proc, _ = start_broker(expired_cert, expired_key, verify_peer="false")
            expired_client = ssl.create_default_context(cafile=ca_cert)
            expired_client.check_hostname = True
            rejected = False
            detail = "connection completed without certificate-time rejection"
            try:
                with expired_client.wrap_socket(
                    socket.create_connection((HOST, PORT), timeout=6),
                    server_hostname="localhost",
                ) as tls:
                    tls.settimeout(3)
                    rejected = not amqp_start(tls)
            except ssl.SSLCertVerificationError as exc:
                detail = str(exc)
                rejected = exc.verify_code == 10 or "expired" in exc.verify_message.lower()
            except (ssl.SSLError, OSError, TimeoutError) as exc:
                detail = str(exc)
                rejected = "expired" in detail.lower()
            record("expired server certificate is rejected", rejected, detail)
        except Exception as exc:
            record("expired server certificate is rejected", False,
                   "%s: %s" % (type(exc).__name__, exc))

        return 0 if table() else 1
    finally:
        stop_broker(proc)


if __name__ == "__main__":
    raise SystemExit(main())
