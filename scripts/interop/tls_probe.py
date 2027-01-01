#!/usr/bin/env python3
"""Real-TLS acceptance gate for the HyrxMQ TCP tier.

This is the acceptance harness for the TCP-tier TLS feature. It drives a REAL
Python ssl client (not a fake socket) against the HyrxMQ listen binary started
with ``HYRXMQ_TLS_ENABLED=true`` on a port that is NOT RabbitMQ's 5672, and
prints a per-step PASS/FAIL table.

Why an external client: a real TLS handshake needs BOTH peers to make progress
concurrently. The in-process Mojo test harness is single-threaded, so a
blocking ``TlsStream.connect()`` deadlocks against a blocking ``SSL_accept``.
This probe runs the broker as a separate process — the same model the pika
interop harness uses — which is the stronger proof anyway (real binary, real
client, real wire).

Steps:
  1. broker starts with a self-signed cert/key and binds the TLS port
  2. a plaintext connect is REJECTED / cannot complete the AMQP handshake
     (the server expects a TLS ClientHello, and a raw AMQP header is not one)
  3. a TLS client completes the handshake (negotiated version >= 1.2)
  4. the TLS client sends the AMQP protocol header and receives the server's
     ``connection.start`` method frame THROUGH the encrypted channel
  5. the cert the server presented matches the one on disk

Run:
    python3 scripts/interop/tls_probe.py
Environment overrides: HYRXMQ_BIN, HYRXMQ_PORT (default 5698), HYRXMQ_HOST.

Exit 0 iff every decisive step PASSes.
"""
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
BIN = os.environ.get("HYRXMQ_BIN", os.path.join(ROOT, "build", "hyrxmq-listen"))
HOST = os.environ.get("HYRXMQ_HOST", "127.0.0.1")
PORT = int(os.environ.get("HYRXMQ_PORT", "5698"))

AMQP_HEADER = b"AMQP\x00\x00\x09\x01"

# A self-signed RSA cert/key (CN=localhost, 10-year validity). Generated with
# `openssl req -x509 -newkey rsa:2048 -days 3650 -nodes -subj /CN=localhost`.
CERT_PEM = """-----BEGIN CERTIFICATE-----
MIIDCTCCAfGgAwIBAgIUL5phhuOfJ8o/Lg1jWTIdGj7ECE8wDQYJKoZIhvcNAQEL
BQAwFDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTI2MDkxMTE2NDUyOVoXDTM2MDkw
ODE2NDUyOVowFDESMBAGA1UEAwwJbG9jYWxob3N0MIIBIjANBgkqhkiG9w0BAQEF
AAOCAQ8AMIIBCgKCAQEAuUjkp0UJHVA1T68TDcXS0Tjc79WkD4eeAdzc+tjlYG+Y
EXNqBMygsu5uMxF1czXWFPULXV5dIg2Tkizy3+HUwK7vTLDx14WqIO/LIa1Gp/9x
ewx5G/x3zAeZ/05PpY1Wp0vdPaqJTN+uDtdVOfr0NAolGuLbxTuj40zCol//yAif
aWj/MOhvr5D7XdGmxBlK+diM8fyVg8GyGnaCTr2JeArH9KiSqc6wsDgr5djjcriM
Me3L5dv+c+XR3dhEUTRl4a7HDpkOSEi9VIcvuwT+EHbkAjTejCNJLCuH5SAfB/Y6
J1G1e6u18e+/e6UeJQba8BKtL8WGroUh+4OsmhgcEQIDAQABo1MwUTAdBgNVHQ4E
FgQURsaINVftDX9ebA62jvGGWmO+GxwwHwYDVR0jBBgwFoAURsaINVftDX9ebA62
jvGGWmO+GxwwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAQEAK0IR
4FN03PkDubtrmUME8FyyYuvaOhl+eSkNGmaAt8wzln4FWe/BDORDjyuXlzvYPmiT
V8CVhE1M1xn867afwwoym5QWjkOE9iVqa0z3OZvI1VktEzAVkJonohK6R8vYkn74
djC0GskQOHo4WXL7HFYteBRXsFvNGtUEzH6KA5/ODJBbgu4Z8t/P4w1tdsJ145+M
PVR0/VGzvStlahLEfKour9OnHhjnGqqJWo4rcvxQXvQBaSrvkYzos7IToEqXPZom
jsmkY2XxVvYilzJgHj8It7OsUlDOlAoa2M4adExqdk0/cbOxAShBWT9C2wrkhbb6
6F52jMOEIVRSo6a4fQ==
-----END CERTIFICATE-----
"""

KEY_PEM = """-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQC5SOSnRQkdUDVP
rxMNxdLRONzv1aQPh54B3Nz62OVgb5gRc2oEzKCy7m4zEXVzNdYU9QtdXl0iDZOS
LPLf4dTAru9MsPHXhaog78shrUan/3F7DHkb/HfMB5n/Tk+ljVanS909qolM364O
11U5+vQ0CiUa4tvFO6PjTMKiX//ICJ9paP8w6G+vkPtd0abEGUr52Izx/JWDwbIa
doJOvYl4Csf0qJKpzrCwOCvl2ONyuIwx7cvl2/5z5dHd2ERRNGXhrscOmQ5ISL1U
hy+7BP4QduQCNN6MI0ksK4flIB8H9jonUbV7q7Xx7797pR4lBtrwEq0vxYauhSH7
g6yaGBwRAgMBAAECggEAUcJXm3P8JKI7FBFmMAKmF0qnO3GjdnLah2nlXQ+Oj/JO
QQ0TsFB3bN2HZSOEFzWfZRoITMgSAq/I+Yy6E468adYHpGjEHt1NiEEn+pFSh1lR
wwFrA61xU2fbTWxJ+vyWSzZPxyFUesaNMOFWK0KQtdHwM5/9aFf75pX9oNcJsENV
IlNyFO1FSM1CQIYrZuujKPXv/CSirQsZ/fcEOSO1Y0TjcDYaY5IjINllZ0OAw3lZ
713UuQrSpZVYATBMj0m0nXl0gpeXPAIu2H7JfFCVgtoba3nmh7zhOcY03QcXYr6g
4XsxRL+2HfHGuGBPtE2KpXs+09HL3yD25d6/ep8trQKBgQDpUyixb4hNc0OeJzTU
8wbW0qGdX/SReVO243yn1Uxoo6zrk72dJwDl+L4jGyJ+4K+KjnqgjzQULvDPeXGR
o06unfrFmCNBXRhgcP31Buoc3j40rfkbJlDt3n2jTQvQWI41cF9aQ6CjWBM+5mso
/y90iW8mr53yhdXj4N71nrbRmwKBgQDLSo3qzQotCORbhkMOzKnNDTktCkjTPaRn
rnkoJuvX2e6raB5phfxtsl1A1Ho2795g/4HT8xkV+DmuLOmFCBUTnDU7XYNxg2aV
pNIXxXtBntxBZ5u7KxU+uzI8+3k2EX+oS6fyLYtqJ0coa+CBGPEAV6lfwOLTWO5b
/a6JqegJwwKBgBjlf7UXMpMZFoD8q/2BBRzNEuOpBn6zVIRyV63M679Kn7vvYs8v
B0CCvz8duRuSvAhr1ZfmT+dLbvSkf8LLiyzEvKpy5mgmF+DKjb6kgzybVkXmvmrw
Nrh7Air3oKgVmu8G05XdG3nyfvM6QPr558VmmM6m9JKZR05ugzvwOI+7AoGBAK2n
xyku86Vati9Uto262MXXqOLHqUQBoSIMUWSyMr7VZGK5c1ky4loWhkBuAORS7QSw
3odeXyx8OVGG/gfsyoxQ4MwQassZsxTbkbhKsqpweLfKOKae++v1XsnnCzjbo8/w
qMtginooiUmHNWUyGBTxzTaFf32ItzyPrHveTt+fAoGBAOK/G9ro6yfPKGCutSa8
VtW+etysmBHTbPu4OhdsEaKeY5M+/6eTyBmVe7R24kPbM8z+mqIBOtA1jIK4VK2G
QFOFiOtcX8nXv4EqKyFZUMGCnprnsPFyqTtLhDMN/Rf03YoDBh6HRxX1I6V+loG1
p85lohtoyfvsYtEBf1yX60dR
-----END PRIVATE KEY-----
"""

STEPS = []


def record(name, ok, detail=""):
    STEPS.append((name, "PASS" if ok else "FAIL", detail))
    print("[%s] %s%s" % ("PASS" if ok else "FAIL", name,
                          ("  :: " + detail) if detail else ""))
    return ok


def table():
    print("\n================= REAL-TLS RESULT TABLE =================")
    print("%-52s  %-5s  %s" % ("STEP", "STATE", "DETAIL"))
    print("-" * 106)
    for name, st, detail in STEPS:
        print("%-52s  %-5s  %s" % (name, st, detail))
    print("-" * 106)
    fails = sum(1 for _n, st, _d in STEPS if st == "FAIL")
    print("TOTAL %d   PASS %d   FAIL %d" % (len(STEPS), len(STEPS) - fails, fails))
    return fails == 0


def has_structured_event(log_text, message, **expected_fields):
    """Match one compact structured JSON event without depending on prose."""
    import json
    for line in log_text.splitlines():
        if not line.startswith("{"):
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if record.get("message") != message:
            continue
        fields = record.get("fields") or {}
        if all(fields.get(key) == value for key, value in expected_fields.items()):
            return True
    return False


def _port_listening(port):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.2)
    try:
        return s.connect_ex((HOST, port)) == 0
    finally:
        s.close()


def start_broker(cert_path, key_path, verify_peer="false",
                 allow_self_signed="false", ca_path=""):
    log = tempfile.NamedTemporaryFile(prefix="hyrxmq-tls-", suffix=".log",
                                      delete=False)
    env = dict(os.environ)
    env["HYRXMQ_HOST"] = HOST
    env["HYRXMQ_PORT"] = str(PORT)
    env["HYRXMQ_TLS_ENABLED"] = "true"
    env["HYRXMQ_TLS_CERT"] = cert_path
    env["HYRXMQ_TLS_KEY"] = key_path
    env["HYRXMQ_TLS_VERIFY_PEER"] = verify_peer
    env["HYRXMQ_TLS_ALLOW_SELF_SIGNED"] = allow_self_signed
    if ca_path:
        env["HYRXMQ_TLS_CA_PATH"] = ca_path
    proc = subprocess.Popen([BIN], stdout=log, stderr=subprocess.STDOUT, env=env)
    # Wait for the structured listener.started event. Do NOT probe the port
    # with a bare TCP connect: on a TLS listener that connect triggers a
    # blocking SSL_accept on the single-threaded server and wedges it.
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            log.flush()
            with open(log.name) as fh:
                print("BROKER EXITED EARLY:\n" + fh.read())
            raise RuntimeError("broker exited early rc=%s" % proc.returncode)
        try:
            with open(log.name) as fh:
                text = fh.read()
            if has_structured_event(
                text, "listener.started", transport="tcp", port=PORT
            ):
                return proc, log.name
        except Exception:
            pass
        time.sleep(0.1)
    proc.terminate()
    raise RuntimeError("broker did not report listening on :%d" % PORT)


def stop_broker(proc):
    if proc is None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except Exception:
        proc.kill()


def read_frame(sock):
    """Read one AMQP frame: 7-byte header + payload. Returns (type, payload)."""
    hdr = b""
    while len(hdr) < 7:
        chunk = sock.recv(7 - len(hdr))
        if not chunk:
            return None, b""
        hdr += chunk
    ftype = hdr[0]
    size = int.from_bytes(hdr[3:7], "big")
    body = b""
    while len(body) < size:
        chunk = sock.recv(size - len(body))
        if not chunk:
            break
        body += chunk
    return ftype, body


def main():
    if not os.path.exists(BIN):
        print("BINARY MISSING: %s\nBuild with: pixi run mojo build -I src -I "
              "vendor/flare src/hyrxmq/main_listen.mojo -o build/hyrxmq-listen"
              % BIN)
        return 1

    print("HyrxMQ TCP TLS probe")
    print("  broker : %s:%d" % (HOST, PORT))
    print("  client : python ssl %s" % ssl.OPENSSL_VERSION)

    workdir = tempfile.mkdtemp(prefix="hyrxmq-tls-fixture-")
    cert_path = os.path.join(workdir, "cert.pem")
    key_path = os.path.join(workdir, "key.pem")
    with open(cert_path, "w") as fh:
        fh.write(CERT_PEM)
    with open(key_path, "w") as fh:
        fh.write(KEY_PEM)

    proc = None
    try:
        try:
            proc, logpath = start_broker(cert_path, key_path)
            record("broker starts with TLS enabled", True,
                   "bound :%d" % PORT)
        except Exception as e:
            record("broker starts with TLS enabled", False, str(e))
            return 1

        # 3. TLS handshake completes.
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE  # self-signed fixture
        try:
            tls = ctx.wrap_socket(socket.create_connection((HOST, PORT),
                                                           timeout=6),
                                  server_hostname="localhost")
            ver = tls.version()
            record("TLS handshake completes",
                   ver in ("TLSv1.2", "TLSv1.3"),
                   "negotiated %s / %s" % (ver, tls.cipher()[0]))
        except Exception as e:
            record("TLS handshake completes", False, "%s: %s" % (type(e).__name__, e))
            return 1

        # 4. AMQP protocol header through the encrypted channel -> start.
        #    AMQP 0-9-1 does not echo the protocol header: connection.start
        #    must be the first server bytes after the client preamble.
        try:
            tls.sendall(AMQP_HEADER)
            tls.settimeout(5)
            ftype, payload = read_frame(tls)
            ok = (
                ftype == 1
                and len(payload) >= 4
                and payload[0:4] == b"\x00\x0a\x00\x0a"
            )
            record("AMQP connection.start over TLS", ok,
                   "frame_type=%s payload[:8]=%r" % (ftype, payload[:8]))
        except Exception as e:
            record("AMQP connection.start over TLS", False,
                   "%s: %s" % (type(e).__name__, e))
            return 1
        finally:
            try:
                tls.close()
            except Exception:
                pass

        # 5. cert on disk matches what the server presented.
        try:
            server_cert = ctx.wrap_socket(
                socket.create_connection((HOST, PORT), timeout=6),
                server_hostname="localhost").getpeercert(binary_form=True)
            with open(cert_path, "rb") as fh:
                disk_pem = fh.read()
            disk_der = ssl.PEM_cert_to_DER_cert(disk_pem.decode())
            record("server cert matches on-disk fixture",
                   server_cert == disk_der,
                   "%d bytes presented" % len(server_cert))
        except Exception as e:
            record("server cert matches on-disk fixture", False, str(e))

        # The basic TLS probe deliberately disables mTLS: this case verifies
        # ordinary server-authenticated TLS without requiring a client cert.
        # 5. plaintext connect cannot complete the AMQP handshake: the server
        #    treats the raw header as a TLS ClientHello and the handshake
        #    fails. Run LAST: on the single-threaded server a wedged plaintext
        #    handshake consumes the accept slot.
        try:
            raw = socket.create_connection((HOST, PORT), timeout=4)
            raw.sendall(AMQP_HEADER)
            raw.settimeout(3)
            got = b""
            try:
                got = raw.recv(64)
            except socket.timeout:
                got = b""
            looks_like_amqp_start = len(got) >= 8 and got[0] == 1 and got[7] == 10
            record("plaintext connect does NOT get AMQP start",
                   not looks_like_amqp_start,
                   "recv %d bytes %r" % (len(got), got[:16]))
            raw.close()
        except Exception as e:
            record("plaintext connect does NOT get AMQP start", True,
                   "refused/failed as expected: %s" % e)

        if any(state == "FAIL" for _name, state, _detail in STEPS):
            table()
            return 1

        # Qualify native OpenSSL mTLS. The server certificate is deliberately
        # used as an explicit trust anchor for this self-signed fixture.
        # Missing client credentials must fail; the explicitly trusted
        # certificate/key pair must complete the TLS + AMQP exchange.
        stop_broker(proc)
        proc = None
        try:
            proc, mtls_log = start_broker(
                cert_path, key_path, verify_peer="true",
                allow_self_signed="true"
            )
            record("mTLS broker starts with explicit self-signed trust", True)
        except Exception as e:
            record("mTLS broker starts with explicit self-signed trust", False, str(e))
            return 1

        no_cert_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        no_cert_ctx.check_hostname = False
        no_cert_ctx.verify_mode = ssl.CERT_NONE
        no_cert_sock = None
        try:
            no_cert_sock = no_cert_ctx.wrap_socket(
                socket.create_connection((HOST, PORT), timeout=6),
                server_hostname="localhost"
            )
            no_cert_sock.settimeout(5)
            # TLS 1.3 clients can return from wrap_socket before the server
            # has processed the client's Finished and rejected an empty cert.
            # Prove rejection at the application boundary, not at wrap_socket.
            no_cert_sock.sendall(AMQP_HEADER)
            ftype, payload = read_frame(no_cert_sock)
            rejected = not (
                ftype == 1 and len(payload) >= 4
                and payload[0:4] == b"\x00\x0a\x00\x0a"
            )
            record("mTLS rejects a client without a certificate", rejected,
                   "no AMQP connection.start received" if rejected else
                   "server accepted unauthenticated client")
        except (ssl.SSLError, OSError, socket.timeout) as e:
            record("mTLS rejects a client without a certificate", True, str(e))
        except Exception as e:
            record("mTLS rejects a client without a certificate", False,
                   "%s: %s" % (type(e).__name__, e))
        finally:
            if no_cert_sock is not None:
                no_cert_sock.close()

        # A distinct self-signed client certificate is not trusted merely
        # because the broker allows its own explicitly configured certificate.
        bad_cert = os.path.join(workdir, "untrusted-client.pem")
        bad_key = os.path.join(workdir, "untrusted-client-key.pem")
        try:
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", bad_key, "-out", bad_cert, "-days", "1",
                 "-subj", "/CN=untrusted-client"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
            )
            bad_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            bad_ctx.check_hostname = False
            bad_ctx.verify_mode = ssl.CERT_NONE
            bad_ctx.load_cert_chain(bad_cert, bad_key)
            bad_sock = None
            try:
                bad_sock = bad_ctx.wrap_socket(
                    socket.create_connection((HOST, PORT), timeout=6),
                    server_hostname="localhost"
                )
                bad_sock.settimeout(5)
                bad_sock.sendall(AMQP_HEADER)
                ftype, payload = read_frame(bad_sock)
                rejected = not (
                    ftype == 1 and len(payload) >= 4
                    and payload[0:4] == b"\x00\x0a\x00\x0a"
                )
                record("mTLS rejects an untrusted self-signed client certificate",
                       rejected, "no AMQP connection.start received" if rejected
                       else "server accepted an untrusted client")
            except (ssl.SSLError, OSError, socket.timeout) as e:
                record("mTLS rejects an untrusted self-signed client certificate",
                       True, str(e))
            finally:
                if bad_sock is not None:
                    bad_sock.close()
        except Exception as e:
            record("mTLS rejects an untrusted self-signed client certificate",
                   False, "%s: %s" % (type(e).__name__, e))

        # A correctly chained but expired client leaf must still fail
        # OpenSSL certificate-time verification. The long-lived server
        # fixture acts as the CA; only the generated client leaf is expired.
        expired_client_csr = os.path.join(workdir, "expired-client.csr")
        expired_client_cert = os.path.join(workdir, "expired-client.pem")
        expired_client_key = os.path.join(workdir, "expired-client-key.pem")
        ca_config = os.path.join(workdir, "expired-client-ca.cnf")
        ca_index = os.path.join(workdir, "expired-client-ca-index.txt")
        ca_serial = os.path.join(workdir, "expired-client-ca-serial")
        ca_newcerts = os.path.join(workdir, "expired-client-ca-newcerts")
        os.makedirs(ca_newcerts, exist_ok=True)
        with open(ca_index, "w"):
            pass
        with open(ca_serial, "w") as serial_file:
            serial_file.write("1000" + chr(10))
        with open(ca_config, "w") as config:
            config.write(
                chr(10).join([
                    "[ca]",
                    "default_ca = CA_default",
                    "[CA_default]",
                    "dir = " + workdir,
                    "database = " + ca_index,
                    "new_certs_dir = " + ca_newcerts,
                    "certificate = " + cert_path,
                    "private_key = " + key_path,
                    "serial = " + ca_serial,
                    "default_md = sha256",
                    "default_days = 365",
                    "policy = policy_any",
                    "unique_subject = no",
                    "copy_extensions = copy",
                    "[policy_any]",
                    "commonName = supplied",
                    "[client_ext]",
                    "basicConstraints=critical,CA:FALSE",
                    "keyUsage=critical,digitalSignature,keyEncipherment",
                    "extendedKeyUsage=clientAuth",
                ]) + chr(10)
            )
        try:
            subprocess.run(
                ["openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", expired_client_key, "-out", expired_client_csr,
                 "-subj", "/CN=expired-client"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            subprocess.run(
                ["openssl", "ca", "-batch", "-notext", "-config", ca_config,
                 "-in", expired_client_csr, "-out", expired_client_cert,
                 "-startdate", "20200101000000Z", "-enddate", "20200102000000Z",
                 "-extensions", "client_ext"],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            expired_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            expired_ctx.check_hostname = False
            expired_ctx.verify_mode = ssl.CERT_NONE
            expired_ctx.load_cert_chain(expired_client_cert, expired_client_key)
            expired_sock = None
            try:
                expired_sock = expired_ctx.wrap_socket(
                    socket.create_connection((HOST, PORT), timeout=6),
                    server_hostname="localhost",
                )
                expired_sock.settimeout(5)
                expired_sock.sendall(AMQP_HEADER)
                ftype, payload = read_frame(expired_sock)
                rejected = not (
                    ftype == 1 and len(payload) >= 4
                    and payload[0:4] == b"\x00\x0a\x00\x0a"
                )
                detail = "no AMQP connection.start received" if rejected else "server accepted expired client certificate"
            except ssl.SSLError as exc:
                detail = str(exc)
                rejected = "certificate expired" in detail.lower() or "certificate has expired" in detail.lower()
            except (OSError, socket.timeout) as exc:
                rejected = False
                detail = "transport failure does not prove certificate-time rejection: " + str(exc)
            finally:
                if expired_sock is not None:
                    expired_sock.close()
            record("mTLS rejects an expired but correctly chained client certificate",
                   rejected, detail)
        except Exception as exc:
            record("mTLS rejects an expired but correctly chained client certificate",
                   False, "%s: %s" % (type(exc).__name__, exc))

        client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        client_ctx.check_hostname = False
        client_ctx.verify_mode = ssl.CERT_NONE
        client_ctx.load_cert_chain(cert_path, key_path)
        try:
            tls = client_ctx.wrap_socket(
                socket.create_connection((HOST, PORT), timeout=6),
                server_hostname="localhost"
            )
            tls.settimeout(5)
            tls.sendall(AMQP_HEADER)
            ftype, payload = read_frame(tls)
            ok = (
                tls.version() in ("TLSv1.2", "TLSv1.3")
                and ftype == 1
                and len(payload) >= 4
                and payload[0:4] == b"\x00\x0a\x00\x0a"
            )
            record("mTLS accepts the explicitly trusted client certificate",
                   ok, "version=%s frame_type=%s" %
                   (tls.version(), ftype))
            tls.close()
        except Exception as e:
            record("mTLS accepts the explicitly trusted client certificate",
                   False, "%s: %s" % (type(e).__name__, e))

        return 0 if table() else 1
    finally:
        stop_broker(proc)


if __name__ == "__main__":
    sys.exit(main())
