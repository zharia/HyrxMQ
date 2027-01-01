#!/usr/bin/env python3
"""Create the short-lived self-signed certificate fixture used by AMQPS tests."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
def main() -> int:
    if len(sys.argv) != 2:
        print(f"usage: {sys.argv[0]} OUTPUT_DIRECTORY", file=sys.stderr)
        return 2
    out = Path(sys.argv[1]).resolve()
    out.mkdir(parents=True, exist_ok=True)
    cert = out / "cert.pem"
    key = out / "key.pem"
    identity = out / "identity.p12"
    # One short-lived self-signed test identity with modern SAN and EKU
    # extensions. It acts as the explicit trust anchor and client identity in
    # this isolated CI fixture; production trust remains operator-controlled.
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-keyout", str(key), "-out", str(cert), "-days", "2",
            "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign",
            "-addext", "extendedKeyUsage=serverAuth,clientAuth",
        ],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        text=True,
    )
    os.chmod(cert, 0o600)
    os.chmod(key, 0o600)
    subprocess.run(
        [
            "openssl", "pkcs12", "-export", "-in", str(cert), "-inkey", str(key),
            "-out", str(identity), "-passout", "pass:hyrxmq-ci",
            "-name", "hyrxmq-mtls-client",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    os.chmod(identity, 0o600)
    print(f"TLS_CA={cert}")
    print(f"TLS_CERT={cert}")
    print(f"TLS_KEY={key}")
    print(f"TLS_PKCS12={identity}")
    print("TLS_FIXTURE=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
