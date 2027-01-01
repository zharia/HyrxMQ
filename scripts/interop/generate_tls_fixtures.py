#!/usr/bin/env python3
"""Create the short-lived self-signed certificate fixture used by AMQPS tests."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from tls_probe import CERT_PEM, KEY_PEM  # noqa: E402


def main() -> int:
    if len(sys.argv) != 2:
        print(f"usage: {sys.argv[0]} OUTPUT_DIRECTORY", file=sys.stderr)
        return 2
    out = Path(sys.argv[1]).resolve()
    out.mkdir(parents=True, exist_ok=True)
    cert = out / "cert.pem"
    key = out / "key.pem"
    identity = out / "identity.p12"
    cert.write_text(CERT_PEM, encoding="ascii")
    key.write_text(KEY_PEM, encoding="ascii")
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
