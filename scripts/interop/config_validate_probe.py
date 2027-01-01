#!/usr/bin/env python3
"""End-to-end acceptance for versioned HyrxMQ config validation."""

from __future__ import annotations

import os
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BINARY = Path(os.environ.get("HYRXMQ_BIN", ROOT / "build" / "hyrxmq-listen"))


def invoke(config_text: str, *, overrides: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    with tempfile.TemporaryDirectory(prefix="hyrxmq-config-") as temp:
        path = Path(temp) / "hyrxmq.conf"
        path.write_text(config_text, encoding="utf-8")
        env = os.environ.copy()
        for key in list(env):
            if key.startswith("HYRXMQ_"):
                env.pop(key, None)
        env.update(
            HYRXMQ_CONFIG_FILE=str(path),
            HYRXMQ_REQUIRE_EXPLICIT_AUTH="true",
            HYRXMQ_USERS="config-probe:ci-only-nonproduction-secret",
        )
        if overrides:
            env.update(overrides)
        return subprocess.run(
            [str(BINARY), "config", "validate"],
            cwd=ROOT,
            env=env,
            text=True,
            capture_output=True,
            timeout=15,
            check=False,
        )


def expect_rejected(label: str, config: str, *, overrides: dict[str, str] | None = None) -> None:
    result = invoke(config, overrides=overrides)
    if result.returncode == 0:
        raise AssertionError(f"{label}: invalid configuration was accepted")
    if "config-probe:ci-only-nonproduction-secret" in result.stdout + result.stderr:
        raise AssertionError(f"{label}: credential leaked in diagnostics")
    print(f"CONFIG_REJECTED={label}")


def main() -> int:
    valid = """# HyrxMQ versioned configuration
config_version = 1
listen_host = 127.0.0.1
port = 5678
max_connections = 64
frame_max = 4096
heartbeat_secs = 30
default_queue_capacity = 128
node_name = hyrxmq@config-probe
"""
    result = invoke(valid)
    if result.returncode != 0:
        raise AssertionError(
            f"valid config failed rc={result.returncode}; "
            f"stdout={result.stdout!r}; stderr={result.stderr!r}"
        )
    if "HYRXMQ_CONFIG_VALID=PASS" not in result.stdout:
        raise AssertionError(f"validation success marker missing: {result.stdout}")
    if "port=5678" not in result.stdout or "configured_users=1" not in result.stdout:
        raise AssertionError(f"effective config summary incorrect: {result.stdout}")
    if "ci-only-nonproduction-secret" in result.stdout + result.stderr:
        raise AssertionError("configuration validator leaked a credential")
    print("CONFIG_VERSIONED_FILE=PASS")

    overrides = {
        "HYRXMQ_PORT": "5679",
        "HYRXMQ_NODE_NAME": "hyrxmq@override",
        "HYRXMQ_MAX_CONNECTIONS": "32",
        "HYRXMQ_FRAME_MAX": "8192",
        "HYRXMQ_HEARTBEAT_SECS": "15",
        "HYRXMQ_DEFAULT_QUEUE_CAPACITY": "256",
        "HYRXMQ_MAX_MESSAGE_SIZE": "8192",
        "HYRXMQ_MAX_QUEUES": "12",
        "HYRXMQ_MAX_CHANNELS_PER_CONNECTION": "64",
        "HYRXMQ_MAX_EXCHANGES": "13",
        "HYRXMQ_IDLE_TIMEOUT_SECS": "120",
        "HYRXMQ_MAX_MEMORY_BYTES": "268435456",
        "HYRXMQ_MAX_UNACKED": "42",
        "HYRXMQ_MAX_AUTH_FAILURES_PER_MINUTE": "7",
    }
    override = invoke(valid, overrides=overrides)
    expected = (
        "port=5679",
        "node_name=hyrxmq@override",
        "max_connections=32",
        "frame_max=8192",
        "heartbeat_secs=15",
        "default_queue_capacity=256",
        "max_message_size=8192",
        "max_queues=12",
        "max_channels_per_connection=64",
        "max_exchanges=13",
        "idle_timeout_secs=120",
        "max_memory_bytes=268435456",
        "max_unacked=42",
        "max_auth_failures_per_minute=7",
    )
    if override.returncode != 0 or any(value not in override.stdout for value in expected):
        raise AssertionError(
            f"environment overrides not applied rc={override.returncode}; "
            f"stdout={override.stdout!r}; stderr={override.stderr!r}"
        )
    print("CONFIG_ENV_OVERRIDE_PRECEDENCE=PASS")

    expect_rejected("missing-version", "port = 5678\n")
    expect_rejected("unsupported-version", "config_version = 2\nport = 5678\n")
    expect_rejected("unknown-key", "config_version = 1\nmade_up = true\n")
    expect_rejected("port-range", "config_version = 1\nport = 70000\n")
    expect_rejected("frame-min-file", "config_version = 1\nframe_max = 4095\n")
    expect_rejected(
        "frame-min-environment",
        "config_version = 1\nframe_max = 8192\n",
        overrides={"HYRXMQ_FRAME_MAX": "4095"},
    )
    expect_rejected(
        "malformed-resource-override",
        "config_version = 1\n",
        overrides={"HYRXMQ_MAX_CONNECTIONS": "not-an-integer"},
    )
    expect_rejected(
        "storage-out-of-scope",
        "config_version = 1\nstorage_mode = file\n",
    )
    expect_rejected(
        "tls-unreadable-certificate",
        "config_version = 1\ntls_enabled = true\ntls_verify_peer = false\n"
        "tls_cert_path = /definitely/missing/hyrxmq-cert.pem\n"
        "tls_key_path = /definitely/missing/hyrxmq-key.pem\n",
    )
    expect_rejected(
        "wss-without-tls",
        "config_version = 1\nwss_listen = 5699\n",
    )
    expect_rejected(
        "unsupported-admin-http",
        "config_version = 1\nadmin_http_port = 8080\n",
    )
    print("HYRXMQ_CONFIG_VALIDATION_PROBE=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
