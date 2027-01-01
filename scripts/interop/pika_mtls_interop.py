#!/usr/bin/env python3
"""Exercise the real Pika client over verified server TLS and required mTLS."""

from __future__ import annotations

import os
import ssl
import sys
import uuid
from pathlib import Path

import pika

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from tls_probe import start_broker, stop_broker  # noqa: E402


def main() -> int:
    host = os.environ.get("HYRX_HOST", "127.0.0.1")
    port = int(os.environ.get("HYRX_PORT", "5698"))
    user = os.environ.get("HYRX_USER", "admin")
    password = os.environ.get("HYRX_PASS", "password")
    cert = os.environ["HYRX_TLS_CERT"]
    key = os.environ["HYRX_TLS_KEY"]
    ca = os.environ["HYRX_TLS_CA"]

    proc = None
    try:
        proc, _ = start_broker(
            cert, key, verify_peer="true", allow_self_signed="true"
        )
        context = ssl.create_default_context(cafile=ca)
        context.load_cert_chain(cert, key)
        options = pika.SSLOptions(context, server_hostname="localhost")
        params = pika.ConnectionParameters(
            host=host,
            port=port,
            virtual_host="/",
            credentials=pika.PlainCredentials(user, password),
            heartbeat=2,
            connection_attempts=1,
            socket_timeout=8,
            blocked_connection_timeout=8,
            ssl_options=options,
        )
        connection = pika.BlockingConnection(params)
        try:
            channel = connection.channel()
            tag = uuid.uuid4().hex
            exchange = "pika-mtls-" + tag
            queue = "pika-mtls-q-" + tag
            routing_key = "pika.mtls"
            channel.exchange_declare(exchange=exchange, exchange_type="direct",
                                     durable=False, auto_delete=True)
            channel.queue_declare(queue=queue, exclusive=True, auto_delete=True)
            channel.queue_bind(queue=queue, exchange=exchange, routing_key=routing_key)
            channel.confirm_delivery()
            expected = [f"pika-mtls-{i}".encode("ascii") for i in range(5)]
            for body in expected:
                channel.basic_publish(exchange=exchange, routing_key=routing_key,
                                      body=body, mandatory=True)
            received = []
            for _ in expected:
                method, _properties, body = channel.basic_get(queue=queue, auto_ack=False)
                if method is None:
                    raise AssertionError("mTLS queue unexpectedly empty")
                received.append(body)
                channel.basic_ack(method.delivery_tag)
            if received != expected:
                raise AssertionError(f"mTLS body mismatch: {received!r}")
            print("PIKA_MTLS=PASS")
            print("tls_server_certificate_validation=PASS")
            print("mutual_tls_client_certificate=PASS")
            print("amqp_publish_confirm_get_ack=PASS")
        finally:
            connection.close()
        return 0
    finally:
        stop_broker(proc)


if __name__ == "__main__":
    raise SystemExit(main())
