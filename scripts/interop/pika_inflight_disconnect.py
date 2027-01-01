#!/usr/bin/env python3
"""Verify an unacknowledged delivery is requeued after an abrupt Pika socket loss."""

from __future__ import annotations

import os
import time
import uuid

import pika


HOST = os.environ.get("RABBIT_HOST", "127.0.0.1")
PORT = int(os.environ.get("RABBIT_PORT", "5702"))
USER = os.environ.get("RABBIT_USER", "admin")
PASSWORD = os.environ.get("RABBIT_PASS", "")


def connect() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        virtual_host="/",
        credentials=pika.PlainCredentials(USER, PASSWORD),
        heartbeat=2,
        connection_attempts=1,
        socket_timeout=6,
        blocked_connection_timeout=6,
    ))


def main() -> int:
    queue = "hyrx.pika.inflight." + uuid.uuid4().hex
    body = b"pika-inflight-unacked-redelivery"
    first = connect()
    first_channel = first.channel()
    first_channel.queue_declare(queue=queue, durable=False, exclusive=False,
                                auto_delete=False)
    delivered = []

    def on_delivery(channel, method, properties, message_body):
        delivered.append((method, message_body))
        # Deliberately no acknowledgement.

    first_channel.basic_consume(queue=queue, on_message_callback=on_delivery,
                                auto_ack=False)
    first_channel.basic_publish("", queue, body)
    deadline = time.monotonic() + 8
    while not delivered and time.monotonic() < deadline:
        first.process_data_events(time_limit=0.2)
    if not delivered:
        raise AssertionError("first connection never received the unacknowledged delivery")
    if delivered[0][1] != body:
        raise AssertionError("first delivery body mismatch")

    # Pika's transport abort bypasses AMQP connection.close: the broker sees
    # a dropped socket while the delivery remains unacknowledged.
    transport = first._impl._transport
    if transport is None:
        raise AssertionError("Pika transport disappeared before socket abort")
    transport.abort()
    try:
        first.process_data_events(time_limit=0.2)
    except Exception:
        pass

    second = connect()
    try:
        channel = second.channel()
        recovered = None
        deadline = time.monotonic() + 8
        while recovered is None and time.monotonic() < deadline:
            method, _properties, message_body = channel.basic_get(queue=queue,
                                                                  auto_ack=False)
            if method is not None:
                recovered = (method, message_body)
            else:
                second.process_data_events(time_limit=0.1)
                time.sleep(0.05)
        if recovered is None:
            raise AssertionError("unacknowledged delivery was not requeued")
        method, message_body = recovered
        if message_body != body:
            raise AssertionError("redelivered body mismatch")
        if not method.redelivered:
            raise AssertionError("redelivered flag was not set")
        channel.basic_ack(method.delivery_tag)
        channel.queue_delete(queue=queue)
    finally:
        second.close()
    print("PIKA_INFLIGHT_DISCONNECT=PASS")
    print("unacked_delivery_requeued=PASS")
    print("redelivered_flag=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
