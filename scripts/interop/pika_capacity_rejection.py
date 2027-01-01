#!/usr/bin/env python3
"""Verify queue-full publishes fail explicitly and atomically over AMQP 0-9-1."""

from __future__ import annotations

import os
import uuid

import pika


HOST = os.environ.get("HYRX_HOST", "127.0.0.1")
PORT = int(os.environ.get("HYRX_PORT", "5698"))
USER = os.environ.get("HYRX_USER", "admin")
PASSWORD = os.environ.get("HYRX_PASS", "password")


def connect() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        virtual_host="/",
        credentials=pika.PlainCredentials(USER, PASSWORD),
        heartbeat=2,
        socket_timeout=5,
        blocked_connection_timeout=5,
        connection_attempts=3,
        retry_delay=0.2,
    ))


def retrieve_and_verify(queue: str, accepted: bytes, rejected: bytes) -> None:
    conn = connect()
    try:
        ch = conn.channel()
        method, _props, body = ch.basic_get(queue=queue, auto_ack=True)
        assert method is not None, "accepted message missing after capacity error"
        assert body == accepted, f"accepted message changed: {body!r}"
        method2, _props2, body2 = ch.basic_get(queue=queue, auto_ack=True)
        assert method2 is None, f"rejected message was enqueued: {body2!r}"
        ch.queue_delete(queue=queue)
    finally:
        conn.close()


def run_case(use_confirms: bool) -> None:
    suffix = uuid.uuid4().hex[:12]
    queue = f"hyrx.capacity.{suffix}"
    accepted = b"accepted-before-capacity"
    rejected = b"must-not-be-enqueued"

    conn = connect()
    ch = conn.channel()
    try:
        ch.queue_declare(
            queue=queue,
            durable=False,
            exclusive=False,
            auto_delete=False,
            arguments={
                "x-max-length": 1,
                "x-overflow": "reject-publish",
            },
        )
        if use_confirms:
            ch.confirm_delivery()
            # Pika's blocking confirm API returns None on a positive ACK and
            # raises NackError/UnroutableError only on a negative outcome.
            ch.basic_publish("", queue, accepted, mandatory=False)
        else:
            ch.basic_publish("", queue, accepted, mandatory=False)

        if use_confirms:
            try:
                ch.basic_publish("", queue, rejected, mandatory=False)
            except pika.exceptions.NackError:
                pass
            else:
                raise AssertionError("full-queue publish received a publisher ACK, not a NACK")
            assert ch.is_open, "publisher NACK should not close the channel"
        else:
            # Without confirms, basic.publish is one-way. The server reports
            # RESOURCE_ERROR at connection scope; Pika raises this when the
            # next synchronous RPC observes connection.close.
            try:
                ch.basic_publish("", queue, rejected, mandatory=False)
                ch.queue_declare(queue=queue, passive=True)
            except pika.exceptions.ConnectionClosedByBroker as exc:
                assert exc.reply_code == 506, (
                    f"expected RESOURCE_ERROR 506, got {exc.reply_code}"
                )
            else:
                raise AssertionError("full-queue publish did not close the connection")
            assert not conn.is_open, "connection-level RESOURCE_ERROR did not close the connection"
    finally:
        try:
            conn.close()
        except Exception:
            pass

    retrieve_and_verify(queue, accepted, rejected)
    mode = "publisher-confirms" if use_confirms else "ordinary-publish"
    print(f"queue_full_{mode}=PASS")
    if use_confirms:
        print("publisher_basic_nack=PASS")
    else:
        print("connection_resource_error_506=PASS")
    print("no_false_ack_or_partial_delivery=PASS")
    print("accepted_message_preserved=PASS")


def main() -> int:
    run_case(False)
    run_case(True)
    print("QUEUE_CAPACITY_REJECTION=PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
