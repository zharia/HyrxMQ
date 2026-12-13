"""Live TCP regression for binding AMQP user_id to SASL identity.

Requires a running HyrxMQ broker on 127.0.0.1:5673 with CI credentials:
admin / ci-test-only-credential
alice / ci-alice-only-credential
"""

import pika
from pika.exceptions import ChannelClosedByBroker

HOST = "127.0.0.1"
PORT = 5673
ADMIN = pika.PlainCredentials("admin", "ci-test-only-credential")
ALICE = pika.PlainCredentials("alice", "ci-alice-only-credential")


def connect(credentials):
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            HOST,
            PORT,
            credentials=credentials,
            connection_attempts=10,
            retry_delay=1,
            socket_timeout=5,
            blocked_connection_timeout=5,
        )
    )


def assert_message(connection, queue, expected, expected_user_id=None):
    channel = connection.channel()
    method, properties, body = channel.basic_get(queue, auto_ack=True)
    assert method is not None, f"expected a routed message in {queue}"
    assert body == expected, (queue, body, expected)
    assert properties.user_id == expected_user_id, (
        queue, properties.user_id, expected_user_id
    )
    method, properties, body = channel.basic_get(queue, auto_ack=True)
    assert method is None, f"unexpected extra message in {queue}"


def assert_empty(connection, queue):
    channel = connection.channel()
    method, properties, body = channel.basic_get(queue, auto_ack=True)
    assert method is None, f"rejected publish reached Router/queue {queue}: {body!r}"


def publish(channel, queue, body, user_id=None):
    properties = pika.BasicProperties(user_id=user_id)
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=body,
        properties=properties,
        mandatory=True,
    )


def main():
    admin = connect(ADMIN)
    alice = connect(ALICE)
    try:
        admin_ch = admin.channel()
        alice_ch = alice.channel()
        for queue in (
            "identity-absent",
            "identity-match",
            "identity-mismatch",
            "identity-alice",
            "identity-reconnect",
        ):
            admin_ch.queue_declare(queue=queue, durable=False, auto_delete=True)

        # Generic AMQP publish without user_id remains valid.
        publish(admin_ch, "identity-absent", b"absent")
        admin.process_data_events(time_limit=0.2)
        assert_message(admin, "identity-absent", b"absent")

        # A supplied user_id matching this connection's SASL authcid is valid.
        publish(admin_ch, "identity-match", b"matched", user_id="admin")
        admin.process_data_events(time_limit=0.2)
        assert_message(admin, "identity-match", b"matched", "admin")

        # Two simultaneously live connections retain separate identities.
        publish(alice_ch, "identity-alice", b"alice", user_id="alice")
        alice.process_data_events(time_limit=0.2)
        assert_message(alice, "identity-alice", b"alice", "alice")

        # An admin connection cannot assert Alice's identity.
        mismatch_ch = admin.channel()
        try:
            publish(mismatch_ch, "identity-mismatch", b"forged", user_id="alice")
            admin.process_data_events(time_limit=0.5)
        except ChannelClosedByBroker as exc:
            assert exc.reply_code == 403, exc
        assert not mismatch_ch.is_open, "mismatched user_id did not close the channel"
        assert_empty(alice, "identity-mismatch")

    finally:
        if admin.is_open:
            admin.close()
        if alice.is_open:
            alice.close()

    # Reconnect with the same authcid after teardown. Authentication must be
    # fresh and the new connection may assert only its own identity.
    reconnected = connect(ADMIN)
    try:
        ch = reconnected.channel()
        ch.queue_declare(queue="identity-reconnect", durable=False, auto_delete=True)
        publish(ch, "identity-reconnect", b"reconnected", user_id="admin")
        reconnected.process_data_events(time_limit=0.2)
        assert_message(reconnected, "identity-reconnect", b"reconnected", "admin")
    finally:
        if reconnected.is_open:
            reconnected.close()

    print("AUTHENTICATED_IDENTITY_TCP=PASS")


if __name__ == "__main__":
    main()
