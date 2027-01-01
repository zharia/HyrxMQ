# Integration tests for the Router.
#
# Covers: declare exchange+queue+bind, publish→route→deliver→ack,
# publish→route→deliver→reject→redeliver, consumer register/unregister,
# backpressure when queue full.

from hyrx.core.buffer import Buffer
from hyrx.core.message import Message, MessageID, Envelope
from hyrx.core.exchange import ExchangeType, HeaderArgs
from hyrx.core.router import Router, _checkpoint_retry_after

from hyrx.testing import check

def _make_msg(key: String, val: UInt8) raises -> Message:
    """Helper: create a message with a single-byte payload."""
    var headers = Dict[String, String]()
    var env = Envelope(MessageID(UInt64(val)), key, headers^)
    var buf = Buffer(8)
    buf.resize(1)
    buf[0] = val
    return Message(env^, buf^)

def test_declare_and_bind() raises:
    """Declare exchange, queue, and bind them."""
    var router = Router()
    check(router.declare_exchange("amq.direct", ExchangeType.direct()), "L24 expect: router.declare_exchange('amq.direct', ExchangeType.direct())")
    check(router.declare_queue("orders", 100), "L25 expect: router.declare_queue('orders', 100)")
    check(router.bind_queue("orders", "amq.direct", "orders.new", HeaderArgs()), "L26 expect: router.bind_queue('orders', 'amq.direct', 'orders.new')")
    check(router.exchange_count() == 1, "L27 expect: router.exchange_count() == 1")
    check(router.queue_count() == 1, "L28 expect: router.queue_count() == 1")

    # Duplicate declarations return False
    check(router.declare_exchange("amq.direct", ExchangeType.direct()) == False, "L31 expect: router.declare_exchange('amq.direct', ExchangeType.direct()) == False")
    check(router.declare_queue("orders", 100) == False, "L32 expect: router.declare_queue('orders', 100) == False")

def test_publish_route_deliver_ack() raises:
    """Full flow: publish → route → deliver → ack."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.direct())
    router.declare_queue("q", 100)
    router.bind_queue("q", "ex", "test.key", HeaderArgs())

    var msg = _make_msg("test.key", 0x01)
    var routed = router.publish(msg^, "ex")
    check(routed == 1, "L43 expect: routed == 1")
    check(router.messages_routed() == 1, "L44 expect: router.messages_routed() == 1")

    # Register consumer and consume
    var cid = router.register_consumer("q", 0)
    var delivery = router.consume(cid)
    check(delivery.__bool__(), "L49 expect: delivery.__bool__()")

    # Read payload
    var view = router.read_payload(cid, delivery.value().delivery_tag())
    check(view.size() == 1, "L53 expect: view.size() == 1")
    check(view[0] == 0x01, "L54 expect: view[0] == 0x01")

    # Acknowledge
    check(router.acknowledge(cid, delivery.value().delivery_tag()), "L57 expect: router.acknowledge(cid, delivery.value().delivery_tag())")

    # Queue should be empty now
    var empty = router.consume(cid)
    check(not empty.__bool__(), "L61 expect: not empty.__bool__()")

def test_publish_route_reject_redeliver() raises:
    """Publish → deliver → reject → redeliver."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.direct())
    router.declare_queue("q", 100)
    router.bind_queue("q", "ex", "key", HeaderArgs())

    var msg = _make_msg("key", 0xAA)
    router.publish(msg^, "ex")

    var cid = router.register_consumer("q", 0)

    # First delivery
    var d1 = router.consume(cid)
    check(d1.__bool__(), "L77 expect: d1.__bool__()")
    var tag1 = d1.value().delivery_tag()
    check(router.reject(cid, tag1), "L79 expect: router.reject(cid, tag1)")

    # Redeliver
    var d2 = router.consume(cid)
    check(d2.__bool__(), "L83 expect: d2.__bool__()")
    var view = router.read_payload(cid, d2.value().delivery_tag())
    check(view[0] == 0xAA, "L85 expect: view[0] == 0xAA")
    check(router.acknowledge(cid, d2.value().delivery_tag()), "L86 expect: router.acknowledge(cid, d2.value().delivery_tag())")

def test_consumer_unregister() raises:
    """Register and unregister consumer."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.fanout())
    router.declare_queue("q", 100)
    router.bind_queue("q", "ex", "", HeaderArgs())

    var cid = router.register_consumer("q", 0)
    check(router.consumer_count() == 1, "L96 expect: router.consumer_count() == 1")

    check(router.unregister_consumer(cid), "L98 expect: router.unregister_consumer(cid)")
    check(router.consumer_count() == 0, "L99 expect: router.consumer_count() == 0")

    # Unregister non-existing
    check(router.unregister_consumer(999) == False, "L102 expect: router.unregister_consumer(999) == False")

    # Consume from non-existing consumer returns None
    var delivery = router.consume(999)
    check(not delivery.__bool__(), "L106 expect: not delivery.__bool__()")

def test_unregister_requeues_only_own_deliveries() raises:
    """Cancelling one consumer must not requeue its queue siblings' unacked work."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.fanout())
    router.declare_queue("q", 100)
    router.bind_queue("q", "ex", "", HeaderArgs())
    check(router.publish(_make_msg("", 0x31)^, "ex") == 1, "first publish")
    check(router.publish(_make_msg("", 0x32)^, "ex") == 1, "second publish")

    var first_consumer = router.register_consumer("q", 0)
    var second_consumer = router.register_consumer("q", 0)
    var first_delivery = router.consume(first_consumer)
    var second_delivery = router.consume(second_consumer)
    check(first_delivery.__bool__(), "first consumer receives one delivery")
    check(second_delivery.__bool__(), "second consumer receives another delivery")

    var first_tag = first_delivery.value().delivery_tag()
    var second_tag = second_delivery.value().delivery_tag()
    var first_body = router.read_payload(first_consumer, first_tag)
    var second_body = router.read_payload(second_consumer, second_tag)
    check(first_body[0] != second_body[0], "consumers own distinct messages")

    check(router.unregister_consumer(first_consumer), "first consumer unregisters")
    # This must remain acknowledgeable after its sibling has disconnected.
    check(
        router.acknowledge(second_consumer, second_tag),
        "sibling consumer's outstanding delivery is not requeued",
    )

    var redelivery = router.consume(second_consumer)
    check(redelivery.__bool__(), "cancelled consumer's message remains available")
    var redelivered_body = router.read_payload(
        second_consumer, redelivery.value().delivery_tag()
    )
    check(
        redelivered_body[0] == first_body[0],
        "only the cancelled consumer's message is redelivered",
    )
    check(
        router.acknowledge(second_consumer, redelivery.value().delivery_tag()),
        "sibling consumer acknowledges the recovered delivery",
    )
    check(
        not router.consume(second_consumer).__bool__(),
        "no acknowledged message is duplicated after consumer cancellation",
    )


def test_bulk_ack_and_nack_are_consumer_scoped() raises:
    """Bulk ack/nack tag prefixes must not resolve a sibling's deliveries."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.fanout())
    router.declare_queue("q", 100)
    router.bind_queue("q", "ex", "", HeaderArgs())

    var first_consumer = router.register_consumer("q", 0)
    var second_consumer = router.register_consumer("q", 0)

    # A bulk ACK through the sibling's larger queue tag must resolve only
    # the calling consumer's own delivery.
    check(router.publish(_make_msg("", 0x41)^, "ex") == 1, "bulk-ack first publish")
    check(router.publish(_make_msg("", 0x42)^, "ex") == 1, "bulk-ack second publish")
    var first_delivery = router.consume(first_consumer)
    var second_delivery = router.consume(second_consumer)
    check(first_delivery.__bool__(), "bulk-ack first consumer delivery")
    check(second_delivery.__bool__(), "bulk-ack second consumer delivery")
    var first_tag = first_delivery.value().delivery_tag()
    var second_tag = second_delivery.value().delivery_tag()
    check(
        router.bulk_ack(first_consumer, second_tag) == 1,
        "bulk ack resolves only the caller's delivery",
    )
    check(
        router.acknowledge(second_consumer, second_tag),
        "bulk ack leaves sibling's delivery acknowledgeable",
    )

    # The same owner filter applies to multiple=true nack requeue.
    check(router.publish(_make_msg("", 0x51)^, "ex") == 1, "bulk-nack first publish")
    check(router.publish(_make_msg("", 0x52)^, "ex") == 1, "bulk-nack second publish")
    var first_nack_delivery = router.consume(first_consumer)
    var second_nack_delivery = router.consume(second_consumer)
    check(first_nack_delivery.__bool__(), "bulk-nack first consumer delivery")
    check(second_nack_delivery.__bool__(), "bulk-nack second consumer delivery")
    var first_nack_tag = first_nack_delivery.value().delivery_tag()
    var second_nack_tag = second_nack_delivery.value().delivery_tag()
    var first_nack_body = router.read_payload(first_consumer, first_nack_tag)
    check(
        router.nack_through(first_consumer, second_nack_tag, True) == 1,
        "bulk nack requeues only the caller's delivery",
    )
    check(
        router.acknowledge(second_consumer, second_nack_tag),
        "bulk nack leaves sibling's delivery acknowledgeable",
    )
    var redelivery = router.consume(first_consumer)
    check(redelivery.__bool__(), "bulk-nacked message is available again")
    check(
        router.queue_redelivery(first_consumer, redelivery.value().delivery_tag()),
        "bulk-nacked delivery is marked redelivered",
    )
    var redelivery_body = router.read_payload(
        first_consumer, redelivery.value().delivery_tag()
    )
    check(
        redelivery_body[0] == first_nack_body[0],
        "bulk nack returns only the caller's original message",
    )
    check(
        router.acknowledge(first_consumer, redelivery.value().delivery_tag()),
        "caller acknowledges the redelivered message",
    )
    check(
        not router.consume(first_consumer).__bool__()
        and not router.consume(second_consumer).__bool__(),
        "bulk ack/nack did not duplicate sibling messages",
    )


def test_bulk_ack_nack_release_full_prefetch_window() raises:
    """Bulk resolution releases every prefetch slot for the owning consumer."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.fanout())
    router.declare_queue("q", 100)
    router.bind_queue("q", "ex", "", HeaderArgs())
    var cid = router.register_consumer("q", 2)

    for i in range(4):
        check(router.publish(_make_msg("", UInt8(i + 1))^, "ex") == 1, "ack publish")
    var d1 = router.consume(cid)
    var d2 = router.consume(cid)
    check(d1.__bool__() and d2.__bool__(), "two prefetch slots initially fill")
    check(not router.consume(cid).__bool__(), "prefetch two blocks a third delivery")
    check(router.bulk_ack(cid, 0) == 2, "multiple ack resolves both deliveries")
    var d3 = router.consume(cid)
    var d4 = router.consume(cid)
    check(
        d3.__bool__() and d4.__bool__(),
        "bulk ack releases both slots, not just one",
    )
    check(router.acknowledge(cid, d3.value().delivery_tag()), "ack third delivery")
    check(router.acknowledge(cid, d4.value().delivery_tag()), "ack fourth delivery")

    for i in range(4):
        check(router.publish(_make_msg("", UInt8(i + 5))^, "ex") == 1, "nack publish")
    var n1 = router.consume(cid)
    var n2 = router.consume(cid)
    check(n1.__bool__() and n2.__bool__(), "two deliveries fill prefetch before nack")
    var n1_body = router.read_payload(cid, n1.value().delivery_tag())
    var n2_body = router.read_payload(cid, n2.value().delivery_tag())
    check(
        router.nack_through(cid, 0, True) == 2,
        "multiple nack requeues both outstanding deliveries",
    )

    # The two messages not yet delivered remain ahead of the requeued pair in
    # the FIFO. Their presence must not prevent both prefetch slots reopening.
    var n3 = router.consume(cid)
    var n4 = router.consume(cid)
    check(
        n3.__bool__() and n4.__bool__(),
        "bulk nack releases both prefetch slots",
    )
    check(router.acknowledge(cid, n3.value().delivery_tag()), "ack first queued delivery")
    check(router.acknowledge(cid, n4.value().delivery_tag()), "ack second queued delivery")

    # The two messages originally nacked are now the FIFO tail, behind the
    # two messages that were already ready when the nack was issued. Both
    # must reappear exactly once, retain their original bodies and be marked
    # redelivered.
    var found_n1 = False
    var found_n2 = False
    for i in range(2):
        var remaining = router.consume(cid)
        check(remaining.__bool__(), "nacked FIFO tail is redelivered")
        var remaining_tag = remaining.value().delivery_tag()
        check(router.queue_redelivery(cid, remaining_tag), "nacked message has redelivered flag")
        var remaining_body = router.read_payload(cid, remaining_tag)
        if remaining_body[0] == n1_body[0]:
            check(not found_n1, "first nacked body appears only once")
            found_n1 = True
        elif remaining_body[0] == n2_body[0]:
            check(not found_n2, "second nacked body appears only once")
            found_n2 = True
        else:
            check(False, "FIFO tail contains only the two original nacked bodies")
        check(
            router.acknowledge(cid, remaining_tag),
            "redelivered FIFO tail message is acknowledged",
        )
    check(found_n1 and found_n2, "both nacked bodies are accounted for")
    check(
        not router.consume(cid).__bool__(),
        "bulk resolution and redelivery leave no phantom active deliveries",
    )


def test_consume_after_queue_delete() raises:
    """A stale consumer whose queue was deleted yields no delivery."""
    var router = Router()
    router.declare_queue("ephemeral", 10)
    var cid = router.register_consumer("ephemeral", 0)
    _ = router.delete_queue("ephemeral")
    var delivery = router.consume(cid)
    check(not delivery.__bool__(), "deleted consumer queue returns no delivery")
    check(router.consumer_count() == 1, "queue deletion does not implicitly unregister consumer")


def test_backpressure() raises:
    """Queue rejects when full with the explicit capacity sentinel -1."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.direct())
    router.declare_queue("q", 2)  # Capacity 2
    router.bind_queue("q", "ex", "key", HeaderArgs())

    router.publish(_make_msg("key", 1)^, "ex")
    router.publish(_make_msg("key", 2)^, "ex")
    var result = router.publish(_make_msg("key", 3)^, "ex")
    check(result == -1, "L118 expect: full destination returns capacity rejection")

    check(router.messages_routed() == 2, "L120 expect: router.messages_routed() == 2")

def test_fanout_routing() raises:
    """Fanout delivers to all bound queues."""
    var router = Router()
    router.declare_exchange("fan", ExchangeType.fanout())
    router.declare_queue("q1", 10)
    router.declare_queue("q2", 10)
    router.declare_queue("q3", 10)
    router.bind_queue("q1", "fan", "", HeaderArgs())
    router.bind_queue("q2", "fan", "", HeaderArgs())
    router.bind_queue("q3", "fan", "", HeaderArgs())

    var msg = _make_msg("anything", 0xFF)
    var routed = router.publish(msg^, "fan")
    check(routed == 3, "L135 expect: routed == 3")

    # Each queue should have one message
    var c1 = router.register_consumer("q1", 0)
    var c2 = router.register_consumer("q2", 0)
    var c3 = router.register_consumer("q3", 0)

    var d1 = router.consume(c1)
    var d2 = router.consume(c2)
    var d3 = router.consume(c3)
    check(d1.__bool__(), "L145 expect: d1.__bool__()")
    check(d2.__bool__(), "L146 expect: d2.__bool__()")
    check(d3.__bool__(), "L147 expect: d3.__bool__()")

def test_topic_routing() raises:
    """Topic exchange routes by pattern."""
    var router = Router()
    router.declare_exchange("topic", ExchangeType.topic())
    router.declare_queue("orders", 10)
    router.declare_queue("logs", 10)
    router.bind_queue("orders", "topic", "orders.*", HeaderArgs())
    router.bind_queue("logs", "topic", "logs.#", HeaderArgs())

    router.publish(_make_msg("orders.new", 1)^, "topic")
    router.publish(_make_msg("logs.error", 2)^, "topic")
    router.publish(_make_msg("orders.old", 3)^, "topic")

    var oc = router.register_consumer("orders", 0)
    var lc = router.register_consumer("logs", 0)

    # orders queue gets orders.new and orders.old
    var d1 = router.consume(oc)
    var d2 = router.consume(oc)
    check(d1.__bool__(), "L168 expect: d1.__bool__()")
    check(d2.__bool__(), "L169 expect: d2.__bool__()")
    var empty = router.consume(oc)
    check(not empty.__bool__(), "L171 expect: not empty.__bool__()")

    # logs queue gets logs.error
    var d3 = router.consume(lc)
    check(d3.__bool__(), "L175 expect: d3.__bool__()")
    empty = router.consume(lc)
    check(not empty.__bool__(), "L177 expect: not empty.__bool__()")

def test_prefetch_limit() raises:
    """Consumer respects prefetch limit."""
    var router = Router()
    router.declare_exchange("ex", ExchangeType.direct())
    router.declare_queue("q", 10)
    router.bind_queue("q", "ex", "key", HeaderArgs())

    router.publish(_make_msg("key", 1)^, "ex")
    router.publish(_make_msg("key", 2)^, "ex")
    router.publish(_make_msg("key", 3)^, "ex")

    var cid = router.register_consumer("q", 2)  # Prefetch 2

    var d1 = router.consume(cid)
    var d2 = router.consume(cid)
    check(d1.__bool__(), "L194 expect: d1.__bool__()")
    check(d2.__bool__(), "L195 expect: d2.__bool__()")

    # At prefetch limit
    var d3 = router.consume(cid)
    check(not d3.__bool__(), "L199 expect: not d3.__bool__()")

    # Ack one, can consume again
    router.acknowledge(cid, d1.value().delivery_tag())
    d3 = router.consume(cid)
    check(d3.__bool__(), "L204 expect: d3.__bool__()")

def test_delete_exchange() raises:
    """Delete exchange removes it."""
    var router = Router()
    router.declare_exchange("del", ExchangeType.direct())
    check(router.exchange_count() == 1, "L210 expect: router.exchange_count() == 1")
    check(router.delete_exchange("del"), "L211 expect: router.delete_exchange('del')")
    check(router.exchange_count() == 0, "L212 expect: router.exchange_count() == 0")
    check(router.delete_exchange("del") == False, "L213 expect: router.delete_exchange('del') == False")

def test_delete_queue() raises:
    """Delete queue removes it."""
    var router = Router()
    router.declare_queue("del", 10)
    check(router.queue_count() == 1, "L219 expect: router.queue_count() == 1")
    _ = router.delete_queue("del")
    check(router.queue_count() == 0, "L221 expect: router.queue_count() == 0")


def test_parameterized_router_constructor_checkpoint_state() raises:
    # Exercise the non-default constructor that owns the checkpoint retry
    # boundary. A missing field initializer is a compile-time failure in
    # production broker assembly, but this keeps the constructor covered by
    # the focused Router regression suite as well.
    var router = Router(4096, 64, False)
    check(
        router.declare_exchange("constructor", ExchangeType.direct()),
        "parameterized Router constructor remains operational",
    )
    check(
        router.exchange_count() == 1,
        "parameterized Router constructor initializes routing state",
    )

def test_checkpoint_retry_backoff_boundary() raises:
    check(
        _checkpoint_retry_after(UInt64(100), UInt64(25)) == UInt64(125),
        "checkpoint retry waits for another record interval",
    )
    check(
        _checkpoint_retry_after(UInt64(100), UInt64(0)) == UInt64(101),
        "zero interval still advances retry boundary by one ordinal",
    )
    check(
        _checkpoint_retry_after(UInt64(18446744073709551615), UInt64(1))
        == UInt64(18446744073709551615),
        "checkpoint retry boundary saturates rather than overflowing",
    )

def main() raises:
    test_declare_and_bind()
    test_publish_route_deliver_ack()
    test_publish_route_reject_redeliver()
    test_consumer_unregister()
    test_unregister_requeues_only_own_deliveries()
    test_bulk_ack_and_nack_are_consumer_scoped()
    test_bulk_ack_nack_release_full_prefetch_window()
    test_consume_after_queue_delete()
    test_backpressure()
    test_fanout_routing()
    test_topic_routing()
    test_prefetch_limit()
    test_delete_exchange()
    test_delete_queue()
    test_checkpoint_retry_backoff_boundary()
    test_parameterized_router_constructor_checkpoint_state()
    print("ROUTER_TEST=PASS")
