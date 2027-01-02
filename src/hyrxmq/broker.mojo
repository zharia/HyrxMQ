# HyrxMQ broker (Phase 7 product assembly).
#
# Layer 5: composes the embedded Hyrx engine (Layer 0/1) and an AMQP adapter
# (Layer 4) into a standalone broker product surface. It adds NO routing logic
# and NO AMQP→Hyrx translation of its own: the engine owns the one and only
# Router (the single routing authority) and the adapter is the single
# translation surface, which operates on that engine by injection. The broker
# merely wires the two together and owns the engine's lifetime.
#
# The network path is provided by the flare-backed transport contract
# (src/hyrx/transport, ADR-0005) and wired by src/hyrxmq/listener.mojo; the
# broker surface itself binds no socket, so `listening` reports the
# in-process lifecycle, not a bound socket (see status()).

from std.collections import List, Optional, Dict
from std.time import monotonic

from hyrx.core.queue import Delivery
from hyrx.embedded.api import HyrxEngine, HyrxConfig
from hyrx.amqp.adapter import AMQPAdapter
from hyrx.core.pool_stats import PoolStats

from hyrxmq.config import HyrxMQConfig
from hyrxmq.status import BrokerStatus, LatencyHistogram
from hyrx.core.storage import MessageJournal
from hyrx.core.exchange import HeaderArgs


# Broker lifecycle states.
def BROKER_STATE_STARTING() -> Int:
    return 0


def BROKER_STATE_READY() -> Int:
    return 1


def BROKER_STATE_DEGRADED() -> Int:
    return 2


struct HyrxMQBroker:
    """Standalone broker product surface built on the embedded Hyrx engine."""

    var _engine: HyrxEngine
    var _adapter: AMQPAdapter
    var _config: HyrxMQConfig
    var _state: Int
    var _started: Bool
    var _publish_latency: LatencyHistogram
    var _consume_latency: LatencyHistogram

    def __init__(out self, var config: HyrxMQConfig):
        self._engine = HyrxEngine(
            HyrxConfig(
                config.default_queue_capacity,
                4096,
                64,
            )
        )
        self._adapter = AMQPAdapter()
        self._config = config^
        self._state = BROKER_STATE_STARTING()
        self._started = False
        self._publish_latency = LatencyHistogram()
        self._consume_latency = LatencyHistogram()

    # ---- lifecycle ----

    # ---- 0018: pluggable storage (the single journal wire ----

    def attach_journal(mut self, var journal: MessageJournal):
        """Inject the storage journal into the engine (the single Router).
        No fs access happens here: the journal owns the (already-validated)
        FileSystemOps."""
        self._engine.attach_journal(journal^)

    def recover_journal(mut self) raises -> Int:
        """Replay the injected journal into the engine. Returns the number
        of recovered messages."""
        return self._engine.recover_journal()

    def sync_storage(mut self) raises:
        """Flush the engine's attached journal (graceful-shutdown seam)."""
        self._engine.sync_journal()

    def checkpoint_storage(mut self) raises -> Int:
        """Commit a Rust WAL checkpoint before any covered prefix reclamation."""
        return self._engine.checkpoint_journal()

    def maybe_checkpoint_storage(
        mut self, interval_records: UInt64
    ) raises -> Int:
        """Run threshold-based checkpointing and retry pending reclamation."""
        return self._engine.maybe_checkpoint_journal(interval_records)

    def start(mut self) raises:
        """Validate config and mark the broker ready (in-process, NOT bound)."""
        self._config.validate()
        self._state = BROKER_STATE_READY()
        self._started = True

    def shutdown(mut self):
        """Stop serving. Uptime is preserved (the broker was started)."""
        self._state = BROKER_STATE_DEGRADED()

    # ---- topology (translate via the adapter; route in the one engine) ----

    def declare_exchange(
        mut self, var name: String, var etype: String
    ) raises -> Bool:
        """Declare an exchange by AMQP type name. True if created."""
        return self._adapter.declare_exchange(
            self._engine, name^, etype^, durable=False
        )

    def declare_queue(mut self, var name: String) raises -> Bool:
        """Declare a queue. True if created."""
        return self._adapter.declare_queue(self._engine, name^, durable=False)

    # ---- 0017 T3: decoded-argument declare + declare-ok readouts ----

    def declare_queue_full(
        mut self,
        var name: String,
        durable: Bool,
        ttl_ms: Int,
        expires_ms: Int,
        max_length: Int,
        overflow_reject: Bool,
        var dlx: String,
        var dlrk: String,
    ) raises -> Bool:
        """Declare a queue with the decoded declare arguments (the ADAPTER
        owns the AMQP→Hyrx translation; this passes the decoded values)."""
        return self._adapter.declare_queue_full(
            self._engine, name^, durable, ttl_ms, expires_ms,
            max_length, overflow_reject, dlx^, dlrk^,
        )

    def queue_depth(ref self, var name: String) -> Int:
        """Ready depth (declare-ok message-count). -1 = missing queue."""
        return self._adapter.queue_depth(self._engine, name^)

    def queue_consumer_count(ref self, var name: String) -> Int:
        """Live consumer count (declare-ok consumer-count). -1 missing."""
        return self._adapter.queue_consumer_count(self._engine, name^)

    def exchange_type_of(ref self, var name: String) -> String:
        """Existing exchange's type name ("" = missing; 406 equivalence)."""
        return self._adapter.exchange_type_of(self._engine, name^)

    def exchange_binding_total(ref self, var name: String) -> Int:
        """Total bindings on an exchange; -1 missing."""
        return self._adapter.exchange_binding_total(self._engine, name^)

    def exchange_count(ref self) -> Int:
        """Number of declared exchanges."""
        return self._adapter.exchange_count(self._engine)

    def queue_count(ref self) -> Int:
        """Number of declared queues."""
        return self._adapter.queue_count(self._engine)

    def bind_queue(
        mut self,
        var queue: String,
        var exchange: String,
        var routing_key: String,
        var arguments: HeaderArgs,
    ) raises -> Bool:
        """Bind a queue to an exchange with a routing key."""
        return self._adapter.bind_queue(
            self._engine, queue^, exchange^, routing_key^, arguments^
        )

    # ---- messaging ----

    def publish(
        mut self,
        var exchange: String,
        var routing_key: String,
        var body: List[UInt8],
    ) raises -> Int:
        """Publish a body through an exchange. Returns number of queues routed.
        """
        var t0 = monotonic()
        var routed = self._adapter.publish(
            self._engine, routing_key^, body^, exchange^
        )
        var elapsed_us = Int((monotonic() - t0) // 1000)
        self._publish_latency.observe(elapsed_us)
        return routed

    # ---- 0017 T2: publish with byte-faithful content props ----

    def publish_with_props(
        mut self,
        var exchange: String,
        var routing_key: String,
        var body: List[UInt8],
        prop_flags: UInt16,
        var prop_bytes: List[UInt8],
        var headers: Dict[String, String],
    ) raises -> Int:
        """Publish a body + the publisher's own content header (flag word +
        raw property-list slice) plus the DECODED headers map for headers-
        exchange routing. Returns number of queues routed."""
        return self._adapter.publish_with_props(
            self._engine, routing_key^, body^, exchange^,
            prop_flags, prop_bytes^, headers^,
        )

    # headers-exchange slice: header-only in-process publish (no content-
    # property slice). Additive sibling of publish_with_props for callers that
    # route on headers without an AMQP property frame.
    def publish_with_headers(
        mut self,
        var exchange: String,
        var routing_key: String,
        var body: List[UInt8],
        var headers: Dict[String, String],
    ) raises -> Int:
        """Publish a body carrying a header map through an exchange."""
        return self._adapter.publish_with_headers(
            self._engine, routing_key^, body^, exchange^, headers^,
        )

    # 0017 T3: the DEFAULT exchange ("") publish — DIRECT into the queue
    # named by the routing key (the exchange's pre-bound direct binding).
    def publish_to_queue_with_props(
        mut self,
        var queue_name: String,
        var body: List[UInt8],
        prop_flags: UInt16,
        var prop_bytes: List[UInt8],
    ) raises -> Int:
        """Publish straight into a named queue (the default exchange's
        normative direct binding). Returns 1 = routed, 0 = unrouted, -1 =
        queue exists but is at capacity (mapped to AMQP RESOURCE_ERROR)."""
        return self._adapter.publish_to_queue_with_props(
            self._engine, queue_name^, body^, prop_flags, prop_bytes^,
        )

    def content_prop_flags(
        mut self, consumer_id: UInt64, delivery_tag: UInt64
    ) raises -> UInt16:        """Read an unacked delivery's raw AMQP property-flag word."""
        return self._adapter.queue_content_prop_flags(
            self._engine, consumer_id, delivery_tag
        )

    def content_prop_bytes_copy(
        mut self, consumer_id: UInt64, delivery_tag: UInt64
    ) raises -> List[UInt8]:
        """Read an owned copy of an unacked delivery's raw AMQP property-list
        bytes (the publisher's slice — transmitted outbound byte-identically)."""
        return self._adapter.queue_content_prop_bytes_copy(
            self._engine, consumer_id, delivery_tag
        )

    def redelivered(mut self, consumer_id: UInt64, delivery_tag: UInt64) raises -> Bool:
        """Whether an unacked delivery is a re-delivery (AMQP redelivered bit)."""
        return self._adapter.queue_redelivered(self._engine, consumer_id, delivery_tag)

    def consume_register(mut self, var queue: String) raises -> UInt64:
        """Register a consumer on a queue. Returns consumer_id (issued by the
        engine, the single routing authority)."""
        return self._adapter.consume(self._engine, queue^)

    def deliver(mut self, consumer_id: UInt64) raises -> Optional[Delivery]:
        """Deliver the next message for a consumer, or None."""
        var t0 = monotonic()
        var delivery = self._adapter.deliver_next(self._engine, consumer_id)
        var elapsed_us = Int((monotonic() - t0) // 1000)
        self._consume_latency.observe(elapsed_us)
        return delivery^

    def read_payload(
        mut self, consumer_id: UInt64, delivery_tag: UInt64
    ) raises -> List[UInt8]:
        """Read a delivered message's payload bytes (message stays owned)."""
        return self._adapter.read_payload(self._engine, consumer_id, delivery_tag)

    def queue_payload_size(
        mut self, consumer_id: UInt64, delivery_tag: UInt64
    ) raises -> Int:
        """Logical payload length of an unacked delivery (no copy)."""
        return self._adapter.queue_payload_size(
            self._engine, consumer_id, delivery_tag
        )

    def queue_copy_payload_slice(
        mut self,
        consumer_id: UInt64,
        delivery_tag: UInt64,
        offset: Int,
        count: Int,
        mut dst: List[UInt8],
    ) raises:
        """Append a payload byte range of an unacked delivery onto `dst`
        (streaming readout; the message stays queue-owned)."""
        self._adapter.queue_copy_payload_slice(
            self._engine, consumer_id, delivery_tag, offset, count, dst
        )

    def queue_routing_key(
        mut self, consumer_id: UInt64, delivery_tag: UInt64
    ) raises -> String:
        """Read a delivered message's routing key through the engine boundary."""
        return self._adapter.queue_routing_key(
            self._engine, consumer_id, delivery_tag
        )

    def queue_message_count(mut self, consumer_id: UInt64) raises -> Int:
        """Return the consumer queue's pending (ready) message count."""
        return self._adapter.queue_message_count(self._engine, consumer_id)

    def ack(mut self, consumer_id: UInt64, delivery_tag: UInt64) raises -> Bool:
        """Acknowledge a delivery."""
        return self._adapter.acknowledge(self._engine, consumer_id, delivery_tag)

    def reject(
        mut self, consumer_id: UInt64, delivery_tag: UInt64
    ) raises -> Bool:
        """Reject a delivery (requeue)."""
        return self._adapter.reject(self._engine, consumer_id, delivery_tag)

    # ---- 0017 T1 management surface (additive; adapter = the one translator) ----

    def has_queue(ref self, var name: String) -> Bool:
        """Queue presence (404 preflight for purge/delete/unbind)."""
        return self._adapter.has_queue(self._engine, name^)

    def has_exchange(ref self, name: String) -> Bool:
        """Exchange presence (404 preflight)."""
        return self._adapter.has_exchange(self._engine, name)

    def purge_queue(mut self, var name: String) raises -> Int:
        """queue.purge (50,30): -1 = missing queue, else purged count."""
        return self._adapter.purge_queue(self._engine, name^)

    def delete_queue_checked(
        mut self, var name: String, if_empty: Bool, if_unused: Bool
    ) raises -> Int:
        """queue.delete (50,40): -1 missing / -2 not empty / -3 in use."""
        return self._adapter.delete_queue_checked(
            self._engine, name^, if_empty, if_unused
        )

    def delete_exchange_checked(
        mut self, var name: String, if_unused: Bool
    ) raises -> Int:
        """exchange.delete (40,20): -1 missing / -2 in use."""
        return self._adapter.delete_exchange_checked(self._engine, name^, if_unused)

    def bind_exchange(
        mut self,
        var source: String,
        var destination: String,
        var routing_key: String,
    ) raises -> Bool:
        """exchange.bind (40,30) exchange→exchange."""
        return self._adapter.bind_exchange(
            self._engine, source^, destination^, routing_key^
        )

    def unbind_exchange(
        mut self,
        var source: String,
        var destination: String,
        var routing_key: String,
    ) raises -> Bool:
        """exchange.unbind (40,40)."""
        return self._adapter.unbind_exchange(
            self._engine, source^, destination^, routing_key
        )

    def unbind_queue(
        mut self,
        var queue: String,
        var exchange: String,
        var routing_key: String,
    ) raises -> Bool:
        """queue.unbind (50,50)."""
        return self._adapter.unbind_queue(
            self._engine, queue^, exchange^, routing_key
        )

    def unregister_consumer(mut self, consumer_id: UInt64) raises -> Bool:
        """Consumer deregistration (teardown path; requeues unacked)."""
        return self._adapter.unregister_consumer(self._engine, consumer_id)

    def bulk_ack(mut self, consumer_id: UInt64, delivery_tag: UInt64) raises -> Int:
        """basic.ack multiple=true: ack every tag <= tag (0 = all)."""
        return self._adapter.bulk_ack(self._engine, consumer_id, delivery_tag)

    def nack(
        mut self, consumer_id: UInt64, delivery_tag: UInt64, requeue: Bool
    ) raises -> Bool:
        """basic.nack (60,120) single tag: requeue or drop."""
        return self._adapter.nack(
            self._engine, consumer_id, delivery_tag, requeue
        )

    def nack_through(
        mut self, consumer_id: UInt64, delivery_tag: UInt64, requeue: Bool
    ) raises -> Int:
        """basic.nack (60,120) multiple=true: every tag <= tag."""
        return self._adapter.nack_through(
            self._engine, consumer_id, delivery_tag, requeue
        )

    # ---- management surface ----

    def status(ref self) -> BrokerStatus:
        """Assemble a read-only status snapshot from the engine + lifecycle."""
        var stats = self._engine.stats()
        var s = BrokerStatus()
        s.node_name = self._config.node_name
        s.vhost = self._config.vhost
        s.uptime = self._started
        s.ready = self._state == BROKER_STATE_READY()
        # Socket bind lives in AMQPListener, not here; False = "this broker
        # surface holds no bound socket" (the listener wires one on top).
        s.listening = False
        s.queues = stats.active_queues
        s.consumers = stats.active_consumers
        s.messages_published = stats.messages_published
        s.messages_delivered = stats.messages_delivered
        s.messages_acked = stats.messages_acknowledged
        # Tier 1 additions — already computed by the engine.
        s.messages_rejected = stats.messages_rejected
        s.pool_stats = PoolStats(
            stats.pool_stats.allocations,
            stats.pool_stats.reuses,
            stats.pool_stats.capacity,
            stats.pool_stats.in_use,
        )
        # Connection/content-error counters live in the listener; default 0
        # here. The listener populates its own status() override when wired.
        s.active_connections = 0
        s.refused_connections = 0
        s.content_errors = 0
        s.publish_latency = self._publish_latency.copy()
        s.consume_latency = self._consume_latency.copy()
        return s^

    def health(ref self) -> String:
        """Deterministic health string: ok / starting / degraded."""
        if self._state == BROKER_STATE_READY():
            return "ok"
        if self._state == BROKER_STATE_STARTING():
            return "starting"
        return "degraded"

    def ready(ref self) -> Bool:
        return self._state == BROKER_STATE_READY()

    def node_name(ref self) -> String:
        return self._config.node_name

    # ---- Tier 2: listing accessors for the management plane ----

    def list_queue_names(ref self) -> List[String]:
        """Owned list of all declared queue names."""
        return self._engine.list_queue_names()

    def list_exchange_names(ref self) -> List[String]:
        """Owned list of all declared exchange names."""
        return self._engine.list_exchange_names()

    # ---- protocol path ----

    def protocol_selfcheck(mut self) raises -> Bool:
        """Exercise the composed AMQPAdapter (Layer 4) end to end.

        The adapter holds no routing substrate of its own: every call below is
        executed on THIS broker's engine, so the selfcheck proves translation and
        routing on the single authority. Consequence (deliberate): the "ps-*"
        topology and message counters are visible in status(), i.e. the
        selfcheck is not side-effect free.
        It is NOT the network path (in-process only; the socket path is proven
        separately in tests/integration/broker_tcp_e2e.mojo).
        """
        if not self._adapter.declare_exchange(
            self._engine, "ps-ex", "direct", durable=False
        ):
            return False
        if not self._adapter.declare_queue(self._engine, "ps-q", durable=False):
            return False
        if not self._adapter.bind_queue(self._engine, "ps-q", "ps-ex", "ps-k", HeaderArgs()):
            return False
        var body = List[UInt8]()
        body.append(0x50)  # 'P'
        if self._adapter.publish(self._engine, "ps-k", body^, "ps-ex") < 1:
            return False
        var cid = self._adapter.consume(self._engine, "ps-q")
        var d = self._adapter.deliver_next(self._engine, cid)
        if not d.__bool__():
            return False
        return self._adapter.acknowledge(self._engine, cid, d.value().delivery_tag())
