# Deterministic topology checkpoint codec tests.
#
# Checks round-trip fidelity, integrity rejection, and the ordinal invariant.
# Mojo assert is inert in this toolchain; use hyrx.testing.check.

from std.collections import List

from hyrx.core.storage import (
    MemoryStorage,
    RecoveryBuilder,
    RecoveredTopology,
    RecoveredQueue,
    RecoveredMessage,
)
from hyrx.core.checkpoint import (
    CheckpointSnapshot,
    encode_checkpoint,
    decode_checkpoint,
)
from hyrx.testing import check


def bytes_equal(a: List[UInt8], b: List[UInt8]) -> Bool:
    if len(a) != len(b):
        return False
    for i in range(len(a)):
        if a[i] != b[i]:
            return False
    return True


def test_topology_round_trip() raises:
    var journal = MemoryStorage()
    _ = journal.write_queue_declare(
        "checkpoint-q", True, 64, 900, 7, True, "checkpoint-dlx", "dlrk"
    )
    _ = journal.write_exchange_declare("checkpoint-ex", 2)
    _ = journal.write_bind("checkpoint-ex", "checkpoint-q", "key.*", True)

    var props = List[UInt8]()
    props.append(UInt8(0xAA))
    props.append(UInt8(0x55))
    var payload = List[UInt8]()
    payload.append(UInt8(0))
    payload.append(UInt8(0xFE))
    payload.append(UInt8(0xFF))
    _ = journal.write_enqueue(
        "checkpoint-q", "key.one", UInt16(0x1000), props.copy(), payload.copy(), 123456
    )

    var parsed = journal.replay()
    var builder = RecoveryBuilder()
    builder.apply(parsed^)
    var topology = builder.finalize()
    var snapshot = CheckpointSnapshot(
        UInt64(9), UInt64(journal.records_written()), topology^
    )
    var encoded = encode_checkpoint(snapshot^)
    var decoded = decode_checkpoint(encoded^)

    check(decoded.generation == UInt64(9), "checkpoint: generation round-trips")
    check(
        decoded.next_ordinal == UInt64(journal.records_written()),
        "checkpoint: next ordinal round-trips",
    )
    check(len(decoded.topology.exchanges) == 1, "checkpoint: exchange count round-trips")
    check(
        decoded.topology.exchanges[0].name == "checkpoint-ex"
        and decoded.topology.exchanges[0].type_code == 2,
        "checkpoint: exchange fields round-trip",
    )
    check(len(decoded.topology.queues) == 1, "checkpoint: queue count round-trips")
    check(
        decoded.topology.queues[0].name == "checkpoint-q" and decoded.topology.queues[0].durable,
        "checkpoint: queue identity and durability round-trip",
    )
    check(
        decoded.topology.queues[0].capacity == 64
        and decoded.topology.queues[0].ttl_ms == 900
        and decoded.topology.queues[0].max_length == 7
        and decoded.topology.queues[0].overflow_reject,
        "checkpoint: queue policy fields round-trip",
    )
    check(
        decoded.topology.queues[0].dlx == "checkpoint-dlx"
        and decoded.topology.queues[0].dlrk == "dlrk",
        "checkpoint: dead-letter fields round-trip",
    )
    check(len(decoded.topology.bindings) == 1, "checkpoint: binding count round-trips")
    check(
        decoded.topology.bindings[0].exchange == "checkpoint-ex"
        and decoded.topology.bindings[0].destination == "checkpoint-q"
        and decoded.topology.bindings[0].routing_key == "key.*"
        and decoded.topology.bindings[0].e2e,
        "checkpoint: binding fields round-trip",
    )
    check(decoded.topology.recovered_messages == 1, "checkpoint: recovered count round-trips")
    check(len(decoded.topology.queues[0].msgs) == 1, "checkpoint: live message count round-trips")
    check(
        decoded.topology.queues[0].msgs[0].seq == UInt64(3)
        and decoded.topology.queues[0].msgs[0].routing_key == "key.one"
        and decoded.topology.queues[0].msgs[0].prop_flags == UInt16(0x1000)
        and decoded.topology.queues[0].msgs[0].stamp_ns == 123456,
        "checkpoint: message metadata round-trips",
    )
    check(bytes_equal(decoded.topology.queues[0].msgs[0].prop_bytes, props), "checkpoint: property bytes round-trip")
    check(bytes_equal(decoded.topology.queues[0].msgs[0].payload, payload), "checkpoint: payload bytes round-trip")


def test_crc_rejection() raises:
    var topology = RecoveredTopology()
    var snapshot = CheckpointSnapshot(UInt64(1), UInt64(0), topology^)
    var encoded = encode_checkpoint(snapshot^)
    var corrupt = encoded.copy()
    corrupt[len(corrupt) - 1] = corrupt[len(corrupt) - 1] ^ UInt8(1)
    var rejected = False
    try:
        var decoded = decode_checkpoint(corrupt^)
    except:
        rejected = True
    check(rejected, "checkpoint: CRC corruption is rejected")


def test_truncation_rejection() raises:
    var topology = RecoveredTopology()
    var snapshot = CheckpointSnapshot(UInt64(1), UInt64(0), topology^)
    var encoded = encode_checkpoint(snapshot^)
    var truncated = encoded.copy()
    _ = truncated.pop()
    var rejected = False
    try:
        var decoded = decode_checkpoint(truncated^)
    except:
        rejected = True
    check(rejected, "checkpoint: truncated file is rejected")


def test_invalid_message_ordinal_rejection() raises:
    var topology = RecoveredTopology()
    var q = RecoveredQueue("bad-q", True, 8, 0, 0, False, String(""), String(""))
    var props = List[UInt8]()
    var payload = List[UInt8]()
    var msg = RecoveredMessage(
        UInt64(4), String("rk"), UInt16(0), props^, payload^, 1
    )
    q.msgs.append(msg^)
    topology.queues.append(q^)
    var snapshot = CheckpointSnapshot(UInt64(1), UInt64(4), topology^)
    var rejected = False
    try:
        var encoded = encode_checkpoint(snapshot^)
    except:
        rejected = True
    check(rejected, "checkpoint: live message ordinal must precede next ordinal")


def main() raises:
    test_topology_round_trip()
    test_crc_rejection()
    test_truncation_rejection()
    test_invalid_message_ordinal_rejection()
    print("CHECKPOINT_CODEC_TEST=PASS")
