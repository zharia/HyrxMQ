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
    FileSystemOps,
    SystemFileSystemOps,
)
from hyrx.core.checkpoint import (
    CheckpointSnapshot,
    encode_checkpoint,
    decode_checkpoint,
    write_checkpoint_atomic,
    read_checkpoint,
)
from hyrx.testing import check


struct FailingParentSyncOps(FileSystemOps):
    var inner: SystemFileSystemOps
    var parent_sync_calls: Int
    var fail_on_parent_sync: Int

    def __init__(out self, fail_on_parent_sync: Int):
        self.inner = SystemFileSystemOps()
        self.parent_sync_calls = 0
        self.fail_on_parent_sync = fail_on_parent_sync

    def read_all(mut self, var path: String) raises -> List[UInt8]:
        return self.inner.read_all(path^)

    def exists(mut self, var path: String) -> Bool:
        return self.inner.exists(path^)

    def open_append(mut self, var path: String) raises -> Int:
        return self.inner.open_append(path^)

    def append(mut self, handle: Int, var data: List[UInt8]) raises:
        self.inner.append(handle, data^)

    def sync(mut self, handle: Int) raises:
        self.inner.sync(handle)

    def truncate(mut self, handle: Int, length: Int) raises:
        self.inner.truncate(handle, length)

    def close(mut self, handle: Int):
        self.inner.close(handle)

    def list_segments(mut self, var base_path: String) raises -> List[String]:
        return self.inner.list_segments(base_path^)

    def rename(mut self, var source: String, var destination: String) raises:
        self.inner.rename(source^, destination^)

    def remove(mut self, var path: String) raises:
        self.inner.remove(path^)

    def sync_parent(mut self, var path: String) raises:
        self.parent_sync_calls += 1
        if self.parent_sync_calls == self.fail_on_parent_sync:
            raise "injected checkpoint parent-directory sync failure"
        self.inner.sync_parent(path^)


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


def test_atomic_publication_retains_previous_checkpoint() raises:
    var ops = SystemFileSystemOps()
    var base = String("build/checkpoint-atomic-fault")
    var current_path = base.copy() + ".checkpoint"
    var previous_path = base.copy() + ".checkpoint.previous"
    var first_temp = base.copy() + ".checkpoint.1.tmp"
    var second_temp = base.copy() + ".checkpoint.2.tmp"
    for path in [current_path.copy(), previous_path.copy(), first_temp.copy(), second_temp.copy()]:
        if ops.exists(path.copy()):
            ops.remove(path^)

    var initial_topology = RecoveredTopology()
    var initial = CheckpointSnapshot(UInt64(1), UInt64(0), initial_topology^)
    write_checkpoint_atomic(ops, base.copy(), initial)

    var next_topology = RecoveredTopology()
    var next_snapshot = CheckpointSnapshot(UInt64(2), UInt64(0), next_topology^)
    var failing_ops = FailingParentSyncOps(1)
    var publication_failed = False
    try:
        write_checkpoint_atomic(failing_ops, base.copy(), next_snapshot)
    except:
        publication_failed = True
    check(
        publication_failed,
        "checkpoint: injected parent sync failure is reported",
    )

    # The injected failure occurs after current -> previous but before the
    # new current rename. Recovery must find the durable previous slot.
    var recovered = read_checkpoint(ops, base.copy())
    check(
        recovered.generation == UInt64(1),
        "checkpoint: previous generation survives interrupted replacement",
    )

    # A retry restores the previous slot, then commits the new generation.
    write_checkpoint_atomic(ops, base.copy(), next_snapshot)
    var committed = read_checkpoint(ops, base.copy())
    check(
        committed.generation == UInt64(2),
        "checkpoint: retry completes replacement after interrupted publication",
    )
    check(
        not ops.exists(previous_path.copy()),
        "checkpoint: previous slot is removed only after new commit",
    )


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
