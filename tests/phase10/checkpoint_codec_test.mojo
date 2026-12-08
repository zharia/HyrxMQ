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




# ---- atomic publication fault injection ---------------------------------------

# Minimal in-memory filesystem for the checkpoint protocol. The committed
# sidecar and generation temp file are distinct; fault stages are:
# 1 partial write, 2 file sync, 3 rename, 4 parent-directory sync.
struct CheckpointFaultOps(Movable, Deinitable, FileSystemOps):
    var committed: List[UInt8]
    var temporary: List[UInt8]
    var current_path: String
    var fail_stage: Int

    def __init__(out self, fail_stage: Int = 0):
        self.committed = List[UInt8]()
        self.temporary = List[UInt8]()
        self.current_path = String("")
        self.fail_stage = fail_stage

    def read_all(mut self, var path: String) raises -> List[UInt8]:
        if len(self.committed) == 0:
            raise "checkpoint fault ops: no committed sidecar"
        return self.committed.copy()

    def exists(mut self, var path: String) -> Bool:
        if path.endswith(".tmp"):
            return len(self.temporary) > 0
        return len(self.committed) > 0

    def open_append(mut self, var path: String) raises -> Int:
        self.current_path = path^
        self.temporary = List[UInt8]()
        return 11

    def append(mut self, handle: Int, var data: List[UInt8]) raises:
        if self.fail_stage == 1:
            var half = len(data) // 2
            for i in range(half):
                self.temporary.append(data[i])
            raise "checkpoint fault: partial write"
        for i in range(len(data)):
            self.temporary.append(data[i])

    def sync(mut self, handle: Int) raises:
        if self.fail_stage == 2:
            raise "checkpoint fault: file sync"

    def truncate(mut self, handle: Int, length: Int) raises:
        pass

    def close(mut self, handle: Int):
        pass

    def list_segments(mut self, var base_path: String) raises -> List[String]:
        return List[String]()

    def rename(mut self, var source: String, var destination: String) raises:
        if self.fail_stage == 3:
            raise "checkpoint fault: rename"
        self.committed = self.temporary.copy()
        self.temporary = List[UInt8]()

    def remove(mut self, var path: String) raises:
        if path.endswith(".tmp"):
            self.temporary = List[UInt8]()
        else:
            self.committed = List[UInt8]()

    def sync_parent(mut self, var path: String) raises:
        if self.fail_stage == 4:
            raise "checkpoint fault: parent directory sync"


def test_atomic_publication_fault_boundaries() raises:
    var ops = CheckpointFaultOps()
    var empty_topology = RecoveredTopology()
    var first = CheckpointSnapshot(UInt64(1), UInt64(0), empty_topology^)
    var base = String("fault://checkpoint")
    write_checkpoint_atomic(ops, base.copy(), first^)
    var old_bytes = ops.committed.copy()
    check(len(old_bytes) > 0, "checkpoint publication: baseline sidecar exists")

    for stage in range(1, 5):
        ops.fail_stage = stage
        var next_topology = RecoveredTopology()
        var next_snapshot = CheckpointSnapshot(
            UInt64(2), UInt64(0), next_topology^
        )
        var raised = False
        try:
            write_checkpoint_atomic(ops, base.copy(), next_snapshot^)
        except:
            raised = True
        check(raised, "checkpoint publication: injected boundary raises")
        if stage < 4:
            check(
                bytes_equal(ops.committed, old_bytes),
                "checkpoint publication: pre-directory-sync failure preserves old sidecar",
            )
        # Parent sync occurs after rename: the new name may be visible, but
        # the operation raises and therefore cannot authorize reclamation.
        if stage == 4:
            check(
                decode_checkpoint(ops.committed.copy()).generation == UInt64(2),
                "checkpoint publication: post-rename failure is visible but unconfirmed",
            )

        ops.fail_stage = 0
        var retry_topology = RecoveredTopology()
        var retry_snapshot = CheckpointSnapshot(
            UInt64(2), UInt64(0), retry_topology^
        )
        write_checkpoint_atomic(ops, base.copy(), retry_snapshot^)
        check(
            read_checkpoint(ops, base.copy()).generation == UInt64(2),
            "checkpoint publication: retry commits generation two",
        )
        check(
            not ops.exists(String("fault://checkpoint.checkpoint.2.tmp")),
            "checkpoint publication: retry removes stale temp",
        )



def main() raises:
    test_topology_round_trip()
    test_crc_rejection()
    test_truncation_rejection()
    test_invalid_message_ordinal_rejection()
    test_atomic_publication_fault_boundaries()
    print("CHECKPOINT_CODEC_TEST=PASS")
