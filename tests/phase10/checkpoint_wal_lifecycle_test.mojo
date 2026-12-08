# Cross-layer checkpoint commit followed by durable Rust WAL prefix reclaim.
#
# The checkpoint sidecar is committed first. Only its read-back next ordinal
# is passed to the Rust WAL reclaimer. A fresh WAL handle must then replay the
# intact suffix with its original global ordinal.

from std.collections import List

from hyrx.core.storage import RecoveredTopology, SystemFileSystemOps
from hyrx.core.checkpoint import (
    CheckpointSnapshot,
    write_checkpoint_atomic,
    read_checkpoint,
)
from hyrx.core.persistence_ffi import RustWal
from hyrx.testing import check


def main() raises:
    var wal_path = String("build/checkpoint-wal-lifecycle/wal")
    var checkpoint_base = String("build/checkpoint-wal-lifecycle/state")
    var ops = SystemFileSystemOps()
    var wal = RustWal(wal_path.copy(), UInt64(64))

    for i in range(6):
        var payload = List[UInt8]()
        payload.append(UInt8(0xF0))
        payload.append(UInt8(i))
        var ordinal = wal.append(payload^)
        check(ordinal == UInt64(i), "Rust WAL assigns the global zero-based ordinal")

    wal.sync()

    # The snapshot fixture is intentionally empty: this test exercises the
    # publication/reclamation ordering and ordinal contract, not topology
    # serialization (covered by checkpoint_codec_test.mojo).
    var topology = RecoveredTopology()
    var snapshot = CheckpointSnapshot(UInt64(1), UInt64(4), topology^)
    write_checkpoint_atomic(ops, checkpoint_base.copy(), snapshot)

    var committed = read_checkpoint(ops, checkpoint_base.copy())
    check(committed.generation == UInt64(1), "checkpoint generation is committed")
    check(committed.next_ordinal == UInt64(4), "checkpoint exclusive ordinal is durable")

    var deleted = wal.reclaim_prefix(committed.next_ordinal)
    check(deleted == 2, "only the two fully covered old segments are reclaimed")

    var suffix = wal.replay_from(committed.next_ordinal)
    check(suffix.first_ordinal() == UInt64(4), "suffix retains its global first ordinal")
    var bytes = suffix.to_list()
    check(len(bytes) == 4, "suffix contains both post-checkpoint payloads")
    check(bytes[0] == UInt8(0xF0) and bytes[1] == UInt8(4), "first suffix payload is intact")
    check(bytes[2] == UInt8(0xF0) and bytes[3] == UInt8(5), "second suffix payload is intact")

    wal.close()

    # Reopen through a new FFI handle to prove that the reclaimed directory
    # remains a valid WAL, not merely a readable in-process view.
    var reopened = RustWal(wal_path.copy(), UInt64(64))
    var recovered_suffix = reopened.replay_from(committed.next_ordinal)
    check(
        recovered_suffix.first_ordinal() == UInt64(4),
        "fresh handle resumes the original checkpoint suffix ordinal",
    )
    var recovered_bytes = recovered_suffix.to_list()
    check(
        len(recovered_bytes) == 4
        and recovered_bytes[1] == UInt8(4)
        and recovered_bytes[3] == UInt8(5),
        "fresh handle replays the complete post-checkpoint suffix",
    )

    var checkpoint_after_reclaim = read_checkpoint(ops, checkpoint_base.copy())
    check(
        checkpoint_after_reclaim.next_ordinal == UInt64(4),
        "WAL reclamation does not alter the committed checkpoint",
    )
    reopened.close()
    print("CHECKPOINT_WAL_LIFECYCLE_TEST=PASS")
