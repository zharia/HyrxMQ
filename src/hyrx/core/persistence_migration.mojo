# Restartable importer for the legacy headerless HyrxMQ journal.
#
# The source remains untouched. The destination must be a dedicated staging
# WAL directory. Re-running the importer resumes only when the existing WAL
# is an exact, complete prefix of the source stream.

from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import (
    RecoveredTopology,
    RecoveryBuilder,
    SystemFileSystemOps,
    _encode_frame,
    parse_journal,
)


struct LegacyMigrationResult(Movable):
    var record_count: Int
    var byte_count: Int
    var appended_records: Int

    def __init__(
        out self,
        record_count: Int,
        byte_count: Int,
        appended_records: Int,
    ):
        self.record_count = record_count
        self.byte_count = byte_count
        self.appended_records = appended_records



def _same_bytes(ref left: List[UInt8], ref right: List[UInt8]) -> Bool:
    if len(left) != len(right):
        return False
    for i in range(len(left)):
        if left[i] != right[i]:
            return False
    return True


def _same_topology(
    ref left: RecoveredTopology,
    ref right: RecoveredTopology,
) -> Bool:
    if (
        left.recovered_messages != right.recovered_messages
        or left.removed_total != right.removed_total
        or left.tail_truncated != right.tail_truncated
        or len(left.exchanges) != len(right.exchanges)
        or len(left.queues) != len(right.queues)
        or len(left.bindings) != len(right.bindings)
    ):
        return False

    for i in range(len(left.exchanges)):
        if (
            left.exchanges[i].name != right.exchanges[i].name
            or left.exchanges[i].type_code != right.exchanges[i].type_code
        ):
            return False

    for i in range(len(left.bindings)):
        if (
            left.bindings[i].exchange != right.bindings[i].exchange
            or left.bindings[i].destination != right.bindings[i].destination
            or left.bindings[i].routing_key != right.bindings[i].routing_key
            or left.bindings[i].e2e != right.bindings[i].e2e
        ):
            return False

    for i in range(len(left.queues)):
        if (
            left.queues[i].name != right.queues[i].name
            or left.queues[i].durable != right.queues[i].durable
            or left.queues[i].capacity != right.queues[i].capacity
            or left.queues[i].ttl_ms != right.queues[i].ttl_ms
            or left.queues[i].max_length != right.queues[i].max_length
            or left.queues[i].overflow_reject != right.queues[i].overflow_reject
            or left.queues[i].dlx != right.queues[i].dlx
            or left.queues[i].dlrk != right.queues[i].dlrk
            or len(left.queues[i].msgs) != len(right.queues[i].msgs)
        ):
            return False
        for j in range(len(left.queues[i].msgs)):
            if (
                left.queues[i].msgs[j].seq != right.queues[i].msgs[j].seq
                or left.queues[i].msgs[j].routing_key != right.queues[i].msgs[j].routing_key
                or left.queues[i].msgs[j].prop_flags != right.queues[i].msgs[j].prop_flags
                or left.queues[i].msgs[j].stamp_ns != right.queues[i].msgs[j].stamp_ns
                or left.queues[i].msgs[j].bumps != right.queues[i].msgs[j].bumps
                or not _same_bytes(
                    left.queues[i].msgs[j].prop_bytes,
                    right.queues[i].msgs[j].prop_bytes,
                )
                or not _same_bytes(
                    left.queues[i].msgs[j].payload,
                    right.queues[i].msgs[j].payload,
                )
            ):
                return False
    return True


def migrate_legacy_journal(
    var source_path: String,
    var destination_path: String,
) raises -> LegacyMigrationResult:
    var ops = SystemFileSystemOps()
    # Read directly rather than relying on a separate access(F_OK) probe.
    # The open/read operation is authoritative and avoids a probe/read race.
    var source = ops.read_all(source_path.copy())
    print("migration: source read")
    var original = parse_journal(source.copy())
    print("migration: source parsed")
    if not original.complete or original.good_end != len(source):
        raise "migration: legacy journal is incomplete or corrupt"

    # Prove that the existing parser's records re-encode to the exact legacy
    # byte stream before touching the destination.
    var source_cursor = 0
    for i in range(len(original.records)):
        var record_type = UInt16(original.records[i].rtype)
        var frame_body = original.records[i].body.copy()
        var canonical_frame = _encode_frame(frame_body^, record_type)
        if source_cursor + len(canonical_frame) > len(source):
            raise "migration: canonical frame exceeds legacy source length"
        for j in range(len(canonical_frame)):
            if canonical_frame[j] != source[source_cursor + j]:
                raise "migration: legacy frame is not byte-canonical"
        source_cursor += len(canonical_frame)
    if source_cursor != len(source):
        raise "migration: parsed frames do not cover the complete source"

    print("migration: source frames canonical")
    var wal = RustWal(destination_path.copy(), UInt64(64 * 1024 * 1024))
    print("migration: staging WAL opened")

    # Resume only from a complete, byte-identical source prefix. This makes
    # retries safe after a process crash between any two record appends.
    var existing_replay = wal.replay()
    print("migration: staging WAL replayed")
    var existing_first_ordinal = existing_replay.first_ordinal()
    var existing_bytes = existing_replay.to_list()
    existing_replay.release()
    if existing_first_ordinal != 0:
        raise "migration: staging WAL has a non-zero starting ordinal"
    if len(existing_bytes) > len(source):
        raise "migration: staging WAL is longer than the legacy source"
    for i in range(len(existing_bytes)):
        if existing_bytes[i] != source[i]:
            raise "migration: staging WAL is not a source prefix"

    var prefix = parse_journal(existing_bytes.copy(), existing_first_ordinal)
    if not prefix.complete or prefix.good_end != len(existing_bytes):
        raise "migration: staging WAL ends inside a legacy frame"

    var appended_records = 0
    for i in range(len(prefix.records), len(original.records)):
        var record_type = UInt16(original.records[i].rtype)
        var frame_body = original.records[i].body.copy()
        var frame = _encode_frame(frame_body^, record_type)
        var ordinal = wal.append(frame^)
        if ordinal != original.records[i].seq:
            raise "migration: Rust WAL ordinal diverges from legacy journal"
        appended_records += 1

    wal.sync()
    print("migration: staging WAL synced")
    # Release the writer lock and verify through a fresh handle. A replay
    # against the still-open writer would not prove restart recovery.
    wal.close()
    print("migration: staging writer closed")
    var verified_wal = RustWal(
        destination_path.copy(), UInt64(64 * 1024 * 1024)
    )
    print("migration: verification WAL opened")
    var final_replay = verified_wal.replay()
    print("migration: verification WAL replayed")
    var final_first_ordinal = final_replay.first_ordinal()
    var final_bytes = final_replay.to_list()
    final_replay.release()
    if final_first_ordinal != 0:
        raise "migration: completed WAL has a non-zero starting ordinal"
    if len(final_bytes) != len(source):
        raise "migration: completed WAL byte length differs from source"
    for i in range(len(source)):
        if final_bytes[i] != source[i]:
            raise "migration: completed WAL bytes differ from source"

    var restored = parse_journal(final_bytes.copy(), final_first_ordinal)
    if not restored.complete or restored.good_end != len(final_bytes):
        raise "migration: completed WAL does not parse completely"
    if len(restored.records) != len(original.records):
        raise "migration: completed WAL record count differs from source"
    for i in range(len(original.records)):
        if restored.records[i].seq != original.records[i].seq:
            raise "migration: completed WAL changed a record ordinal"
        if restored.records[i].rtype != original.records[i].rtype:
            raise "migration: completed WAL changed a record type"
        if len(restored.records[i].body) != len(original.records[i].body):
            raise "migration: completed WAL changed a record body length"
        for j in range(len(original.records[i].body)):
            if restored.records[i].body[j] != original.records[i].body[j]:
                raise "migration: completed WAL changed a record body"

    # Recovery equivalence is the semantic gate: byte equality alone is
    # insufficient if a future parser or materializer changes interpretation.
    var source_for_recovery = parse_journal(source.copy())
    var source_builder = RecoveryBuilder()
    source_builder.apply(source_for_recovery^)
    var source_topology = source_builder.finalize()

    var restored_for_recovery = parse_journal(final_bytes.copy(), final_first_ordinal)
    var restored_builder = RecoveryBuilder()
    restored_builder.apply(restored_for_recovery^)
    var restored_topology = restored_builder.finalize()
    print("migration: semantic parity checked")
    if not _same_topology(source_topology, restored_topology):
        raise "migration: recovered topology differs from legacy source"

    # Release the verification reader/writer handle before returning. The
    # importer is deliberately callable again immediately for idempotent
    # retries; do not make that depend on deferred destructor timing.
    verified_wal.close()
    print("migration: verification WAL closed")

    return LegacyMigrationResult(
        len(original.records),
        len(source),
        appended_records,
    )
