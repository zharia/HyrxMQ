# Restartable importer for the legacy headerless HyrxMQ journal.
#
# The source remains untouched. The destination must be a dedicated staging
# WAL directory. Re-running the importer resumes only when the existing WAL
# is an exact, complete prefix of the source stream.

from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import SystemFileSystemOps, _encode_frame, parse_journal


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


def migrate_legacy_journal(
    var source_path: String,
    var destination_path: String,
) raises -> LegacyMigrationResult:
    var ops = SystemFileSystemOps()
    var source = ops.read_all(source_path^)
    var original = parse_journal(source.copy())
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

    var wal = RustWal(destination_path^, UInt64(64 * 1024 * 1024))

    # Resume only from a complete, byte-identical source prefix. This makes
    # retries safe after a process crash between any two record appends.
    var existing_replay = wal.replay()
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

    var final_replay = wal.replay()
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

    return LegacyMigrationResult(
        len(original.records),
        len(source),
        appended_records,
    )
