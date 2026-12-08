from std.ffi import c_int, c_size_t, external_call
from std.memory import Layout, alloc, dealloc
from hyrx.core.persistence_migration import migrate_legacy_journal
from hyrx.core.storage import RECORD_MSG, _encode_frame


def main() raises:
    var status = external_call[
        "hyrxmq_persistence_migration_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare legacy migration fixture"

    var legacy_bytes = List[UInt8]()
    for sample in range(3):
        var body = List[UInt8]()
        for i in range(12 + sample * 8):
            body.append(UInt8((sample * 31 + i) & 0xFF))
        var frame = _encode_frame(body^, RECORD_MSG())
        for i in range(len(frame)):
            legacy_bytes.append(frame[i])

    var allocation = alloc(Layout[UInt8](count=len(legacy_bytes)))
    var data_ptr = allocation.unsafe_ptr()
    for i in range(len(legacy_bytes)):
        data_ptr[unsafe_offset=i] = legacy_bytes[i]
    status = external_call["hyrxmq_persistence_migration_write_legacy", c_int](
        data_ptr, c_size_t(len(legacy_bytes))
    )
    dealloc(allocation^)
    if status != 0:
        raise "could not write legacy journal fixture"

    var first = migrate_legacy_journal(
        String("build/hyrxmq-persistence-migration/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if first.record_count != 3 or first.appended_records != 3:
        raise "initial legacy migration imported the wrong record count"
    if first.byte_count != len(legacy_bytes):
        raise "initial legacy migration changed source byte count"

    # A retry must recognise the already-imported exact source stream and
    # append nothing, rather than duplicating records.
    var retry = migrate_legacy_journal(
        String("build/hyrxmq-persistence-migration/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if retry.record_count != 3 or retry.appended_records != 0:
        raise "legacy migration retry was not idempotent"
    if retry.byte_count != first.byte_count:
        raise "legacy migration retry changed source byte count"

    if external_call["hyrxmq_persistence_migration_cleanup", c_int]() != 0:
        raise "could not clean legacy migration fixture"

    print("Legacy journal migration and idempotent resume smoke passed")
