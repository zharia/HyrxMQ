from std.ffi import c_int, c_size_t, external_call
from std.memory import Layout, alloc, dealloc
from hyrx.core.persistence_migration import migrate_legacy_journal
from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import MessageJournal


def main() raises:
    var status = external_call[
        "hyrxmq_persistence_migration_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare legacy migration fixture"

    # Build a semantically meaningful legacy journal through the existing
    # production journal encoder: declarations, binding, messages and
    # delivery-state tombstones. This exercises RecoveryBuilder parity too.
    var legacy = MessageJournal.memory()
    _ = legacy.write_queue_declare(
        "migration-q", True, 64, 2500, 32, False,
        "migration-dlx", "migration-dead",
    )
    _ = legacy.write_exchange_declare("migration-ex", 1)
    _ = legacy.write_bind("migration-ex", "migration-q", "migration-key", False)
    var first_seq = legacy.write_enqueue(
        "migration-q", "migration-key", UInt16(0),
        List[UInt8](), [UInt8(1), UInt8(2), UInt8(3)], 111,
    )
    _ = legacy.write_redeliver(first_seq)
    var second_seq = legacy.write_enqueue(
        "migration-q", "migration-key-2", UInt16(0),
        [UInt8(0xA0), UInt8(0xA1)], [UInt8(9), UInt8(8)], 222,
    )
    _ = legacy.write_ack(second_seq)
    if first_seq != 3 or second_seq != 5:
        raise "legacy fixture message ordinals are unexpected"
    var legacy_bytes = legacy.mem_pages()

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
    if first.record_count != 7 or first.appended_records != 7:
        raise "initial legacy migration imported the wrong record count"
    if first.byte_count != len(legacy_bytes):
        raise "initial legacy migration changed source byte count"

    # A retry must recognise the already-imported exact source stream and
    # append nothing, rather than duplicating records.
    var retry = migrate_legacy_journal(
        String("build/hyrxmq-persistence-migration/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if retry.record_count != 7 or retry.appended_records != 0:
        raise "legacy migration retry was not idempotent"
    if retry.byte_count != first.byte_count:
        raise "legacy migration retry changed source byte count"

    # Resume from every non-empty complete-record prefix. This models a
    # process interruption after any successful append and before the next.
    for prefix_count in range(1, 7):
        var prefix_path = String(
            "build/hyrxmq-persistence-migration/rust-prefix-"
            + String(prefix_count)
        )
        var partial_wal = RustWal(prefix_path.copy(), UInt64(64 * 1024 * 1024))
        var source_cursor = 0
        for prefix_index in range(prefix_count):
            var body_length = (
                (Int(legacy_bytes[source_cursor]) << 24)
                | (Int(legacy_bytes[source_cursor + 1]) << 16)
                | (Int(legacy_bytes[source_cursor + 2]) << 8)
                | Int(legacy_bytes[source_cursor + 3])
            )
            var frame_length = body_length + 8
            var frame = List[UInt8]()
            for j in range(frame_length):
                frame.append(legacy_bytes[source_cursor + j])
            _ = partial_wal.append(frame^)
            source_cursor += frame_length
        partial_wal.sync()
        partial_wal.close()

        var resumed = migrate_legacy_journal(
            String("build/hyrxmq-persistence-migration/legacy.journal"),
            prefix_path.copy(),
        )
        if (
            resumed.record_count != 7
            or resumed.appended_records != 7 - prefix_count
        ):
            raise "migration did not resume from the exact complete-record prefix"
        var resumed_retry = migrate_legacy_journal(
            String("build/hyrxmq-persistence-migration/legacy.journal"),
            prefix_path.copy(),
        )
        if resumed_retry.appended_records != 0:
            raise "migration retry duplicated records after prefix recovery"

    # A corrupt source must be rejected before the staging WAL is opened or
    # mutated. Restoring the source and retrying must still be an exact no-op.
    var damaged_source = legacy_bytes.copy()
    damaged_source[len(damaged_source) - 1] = (
        damaged_source[len(damaged_source) - 1] ^ UInt8(0x01)
    )
    allocation = alloc(Layout[UInt8](count=len(damaged_source)))
    data_ptr = allocation.unsafe_ptr()
    for i in range(len(damaged_source)):
        data_ptr[unsafe_offset=i] = damaged_source[i]
    status = external_call["hyrxmq_persistence_migration_write_legacy", c_int](
        data_ptr, c_size_t(len(damaged_source))
    )
    dealloc(allocation^)
    if status != 0:
        raise "could not write corrupt legacy fixture"
    var rejected_corrupt_source = False
    try:
        _ = migrate_legacy_journal(
            String("build/hyrxmq-persistence-migration/legacy.journal"),
            String("build/hyrxmq-persistence-migration/rust"),
        )
    except:
        rejected_corrupt_source = True
    if not rejected_corrupt_source:
        raise "migration accepted a legacy source with a corrupt final CRC"

    allocation = alloc(Layout[UInt8](count=len(legacy_bytes)))
    data_ptr = allocation.unsafe_ptr()
    for i in range(len(legacy_bytes)):
        data_ptr[unsafe_offset=i] = legacy_bytes[i]
    status = external_call["hyrxmq_persistence_migration_write_legacy", c_int](
        data_ptr, c_size_t(len(legacy_bytes))
    )
    dealloc(allocation^)
    if status != 0:
        raise "could not restore exact legacy source"
    var after_reject = migrate_legacy_journal(
        String("build/hyrxmq-persistence-migration/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if after_reject.appended_records != 0:
        raise "corrupt-source rejection mutated the staging WAL"

    if external_call["hyrxmq_persistence_migration_cleanup", c_int]() != 0:
        raise "could not clean legacy migration fixture"

    print("Legacy journal migration and idempotent resume smoke passed")
