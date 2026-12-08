from std.ffi import c_int, external_call
from hyrx.core.persistence_migration import migrate_legacy_journal
from hyrx.core.storage import FileStorage, RECORD_MSG, SystemFileSystemOps


def main() raises:
    var status = external_call[
        "hyrxmq_persistence_migration_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare legacy migration fixture"

    var ops = SystemFileSystemOps()
    var legacy = FileStorage[SystemFileSystemOps](
        ops^,
        String("build/hyrxmq-persistence-migration/legacy.journal")^,
    )

    for sample in range(3):
        var body = List[UInt8]()
        for i in range(12 + sample * 8):
            body.append(UInt8((sample * 31 + i) & 0xFF))
        _ = legacy.write_bytes(RECORD_MSG(), body^)

    legacy.sync()
    var parent_ops = SystemFileSystemOps()
    parent_ops.sync_parent(
        String("build/hyrxmq-persistence-migration/legacy.journal")
    )
    legacy.close()

    var first = migrate_legacy_journal(
        String("build/hyrxmq-persistence-migration/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if first.record_count != 3 or first.appended_records != 3:
        raise "initial legacy migration imported the wrong record count"
    if first.byte_count <= 0:
        raise "initial legacy migration produced an empty journal"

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
