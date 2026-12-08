from std.ffi import c_int, external_call
from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import MessageJournal, parse_journal
from hyrx.testing import check


def exercise_raii(path: String) raises:
    var wal = RustWal(path, UInt64(64))

    var first_frame: List[UInt8] = [
        UInt8(0x48),
        UInt8(0x59),
        UInt8(0x52),
        UInt8(0x58),
    ]
    var second_frame: List[UInt8] = [UInt8(0xAA), UInt8(0xBB)]

    var first_frame_for_append = first_frame.copy()
    var ordinal = wal.append(first_frame_for_append^)
    if ordinal != 0:
        raise "Rust WAL returned the wrong first zero-based ordinal"
    var second_frame_for_append = second_frame.copy()
    ordinal = wal.append(second_frame_for_append^)
    if ordinal != 1:
        raise "Rust WAL returned the wrong second zero-based ordinal"
    wal.sync()

    var replay = wal.replay()
    if replay.length() != 6 or replay.first_ordinal() != 0:
        raise "Mojo replay returned the wrong length or first ordinal"
    var replayed = replay.to_list()
    for i in range(4):
        if replayed[i] != first_frame[i]:
            raise "Mojo replay changed the first opaque journal frame"
    for i in range(2):
        if replayed[4 + i] != second_frame[i]:
            raise "Mojo replay changed the second opaque journal frame"

    var suffix = wal.replay_from(UInt64(1))
    if suffix.first_ordinal() != 1 or suffix.length() != 2:
        raise "checkpoint-filtered replay returned the wrong suffix boundary"
    var suffix_bytes = suffix.to_list()
    if suffix_bytes[0] != UInt8(0xAA) or suffix_bytes[1] != UInt8(0xBB):
        raise "checkpoint-filtered replay changed suffix bytes"

    var empty_suffix = wal.replay_from(UInt64(2))
    if empty_suffix.first_ordinal() != 2 or empty_suffix.length() != 0:
        raise "empty checkpoint suffix did not preserve the next ordinal"

    # Deliberately omit release() and close(): __deinit__ must release all
    # replay buffers and the WAL handle at function scope exit.




def exercise_inner_frame_crc(path: String) raises:
    # Create a real HyrxMQ journal record, then damage its inner CRC while
    # keeping it a complete opaque payload for the Rust WAL.
    var journal = MessageJournal.memory()
    _ = journal.write_queue_declare(
        "ffi-crc-q", True, 32, 0, 0, False, String(""), String("")
    )
    var frame = journal.mem_pages()
    var valid = parse_journal(frame)
    check(valid.complete and len(valid.records) == 1, "inner CRC fixture is valid")

    frame[6] = frame[6] ^ UInt8(0xFF)
    var wal = RustWal(path, UInt64(4096))
    _ = wal.append(frame^)
    wal.sync()

    # Outer WAL replay succeeds: its own framing and CRC are intact. The
    # existing Mojo parser must independently reject the corrupted HyrxMQ
    # record, rather than treating outer integrity as inner integrity.
    var replay = wal.replay()
    var recovered = replay.to_list()
    var parsed = parse_journal(recovered)
    check(not parsed.complete, "inner CRC corruption is rejected")
    check(len(parsed.records) == 0, "inner CRC corruption fabricates no records")
    check(parsed.good_end == 0, "inner CRC failure preserves an empty good prefix")


def main() raises:
    var status = external_call[
        "hyrxmq_persistence_test_directory_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare persistence test directory"

    exercise_raii(String("build/hyrxmq-mojo-direct"))
    exercise_inner_frame_crc(String("build/hyrxmq-mojo-inner-crc"))

    if external_call["hyrxmq_persistence_test_cleanup", c_int]() != 0:
        raise "could not clean persistence test directory"

    print("Direct Mojo/Rust persistence FFI RAII smoke passed")
