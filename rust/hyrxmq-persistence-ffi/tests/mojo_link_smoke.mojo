from std.ffi import c_int, external_call
from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import MessageJournal, parse_journal
from hyrx.testing import check


def exercise_raii(path: String) raises:
    var wal = RustWal(path, UInt64(64))

    var frame: List[UInt8] = [
        UInt8(0x48),
        UInt8(0x59),
        UInt8(0x52),
        UInt8(0x58),
    ]
    var expected = frame.copy()

    var ordinal = wal.append(frame^)
    if ordinal != 0:
        raise "Rust WAL returned the wrong zero-based ordinal"
    wal.sync()

    var replay = wal.replay()
    if replay.length() != 4 or replay.first_ordinal() != 0:
        raise "Mojo replay returned the wrong length or first ordinal"
    var replayed = replay.to_list()
    for i in range(4):
        if replayed[i] != expected[i]:
            raise "Mojo replay changed opaque journal bytes"

    # Deliberately omit release() and close(): __deinit__ must release both
    # the replay buffer and WAL handle at function scope exit.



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
