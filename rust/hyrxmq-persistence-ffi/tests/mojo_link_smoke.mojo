from std.ffi import c_int, external_call
from std.memory import stack_allocation
from hyrx.core.persistence_ffi import RustWal


def exercise_raii(path: String) raises:
    var wal = RustWal(path, UInt64(64))

    var frame = stack_allocation[4, UInt8]()
    frame[unsafe_offset=0] = UInt8(0x48)
    frame[unsafe_offset=1] = UInt8(0x59)
    frame[unsafe_offset=2] = UInt8(0x52)
    frame[unsafe_offset=3] = UInt8(0x58)

    var ordinal = wal.append(frame, 4)
    if ordinal != 0:
        raise "Rust WAL returned the wrong zero-based ordinal"
    wal.sync()

    var replay = wal.replay()
    if replay.length() != 4 or replay.first_ordinal() != 0:
        raise "Mojo replay returned the wrong length or first ordinal"
    for i in range(4):
        if replay.byte_at(i) != frame[unsafe_offset=i]:
            raise "Mojo replay changed opaque journal bytes"

    # Deliberately omit release() and close(): __deinit__ must release both
    # the replay buffer and WAL handle at function scope exit.


def main() raises:
    var status = external_call[
        "hyrxmq_persistence_test_directory_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare persistence test directory"

    exercise_raii(String("build/hyrxmq-mojo-direct"))

    if external_call["hyrxmq_persistence_test_cleanup", c_int]() != 0:
        raise "could not clean persistence test directory"

    print("Direct Mojo/Rust persistence FFI RAII smoke passed")
