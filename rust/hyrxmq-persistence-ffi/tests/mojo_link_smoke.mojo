from std.ffi import c_int, external_call
from std.memory import stack_allocation
from hyrx.core.persistence_ffi import RustWal


def main() raises:
    # The C helper only prepares/removes a temporary directory. All WAL
    # operations flow through the reusable Mojo wrapper and directly invoke
    # the Rust C ABI.
    var status = external_call[
        "hyrxmq_persistence_test_directory_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare persistence test directory"

    var wal = RustWal(String("build/hyrxmq-mojo-direct"), UInt64(64))

    var frame = stack_allocation[4, UInt8]()
    frame[0] = UInt8(0x48)
    frame[1] = UInt8(0x59)
    frame[2] = UInt8(0x52)
    frame[3] = UInt8(0x58)

    var ordinal = wal.append(frame, 4)
    if ordinal != 0:
        raise "Rust WAL returned the wrong zero-based ordinal"
    wal.sync()

    var replay = wal.replay()
    if replay.length() != 4 or replay.first_ordinal() != 0:
        raise "Mojo replay returned the wrong length or first ordinal"
    for i in range(4):
        if replay.byte_at(i) != frame[i]:
            raise "Mojo replay changed opaque journal bytes"

    replay.release()
    wal.close()
    if external_call["hyrxmq_persistence_test_cleanup", c_int]() != 0:
        raise "could not clean persistence test directory"

    print("Direct Mojo/Rust persistence FFI wrapper smoke passed")
