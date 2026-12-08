from std.ffi import c_int, c_size_t, external_call
from std.memory import UnsafePointer, MutUntrackedOrigin, stack_allocation


def main() raises:
    # The C helper only creates/removes an isolated directory. All WAL
    # operations below call the Rust C ABI directly from Mojo.
    var directory = external_call[
        "hyrxmq_persistence_test_directory",
        UnsafePointer[UInt8, MutUntrackedOrigin],
    ]()
    if directory == UnsafePointer[UInt8, MutUntrackedOrigin]():
        raise "could not create persistence test directory"

    var handle_slot = stack_allocation[1, UnsafePointer[UInt8, MutUntrackedOrigin]]()
    var status = external_call["hyrx_wal_open", c_int](
        directory, UInt64(64), handle_slot.unsafe_bitcast[NoneType]()
    )
    if status != 0:
        raise "hyrx_wal_open failed from Mojo"
    var handle = handle_slot[0]

    var frame = stack_allocation[4, UInt8]()
    frame[0] = UInt8(0x48)
    frame[1] = UInt8(0x59)
    frame[2] = UInt8(0x52)
    frame[3] = UInt8(0x58)
    var ordinal_slot = stack_allocation[1, UInt64]()
    status = external_call["hyrx_wal_append", c_int](
        handle, frame, c_size_t(4), ordinal_slot.unsafe_bitcast[NoneType]()
    )
    if status != 0 or ordinal_slot[0] != 0:
        raise "hyrx_wal_append failed or returned the wrong ordinal"

    status = external_call["hyrx_wal_sync", c_int](handle)
    if status != 0:
        raise "hyrx_wal_sync failed from Mojo"

    var replay_slot = stack_allocation[1, UnsafePointer[UInt8, MutUntrackedOrigin]]()
    var replay_length_slot = stack_allocation[1, c_size_t]()
    var first_ordinal_slot = stack_allocation[1, UInt64]()
    status = external_call["hyrx_wal_replay", c_int](
        handle,
        replay_slot.unsafe_bitcast[NoneType](),
        replay_length_slot.unsafe_bitcast[NoneType](),
        first_ordinal_slot.unsafe_bitcast[NoneType](),
    )
    if status != 0:
        raise "hyrx_wal_replay failed from Mojo"

    var replayed = replay_slot[0]
    if replay_length_slot[0] != c_size_t(4) or first_ordinal_slot[0] != 0:
        raise "Mojo replay returned the wrong length or first ordinal"
    for i in range(4):
        if replayed[i] != frame[i]:
            raise "Mojo replay changed opaque journal bytes"

    external_call["hyrx_wal_free_buffer", NoneType](
        replayed, replay_length_slot[0]
    )
    external_call["hyrx_wal_close", NoneType](handle)
    if external_call["hyrxmq_persistence_test_cleanup", c_int]() != 0:
        raise "could not clean persistence test directory"

    print("Direct Mojo/Rust persistence FFI smoke passed")
