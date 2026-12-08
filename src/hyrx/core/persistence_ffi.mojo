# HyrxMQ's narrow Mojo binding to the Rust WAL C ABI.
#
# The Rust library owns physical WAL framing and segment files. This module
# exposes only opaque-frame operations; HyrxMQ continues to own journal
# encoding, global ordinals, checkpoints, recovery materialisation, and broker
# error mapping.
#
# Handles and replay buffers are RAII-managed. Explicit close/release remain
# available when callers need to end ownership earlier.

from std.ffi import c_int, c_size_t, external_call
from std.memory import Layout, Pointer, alloc, dealloc, stack_allocation


struct RustWalReplay(Movable):
    var _bytes: Pointer[UInt8, MutUntrackedOrigin]
    var _length: Int
    var _first_ordinal: UInt64
    var _released: Bool

    def __init__(
        out self,
        bytes: Pointer[UInt8, MutUntrackedOrigin],
        length: Int,
        first_ordinal: UInt64,
    ):
        self._bytes = bytes
        self._length = length
        self._first_ordinal = first_ordinal
        self._released = False

    def __deinit__(deinit self):
        if not self._released:
            external_call["hyrx_wal_free_buffer", NoneType](
                self._bytes, c_size_t(self._length)
            )

    def length(ref self) -> Int:
        return self._length

    def first_ordinal(ref self) -> UInt64:
        return self._first_ordinal

    def byte_at(ref self, index: Int) raises -> UInt8:
        if self._released:
            raise "persistence: replay buffer has been released"
        if index < 0 or index >= self._length:
            raise "persistence: replay byte index is out of range"
        return self._bytes[unsafe_offset=index]

    def to_list(ref self) raises -> List[UInt8]:
        if self._released:
            raise "persistence: replay buffer has been released"
        var output = List[UInt8]()
        for i in range(self._length):
            output.append(self._bytes[unsafe_offset=i])
        return output^

    def release(mut self):
        if not self._released:
            external_call["hyrx_wal_free_buffer", NoneType](
                self._bytes, c_size_t(self._length)
            )
            self._released = True


struct RustWal(Movable):
    var _handle: Pointer[UInt8, MutUntrackedOrigin]
    var _open: Bool

    def __init__(out self):
        # Non-null sentinel; never dereferenced while _open is false.
        self._handle = Pointer[UInt8, MutUntrackedOrigin](unsafe_from_address=1)
        self._open = False

    def __init__(
        out self,
        var path: String,
        segment_limit_bytes: UInt64 = UInt64(0),
    ) raises:
        if len(path.as_bytes()) >= 4096:
            raise "persistence: WAL path exceeds 4095 bytes"
        var path_bytes = path.as_bytes()
        var path_ptr = stack_allocation[4096, UInt8]()
        for i in range(len(path_bytes)):
            path_ptr[unsafe_offset=i] = path_bytes[i]
        path_ptr[unsafe_offset=len(path_bytes)] = 0

        var handle_slot = stack_allocation[
            1, Pointer[UInt8, MutUntrackedOrigin]
        ]()
        var status = external_call["hyrx_wal_open", c_int](
            path_ptr,
            segment_limit_bytes,
            handle_slot.unsafe_bitcast[NoneType](),
        )
        if status != 0:
            raise "persistence: Rust WAL open failed"
        self._handle = handle_slot[unsafe_offset=0]
        self._open = True

    def __deinit__(deinit self):
        if self._open:
            external_call["hyrx_wal_close", NoneType](self._handle)

    def append(
        mut self,
        bytes: Pointer[UInt8, _],
        length: Int,
    ) raises -> UInt64:
        if not self._open:
            raise "persistence: append on a closed Rust WAL"
        if length < 0:
            raise "persistence: negative append length"
        var ordinal_slot = stack_allocation[1, UInt64]()
        var status = external_call["hyrx_wal_append", c_int](
            self._handle,
            bytes,
            c_size_t(length),
            ordinal_slot.unsafe_bitcast[NoneType](),
        )
        if status != 0:
            self.close()
            raise "persistence: Rust WAL append failed; handle closed"
        return ordinal_slot[unsafe_offset=0]

    def append(mut self, var bytes: List[UInt8]) raises -> UInt64:
        if not self._open:
            raise "persistence: append on a closed Rust WAL"
        var length = len(bytes)
        var allocation = alloc(Layout[UInt8](count=length))
        var data_ptr = allocation.unsafe_ptr()
        for i in range(length):
            data_ptr[unsafe_offset=i] = bytes[i]
        var ordinal_slot = stack_allocation[1, UInt64]()
        var status = external_call["hyrx_wal_append", c_int](
            self._handle,
            data_ptr,
            c_size_t(length),
            ordinal_slot.unsafe_bitcast[NoneType](),
        )
        dealloc(allocation^)
        if status != 0:
            self.close()
            raise "persistence: Rust WAL append failed; handle closed"
        return ordinal_slot[unsafe_offset=0]

    def sync(mut self) raises:
        if not self._open:
            raise "persistence: sync on a closed Rust WAL"
        var status = external_call["hyrx_wal_sync", c_int](self._handle)
        if status != 0:
            self.close()
            raise "persistence: Rust WAL sync failed; handle closed"

    def reclaim_prefix(
        mut self,
        checkpoint_next_ordinal: UInt64,
    ) raises -> Int:
        """Durably remove only WAL segments covered by a committed checkpoint.

        The checkpoint's next ordinal is exclusive: WAL entry IDs up to and
        including that value are covered. The newest segment remains active.
        """
        if not self._open:
            raise "persistence: reclaim on a closed Rust WAL"
        var deleted_slot = stack_allocation[1, c_size_t]()
        var status = external_call["hyrx_wal_reclaim_prefix", c_int](
            self._handle,
            checkpoint_next_ordinal,
            deleted_slot.unsafe_bitcast[NoneType](),
        )
        if status != 0:
            raise "persistence: Rust WAL prefix reclamation failed"
        return Int(deleted_slot[unsafe_offset=0])

    def replay(mut self) raises -> RustWalReplay:
        return self.replay_from(UInt64(0))

    def replay_from(
        mut self,
        minimum_ordinal: UInt64,
    ) raises -> RustWalReplay:
        if not self._open:
            raise "persistence: replay on a closed Rust WAL"
        var bytes_slot = stack_allocation[
            1, Pointer[UInt8, MutUntrackedOrigin]
        ]()
        var length_slot = stack_allocation[1, c_size_t]()
        var first_ordinal_slot = stack_allocation[1, UInt64]()
        var status = external_call["hyrx_wal_replay_from", c_int](
            self._handle,
            minimum_ordinal,
            bytes_slot.unsafe_bitcast[NoneType](),
            length_slot.unsafe_bitcast[NoneType](),
            first_ordinal_slot.unsafe_bitcast[NoneType](),
        )
        if status != 0:
            self.close()
            raise "persistence: Rust WAL replay failed; handle closed"
        return RustWalReplay(
            bytes_slot[unsafe_offset=0],
            Int(length_slot[unsafe_offset=0]),
            first_ordinal_slot[unsafe_offset=0],
        )

    def close(mut self):
        if self._open:
            external_call["hyrx_wal_close", NoneType](self._handle)
            self._open = False
