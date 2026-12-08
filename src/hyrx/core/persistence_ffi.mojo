# HyrxMQ's narrow Mojo binding to the Rust WAL C ABI.
#
# The Rust library owns physical WAL framing and segment files. This module
# exposes only opaque-frame operations; HyrxMQ continues to own journal
# encoding, global ordinals, checkpoints, recovery materialisation, and broker
# error mapping.
#
# Handles and replay buffers are explicitly released. Do not let either
# pointer escape its owning wrapper.

from std.ffi import c_int, c_size_t, external_call
from std.memory import UnsafePointer, stack_allocation


def _persistence_path(var path: String) raises -> UnsafePointer[UInt8, MutUntrackedOrigin]:
    if len(path.as_bytes()) >= 4096:
        raise "persistence: WAL path exceeds 4095 bytes"
    var source = path.as_bytes()
    var buffer = stack_allocation[4096, UInt8]()
    for i in range(len(source)):
        buffer[i] = source[i]
    buffer[len(source)] = 0
    return buffer


struct RustWalReplay(Movable):
    var _bytes: UnsafePointer[UInt8, MutUntrackedOrigin]
    var _length: Int
    var _first_ordinal: UInt64
    var _released: Bool

    def __init__(
        out self,
        bytes: UnsafePointer[UInt8, MutUntrackedOrigin],
        length: Int,
        first_ordinal: UInt64,
    ):
        self._bytes = bytes
        self._length = length
        self._first_ordinal = first_ordinal
        self._released = False

    def length(ref self) -> Int:
        return self._length

    def first_ordinal(ref self) -> UInt64:
        return self._first_ordinal

    def byte_at(ref self, index: Int) raises -> UInt8:
        if self._released:
            raise "persistence: replay buffer has been released"
        if index < 0 or index >= self._length:
            raise "persistence: replay byte index is out of range"
        return self._bytes[index]

    def release(mut self):
        if not self._released:
            external_call["hyrx_wal_free_buffer", NoneType](
                self._bytes, c_size_t(self._length)
            )
            self._released = True


struct RustWal(Movable):
    var _handle: UnsafePointer[UInt8, MutUntrackedOrigin]
    var _open: Bool

    def __init__(
        out self,
        var path: String,
        segment_limit_bytes: UInt64 = UInt64(0),
    ) raises:
        var path_ptr = _persistence_path(path^)
        var handle_slot = stack_allocation[
            1, UnsafePointer[UInt8, MutUntrackedOrigin]
        ]()
        var status = external_call["hyrx_wal_open", c_int](
            path_ptr,
            segment_limit_bytes,
            handle_slot.unsafe_bitcast[NoneType](),
        )
        if status != 0:
            raise "persistence: Rust WAL open failed"
        self._handle = handle_slot[0]
        self._open = True

    def append(
        mut self,
        bytes: UnsafePointer[UInt8, _],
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
            raise "persistence: Rust WAL append failed"
        return ordinal_slot[0]

    def sync(mut self) raises:
        if not self._open:
            raise "persistence: sync on a closed Rust WAL"
        var status = external_call["hyrx_wal_sync", c_int](self._handle)
        if status != 0:
            raise "persistence: Rust WAL sync failed"

    def replay(mut self) raises -> RustWalReplay:
        if not self._open:
            raise "persistence: replay on a closed Rust WAL"
        var bytes_slot = stack_allocation[
            1, UnsafePointer[UInt8, MutUntrackedOrigin]
        ]()
        var length_slot = stack_allocation[1, c_size_t]()
        var first_ordinal_slot = stack_allocation[1, UInt64]()
        var status = external_call["hyrx_wal_replay", c_int](
            self._handle,
            bytes_slot.unsafe_bitcast[NoneType](),
            length_slot.unsafe_bitcast[NoneType](),
            first_ordinal_slot.unsafe_bitcast[NoneType](),
        )
        if status != 0:
            raise "persistence: Rust WAL replay failed"
        return RustWalReplay(
            bytes_slot[0],
            Int(length_slot[0]),
            first_ordinal_slot[0],
        )

    def close(mut self):
        if self._open:
            external_call["hyrx_wal_close", NoneType](self._handle)
            self._open = False
