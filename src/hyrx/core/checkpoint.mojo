# Versioned HyrxMQ topology checkpoint codec.
#
# This module deliberately knows nothing about the physical Rust WAL. It
# serializes the complete RecoveryBuilder materialization plus the global
# next journal ordinal. Durable sidecar publication is a separate layer.

from std.collections import List, Dict

from hyrx.core.storage import (
    RecoveredTopology,
    RecoveredExchange,
    RecoveredQueue,
    RecoveredBinding,
    RecoveredMessage,
    FileSystemOps,
    _put_u16,
    _put_u32,
    _put_u64,
    _crc32,
)


def CHECKPOINT_VERSION() -> Int:
    return 1


def CHECKPOINT_MAX_BYTES() -> Int:
    return 268435456  # 256 MiB


def CHECKPOINT_MAX_COLLECTION_ITEMS() -> Int:
    return 1000000


def CHECKPOINT_MAX_FIELD_BYTES() -> Int:
    return 67108864  # 64 MiB


def CHECKPOINT_MAX_STRING_BYTES() -> Int:
    return 65535


struct CheckpointSnapshot(Movable):
    var generation: UInt64
    var next_ordinal: UInt64
    var topology: RecoveredTopology

    def __init__(
        out self,
        generation: UInt64,
        next_ordinal: UInt64,
        var topology: RecoveredTopology,
    ):
        self.generation = generation
        self.next_ordinal = next_ordinal
        self.topology = topology^

    def take_topology(mut self) -> RecoveredTopology:
        """Move out the topology while leaving a valid empty field behind."""
        var topology = self.topology^
        self.topology = RecoveredTopology()
        return topology^


def _checkpoint_put_string(mut out: List[UInt8], value: String) raises:
    var bytes = value.as_bytes()
    var n = len(bytes)
    if n > CHECKPOINT_MAX_STRING_BYTES():
        raise "checkpoint: string exceeds the format limit"
    _put_u16(out, UInt16(n))
    for i in range(n):
        out.append(bytes[i])


def _checkpoint_put_bytes(mut out: List[UInt8], ref bytes: List[UInt8]) raises:
    if len(bytes) > CHECKPOINT_MAX_FIELD_BYTES():
        raise "checkpoint: byte field exceeds the format limit"
    _put_u32(out, UInt32(len(bytes)))
    for i in range(len(bytes)):
        out.append(bytes[i])


def _checkpoint_read_u8(ref src: List[UInt8], mut pos: Int) raises -> UInt8:
    if pos < 0 or pos >= len(src):
        raise "checkpoint: truncated u8 field"
    var value = src[pos]
    pos += 1
    return value


def _checkpoint_read_u16(ref src: List[UInt8], mut pos: Int) raises -> UInt16:
    if pos < 0 or pos + 2 > len(src):
        raise "checkpoint: truncated u16 field"
    var value = UInt16((Int(src[pos]) << 8) | Int(src[pos + 1]))
    pos += 2
    return value


def _checkpoint_read_u32(ref src: List[UInt8], mut pos: Int) raises -> UInt32:
    if pos < 0 or pos + 4 > len(src):
        raise "checkpoint: truncated u32 field"
    var value = UInt32(
        (Int(src[pos]) << 24)
        | (Int(src[pos + 1]) << 16)
        | (Int(src[pos + 2]) << 8)
        | Int(src[pos + 3])
    )
    pos += 4
    return value


def _checkpoint_read_u64(ref src: List[UInt8], mut pos: Int) raises -> UInt64:
    if pos < 0 or pos + 8 > len(src):
        raise "checkpoint: truncated u64 field"
    var value = UInt64(0)
    for i in range(8):
        value = (value << 8) | UInt64(Int(src[pos + i]))
    pos += 8
    return value


def _checkpoint_read_string(ref src: List[UInt8], mut pos: Int) raises -> String:
    var n = Int(_checkpoint_read_u16(src, pos))
    if n > CHECKPOINT_MAX_STRING_BYTES() or pos + n > len(src):
        raise "checkpoint: invalid or truncated string"
    var value = String()
    for i in range(n):
        value.append(Codepoint(src[pos + i]))
    pos += n
    return value^


def _checkpoint_read_bytes(
    ref src: List[UInt8],
    mut pos: Int,
) raises -> List[UInt8]:
    var n = Int(_checkpoint_read_u32(src, pos))
    if n > CHECKPOINT_MAX_FIELD_BYTES() or pos + n > len(src):
        raise "checkpoint: invalid or truncated byte field"
    var value = List[UInt8]()
    for i in range(n):
        value.append(src[pos + i])
    pos += n
    return value^


def _checkpoint_validate_topology(
    ref topology: RecoveredTopology,
    next_ordinal: UInt64,
) raises:
    if (
        len(topology.exchanges) > CHECKPOINT_MAX_COLLECTION_ITEMS()
        or len(topology.queues) > CHECKPOINT_MAX_COLLECTION_ITEMS()
        or len(topology.bindings) > CHECKPOINT_MAX_COLLECTION_ITEMS()
    ):
        raise "checkpoint: collection exceeds the format limit"
    if topology.recovered_messages < 0 or topology.removed_total < 0:
        raise "checkpoint: negative recovery counter"

    var exchange_names = Dict[String, Bool]()
    for i in range(len(topology.exchanges)):
        if topology.exchanges[i].name in exchange_names:
            raise "checkpoint: duplicate exchange identity"
        exchange_names[topology.exchanges[i].name] = True

    var queue_names = Dict[String, Bool]()
    var message_ordinals = Dict[UInt64, Bool]()
    var live_count = 0
    for i in range(len(topology.queues)):
        if topology.queues[i].name in queue_names:
            raise "checkpoint: duplicate queue identity"
        queue_names[topology.queues[i].name] = True
        if (
            topology.queues[i].capacity < 0
            or topology.queues[i].ttl_ms < 0
            or topology.queues[i].max_length < 0
        ):
            raise "checkpoint: negative queue configuration value"
        if len(topology.queues[i].msgs) > CHECKPOINT_MAX_COLLECTION_ITEMS():
            raise "checkpoint: queue message count exceeds the format limit"
        live_count += len(topology.queues[i].msgs)
        if live_count > CHECKPOINT_MAX_COLLECTION_ITEMS():
            raise "checkpoint: live message count exceeds the format limit"
        for j in range(len(topology.queues[i].msgs)):
            if topology.queues[i].msgs[j].seq >= next_ordinal:
                raise "checkpoint: live message ordinal is not below next_ordinal"
            if topology.queues[i].msgs[j].seq in message_ordinals:
                raise "checkpoint: duplicate live message ordinal"
            message_ordinals[topology.queues[i].msgs[j].seq] = True
            if (
                topology.queues[i].msgs[j].stamp_ns < 0
                or topology.queues[i].msgs[j].bumps < 0
            ):
                raise "checkpoint: negative message recovery field"
            if (
                len(topology.queues[i].msgs[j].prop_bytes)
                    > CHECKPOINT_MAX_FIELD_BYTES()
                or len(topology.queues[i].msgs[j].payload)
                    > CHECKPOINT_MAX_FIELD_BYTES()
            ):
                raise "checkpoint: message byte field exceeds the format limit"


def encode_checkpoint(ref snapshot: CheckpointSnapshot) raises -> List[UInt8]:
    _checkpoint_validate_topology(snapshot.topology, snapshot.next_ordinal)
    var out = List[UInt8]()

    # Fixed 64-byte header before the trailing CRC.
    for b in String("HYRXCKP1").as_bytes():
        out.append(b)
    _put_u16(out, UInt16(CHECKPOINT_VERSION()))
    _put_u16(out, UInt16(0))  # reserved flags; unknown flags fail closed
    _put_u64(out, snapshot.generation)
    _put_u64(out, snapshot.next_ordinal)
    _put_u64(out, UInt64(snapshot.topology.recovered_messages))
    _put_u64(out, UInt64(snapshot.topology.removed_total))
    out.append(UInt8(1 if snapshot.topology.tail_truncated else 0))
    for _ in range(7):
        out.append(UInt8(0))
    _put_u32(out, UInt32(len(snapshot.topology.exchanges)))
    _put_u32(out, UInt32(len(snapshot.topology.queues)))
    _put_u32(out, UInt32(len(snapshot.topology.bindings)))

    for i in range(len(snapshot.topology.exchanges)):
        _checkpoint_put_string(out, snapshot.topology.exchanges[i].name)
        if snapshot.topology.exchanges[i].type_code < 0:
            raise "checkpoint: negative exchange type code"
        _put_u32(out, UInt32(snapshot.topology.exchanges[i].type_code))

    for i in range(len(snapshot.topology.queues)):
        _checkpoint_put_string(out, snapshot.topology.queues[i].name)
        out.append(UInt8(1 if snapshot.topology.queues[i].durable else 0))
        _put_u64(out, UInt64(snapshot.topology.queues[i].capacity))
        _put_u64(out, UInt64(snapshot.topology.queues[i].ttl_ms))
        _put_u64(out, UInt64(snapshot.topology.queues[i].max_length))
        out.append(
            UInt8(1 if snapshot.topology.queues[i].overflow_reject else 0)
        )
        _checkpoint_put_string(out, snapshot.topology.queues[i].dlx)
        _checkpoint_put_string(out, snapshot.topology.queues[i].dlrk)
        _put_u32(out, UInt32(len(snapshot.topology.queues[i].msgs)))
        for j in range(len(snapshot.topology.queues[i].msgs)):
            _put_u64(out, snapshot.topology.queues[i].msgs[j].seq)
            _checkpoint_put_string(
                out, snapshot.topology.queues[i].msgs[j].routing_key
            )
            _put_u16(out, snapshot.topology.queues[i].msgs[j].prop_flags)
            _checkpoint_put_bytes(
                out, snapshot.topology.queues[i].msgs[j].prop_bytes
            )
            _checkpoint_put_bytes(
                out, snapshot.topology.queues[i].msgs[j].payload
            )
            _put_u64(
                out, UInt64(snapshot.topology.queues[i].msgs[j].stamp_ns)
            )
            _put_u32(out, UInt32(snapshot.topology.queues[i].msgs[j].bumps))

    for i in range(len(snapshot.topology.bindings)):
        _checkpoint_put_string(out, snapshot.topology.bindings[i].exchange)
        _checkpoint_put_string(out, snapshot.topology.bindings[i].destination)
        _checkpoint_put_string(out, snapshot.topology.bindings[i].routing_key)
        out.append(UInt8(1 if snapshot.topology.bindings[i].e2e else 0))

    if len(out) + 4 > CHECKPOINT_MAX_BYTES():
        raise "checkpoint: encoded snapshot exceeds the format limit"
    var crc_input = out.copy()
    var checksum = _crc32(crc_input^)
    _put_u32(out, checksum)
    return out^


def _read_checkpoint_file[Ops: FileSystemOps](
    mut ops: Ops,
    var path: String,
) raises -> CheckpointSnapshot:
    var encoded = ops.read_all(path^)
    return decode_checkpoint(encoded^)


def write_checkpoint_atomic[Ops: FileSystemOps](
    mut ops: Ops,
    var base_path: String,
    ref snapshot: CheckpointSnapshot,
) raises:
    """Durably publish one versioned checkpoint sidecar with a backup slot.

    The temporary file is synced before publication. The current committed
    sidecar is first moved to a durable .previous slot; only after the new
    sidecar is renamed and its parent directory synced may the backup be
    removed. A failure at any boundary leaves either the old or new complete
    snapshot available, and never authorises WAL reclamation.
    """
    var checkpoint_path = base_path.copy() + ".checkpoint"
    var previous_path = base_path.copy() + ".checkpoint.previous"
    var temporary_path = (
        base_path.copy()
        + ".checkpoint."
        + String(snapshot.generation)
        + ".tmp"
    )

    var encoded = encode_checkpoint(snapshot)
    # Refuse to publish bytes that do not pass our own strict decoder.
    _ = decode_checkpoint(encoded.copy())

    # Resolve a prior interrupted publication. If both files exist, the
    # current file can only have reached that state after its parent sync;
    # the previous slot is then stale. If current is absent or corrupt, the
    # previous slot is the rollback authority because the failed writer never
    # returned and therefore could not have reclaimed WAL segments.
    var has_current = ops.exists(checkpoint_path.copy())
    var has_previous = ops.exists(previous_path.copy())
    if has_current:
        var current_valid = False
        try:
            _ = _read_checkpoint_file(ops, checkpoint_path.copy())
            current_valid = True
        except:
            if not has_previous:
                raise
            # The new current sidecar was not committed. Restore the previous
            # checkpoint before beginning another publication attempt.
            _ = _read_checkpoint_file(ops, previous_path.copy())
            ops.rename(previous_path.copy(), checkpoint_path.copy())
            ops.sync_parent(checkpoint_path.copy())
        if current_valid and has_previous:
            # Current is valid and could only coexist with previous after its
            # parent sync. The backup is now stale and may be removed.
            ops.remove(previous_path.copy())
            ops.sync_parent(checkpoint_path.copy())
    elif has_previous:
        _ = _read_checkpoint_file(ops, previous_path.copy())
        ops.rename(previous_path.copy(), checkpoint_path.copy())
        ops.sync_parent(checkpoint_path.copy())

    if ops.exists(temporary_path.copy()):
        ops.remove(temporary_path.copy())

    var handle = ops.open_append(temporary_path.copy())
    try:
        ops.append(handle, encoded^)
        ops.sync(handle)
    except:
        ops.close(handle)
        if ops.exists(temporary_path.copy()):
            try:
                ops.remove(temporary_path.copy())
            except:
                pass
        raise
    ops.close(handle)

    if ops.exists(checkpoint_path.copy()):
        # Preserve the old committed checkpoint before replacing it.
        if ops.exists(previous_path.copy()):
            ops.remove(previous_path.copy())
        ops.rename(checkpoint_path.copy(), previous_path.copy())
        ops.sync_parent(previous_path.copy())

    # If this rename fails, the previous slot remains the recovery authority.
    ops.rename(temporary_path.copy(), checkpoint_path.copy())

    # This directory sync is the checkpoint commit point. The previous slot
    # remains available until the new checkpoint entry is confirmed durable.
    ops.sync_parent(checkpoint_path.copy())

    if ops.exists(previous_path.copy()):
        ops.remove(previous_path.copy())
        ops.sync_parent(checkpoint_path.copy())


def read_checkpoint[Ops: FileSystemOps](
    mut ops: Ops,
    var base_path: String,
) raises -> CheckpointSnapshot:
    var checkpoint_path = base_path.copy() + ".checkpoint"
    var previous_path = base_path.copy() + ".checkpoint.previous"
    if ops.exists(checkpoint_path.copy()):
        try:
            return _read_checkpoint_file(ops, checkpoint_path^)
        except:
            if ops.exists(previous_path.copy()):
                return _read_checkpoint_file(ops, previous_path^)
            raise
    if ops.exists(previous_path.copy()):
        return _read_checkpoint_file(ops, previous_path^)
    raise "checkpoint: no committed checkpoint sidecar exists"


def decode_checkpoint(var encoded: List[UInt8]) raises -> CheckpointSnapshot:
    if len(encoded) < 68 or len(encoded) > CHECKPOINT_MAX_BYTES():
        raise "checkpoint: invalid encoded snapshot length"

    var stored_crc_pos = len(encoded) - 4
    var stored_crc = UInt32(
        (Int(encoded[stored_crc_pos]) << 24)
        | (Int(encoded[stored_crc_pos + 1]) << 16)
        | (Int(encoded[stored_crc_pos + 2]) << 8)
        | Int(encoded[stored_crc_pos + 3])
    )
    var crc_input = List[UInt8]()
    for i in range(stored_crc_pos):
        crc_input.append(encoded[i])
    if _crc32(crc_input^) != stored_crc:
        raise "checkpoint: CRC mismatch"

    var pos = 0
    var magic = String()
    for _ in range(8):
        magic.append(Codepoint(_checkpoint_read_u8(encoded, pos)))
    if magic != "HYRXCKP1":
        raise "checkpoint: invalid magic"
    if Int(_checkpoint_read_u16(encoded, pos)) != CHECKPOINT_VERSION():
        raise "checkpoint: unsupported format version"
    if _checkpoint_read_u16(encoded, pos) != UInt16(0):
        raise "checkpoint: unknown format flags"

    var generation = _checkpoint_read_u64(encoded, pos)
    var next_ordinal = _checkpoint_read_u64(encoded, pos)
    var recovered = _checkpoint_read_u64(encoded, pos)
    var removed = _checkpoint_read_u64(encoded, pos)
    if (
        recovered > UInt64(0x7FFFFFFFFFFFFFFF)
        or removed > UInt64(0x7FFFFFFFFFFFFFFF)
    ):
        raise "checkpoint: recovery counter exceeds runtime range"
    var tail = _checkpoint_read_u8(encoded, pos)
    if tail > UInt8(1):
        raise "checkpoint: invalid tail-truncated flag"
    for _ in range(7):
        if _checkpoint_read_u8(encoded, pos) != UInt8(0):
            raise "checkpoint: non-zero reserved header byte"

    var exchange_count = Int(_checkpoint_read_u32(encoded, pos))
    var queue_count = Int(_checkpoint_read_u32(encoded, pos))
    var binding_count = Int(_checkpoint_read_u32(encoded, pos))
    if (
        exchange_count > CHECKPOINT_MAX_COLLECTION_ITEMS()
        or queue_count > CHECKPOINT_MAX_COLLECTION_ITEMS()
        or binding_count > CHECKPOINT_MAX_COLLECTION_ITEMS()
    ):
        raise "checkpoint: collection exceeds the format limit"

    var topology = RecoveredTopology()
    topology.recovered_messages = Int(recovered)
    topology.removed_total = Int(removed)
    topology.tail_truncated = tail != UInt8(0)

    for _ in range(exchange_count):
        var name = _checkpoint_read_string(encoded, pos)
        var type_code = Int(_checkpoint_read_u32(encoded, pos))
        topology.exchanges.append(RecoveredExchange(name^, type_code))

    for _ in range(queue_count):
        var name = _checkpoint_read_string(encoded, pos)
        var durable = _checkpoint_read_u8(encoded, pos)
        if durable > UInt8(1):
            raise "checkpoint: invalid queue durable flag"
        var capacity = _checkpoint_read_u64(encoded, pos)
        var ttl_ms = _checkpoint_read_u64(encoded, pos)
        var max_length = _checkpoint_read_u64(encoded, pos)
        if (
            capacity > UInt64(0x7FFFFFFFFFFFFFFF)
            or ttl_ms > UInt64(0x7FFFFFFFFFFFFFFF)
            or max_length > UInt64(0x7FFFFFFFFFFFFFFF)
        ):
            raise "checkpoint: queue configuration exceeds runtime range"
        var overflow = _checkpoint_read_u8(encoded, pos)
        if overflow > UInt8(1):
            raise "checkpoint: invalid queue overflow flag"
        var dlx = _checkpoint_read_string(encoded, pos)
        var dlrk = _checkpoint_read_string(encoded, pos)
        var message_count = Int(_checkpoint_read_u32(encoded, pos))
        if message_count > CHECKPOINT_MAX_COLLECTION_ITEMS():
            raise "checkpoint: queue message count exceeds the format limit"
        var q = RecoveredQueue(
            name^,
            durable == UInt8(1),
            Int(capacity),
            Int(ttl_ms),
            Int(max_length),
            overflow == UInt8(1),
            dlx^,
            dlrk^,
        )
        for _ in range(message_count):
            var seq = _checkpoint_read_u64(encoded, pos)
            var routing_key = _checkpoint_read_string(encoded, pos)
            var prop_flags = _checkpoint_read_u16(encoded, pos)
            var prop_bytes = _checkpoint_read_bytes(encoded, pos)
            var payload = _checkpoint_read_bytes(encoded, pos)
            var stamp = _checkpoint_read_u64(encoded, pos)
            if stamp > UInt64(0x7FFFFFFFFFFFFFFF):
                raise "checkpoint: message timestamp exceeds runtime range"
            var bumps = _checkpoint_read_u32(encoded, pos)
            var msg = RecoveredMessage(
                seq,
                routing_key^,
                prop_flags,
                prop_bytes^,
                payload^,
                Int(stamp),
            )
            msg.bumps = Int(bumps)
            q.msgs.append(msg^)
        topology.queues.append(q^)

    for _ in range(binding_count):
        var exchange = _checkpoint_read_string(encoded, pos)
        var destination = _checkpoint_read_string(encoded, pos)
        var routing_key = _checkpoint_read_string(encoded, pos)
        var e2e = _checkpoint_read_u8(encoded, pos)
        if e2e > UInt8(1):
            raise "checkpoint: invalid binding E2E flag"
        topology.bindings.append(
            RecoveredBinding(exchange^, destination^, routing_key^, e2e == UInt8(1))
        )

    if pos != stored_crc_pos:
        raise "checkpoint: trailing or unparsed bytes"
    _checkpoint_validate_topology(topology, next_ordinal)
    return CheckpointSnapshot(generation, next_ordinal, topology^)
