from std.ffi import c_int, c_size_t, external_call
from std.memory import Layout, alloc, dealloc
from hyrx.core.persistence_migration import migrate_legacy_journal
from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import (
    MessageJournal,
    RecoveryBuilder,
    RecoveredTopology,
    SystemFileSystemOps,
    parse_journal,
)
from hyrx.core.checkpoint import (
    CheckpointSnapshot,
    encode_checkpoint,
    decode_checkpoint,
    write_checkpoint_atomic,
    read_checkpoint,
)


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
    _ = legacy.write_redeliver(first_seq)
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
        String("build/hyrxmq-persistence-migration-source/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if first.record_count != 8 or first.appended_records != 8:
        raise "initial legacy migration imported the wrong record count"
    if first.byte_count != len(legacy_bytes):
        raise "initial legacy migration changed source byte count"

    # A retry must recognise the already-imported exact source stream and
    # append nothing, rather than duplicating records.
    var retry = migrate_legacy_journal(
        String("build/hyrxmq-persistence-migration-source/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if retry.record_count != 8 or retry.appended_records != 0:
        raise "legacy migration retry was not idempotent"
    if retry.byte_count != first.byte_count:
        raise "legacy migration retry changed source byte count"

    # Resume from every non-empty complete-record prefix. This models a
    # process interruption after any successful append and before the next.
    for prefix_count in range(1, 8):
        var prefix_path = String(
            "build/hyrxmq-persistence-migration/rust-prefix-"
            + String(prefix_count)
        )
        var partial_wal = RustWal(prefix_path.copy(), UInt64(64 * 1024 * 1024))
        var source_cursor = 0
        for _ in range(prefix_count):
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
            String("build/hyrxmq-persistence-migration-source/legacy.journal"),
            prefix_path.copy(),
        )
        if (
            resumed.record_count != 8
            or resumed.appended_records != 8 - prefix_count
        ):
            raise "migration did not resume from the exact complete-record prefix"
        var resumed_retry = migrate_legacy_journal(
            String("build/hyrxmq-persistence-migration-source/legacy.journal"),
            prefix_path.copy(),
        )
        if resumed_retry.appended_records != 0:
            raise "migration retry duplicated records after prefix recovery"

    # A checkpointed RecoveryBuilder must continue applying suffix
    # tombstones against message identities that originated before the
    # checkpoint. The prefix ends after the first message's initial
    # REDELIVER; the suffix adds/ACKs another message and redelivers the
    # checkpoint-resident message again.
    var prefix_bytes = List[UInt8]()
    var suffix_bytes = List[UInt8]()
    var checkpoint_cursor = 0
    for _ in range(5):
        var body_length = (
            (Int(legacy_bytes[checkpoint_cursor]) << 24)
            | (Int(legacy_bytes[checkpoint_cursor + 1]) << 16)
            | (Int(legacy_bytes[checkpoint_cursor + 2]) << 8)
            | Int(legacy_bytes[checkpoint_cursor + 3])
        )
        var frame_length = body_length + 8
        for j in range(frame_length):
            prefix_bytes.append(legacy_bytes[checkpoint_cursor + j])
        checkpoint_cursor += frame_length
    for i in range(checkpoint_cursor, len(legacy_bytes)):
        suffix_bytes.append(legacy_bytes[i])

    var prefix_parsed = parse_journal(prefix_bytes^, UInt64(0))
    var checkpoint_builder = RecoveryBuilder()
    checkpoint_builder.apply(prefix_parsed^)
    var checkpoint_topology = checkpoint_builder.finalize()
    if (
        len(checkpoint_topology.queues) != 1
        or len(checkpoint_topology.queues[0].msgs) != 1
        or checkpoint_topology.queues[0].msgs[0].seq != UInt64(first_seq)
        or checkpoint_topology.queues[0].msgs[0].bumps != 1
    ):
        raise "checkpoint fixture did not preserve its live message state"

    var suffix_parsed = parse_journal(suffix_bytes^, UInt64(5))
    var seeded_builder = RecoveryBuilder()
    seeded_builder.seed(checkpoint_topology^)
    seeded_builder.apply(suffix_parsed^)
    var seeded_topology = seeded_builder.finalize()

    var full_parsed = parse_journal(legacy_bytes^, UInt64(0))
    var full_builder = RecoveryBuilder()
    full_builder.apply(full_parsed^)
    var full_topology = full_builder.finalize()
    if (
        len(seeded_topology.exchanges) != len(full_topology.exchanges)
        or len(seeded_topology.queues) != len(full_topology.queues)
        or len(seeded_topology.bindings) != len(full_topology.bindings)
        or seeded_topology.recovered_messages != full_topology.recovered_messages
        or seeded_topology.removed_total != full_topology.removed_total
    ):
        raise "checkpoint-seeded recovery differs from full journal replay"
    if (
        seeded_topology.queues[0].name != full_topology.queues[0].name
        or seeded_topology.queues[0].durable != full_topology.queues[0].durable
        or seeded_topology.queues[0].capacity != full_topology.queues[0].capacity
        or len(seeded_topology.queues[0].msgs) != 1
        or len(full_topology.queues[0].msgs) != 1
    ):
        raise "checkpoint-seeded queue state differs from full replay"
    if (
        seeded_topology.queues[0].msgs[0].seq
            != full_topology.queues[0].msgs[0].seq
        or seeded_topology.queues[0].msgs[0].routing_key
            != full_topology.queues[0].msgs[0].routing_key
        or seeded_topology.queues[0].msgs[0].prop_flags
            != full_topology.queues[0].msgs[0].prop_flags
        or seeded_topology.queues[0].msgs[0].stamp_ns
            != full_topology.queues[0].msgs[0].stamp_ns
        or seeded_topology.queues[0].msgs[0].bumps
            != full_topology.queues[0].msgs[0].bumps
        or seeded_topology.queues[0].msgs[0].prop_bytes
            != full_topology.queues[0].msgs[0].prop_bytes
        or seeded_topology.queues[0].msgs[0].payload
            != full_topology.queues[0].msgs[0].payload
    ):
        raise "checkpoint-seeded message state differs from full replay"
    if (
        seeded_topology.queues[0].msgs[0].bumps != 2
        or seeded_topology.queues[0].msgs[0].seq != UInt64(first_seq)
    ):
        raise "checkpoint suffix failed to update a pre-existing message"

    # The empty checkpoint has a fixed golden encoding, including the CRC.
    var empty_topology = RecoveredTopology()
    var empty_snapshot = CheckpointSnapshot(
        UInt64(1), UInt64(0), empty_topology^
    )
    var empty_encoded = encode_checkpoint(empty_snapshot)
    var golden = List[UInt8]([
        UInt8(0x48), UInt8(0x59), UInt8(0x52), UInt8(0x58),
        UInt8(0x43), UInt8(0x4B), UInt8(0x50), UInt8(0x31),
        UInt8(0x00), UInt8(0x01), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x01),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0x00), UInt8(0x00), UInt8(0x00), UInt8(0x00),
        UInt8(0xA8), UInt8(0x24), UInt8(0xC7), UInt8(0x22),
    ])
    if len(empty_encoded) != len(golden):
        raise "empty checkpoint golden length changed"
    for i in range(len(golden)):
        if empty_encoded[i] != golden[i]:
            raise "empty checkpoint golden bytes changed"
    var empty_roundtrip = decode_checkpoint(empty_encoded.copy())
    if (
        empty_roundtrip.generation != UInt64(1)
        or empty_roundtrip.next_ordinal != UInt64(0)
        or len(empty_roundtrip.topology.queues) != 0
    ):
        raise "empty checkpoint roundtrip changed header or topology"

    # Round-trip the realistic recovery snapshot, including live message
    # properties, payload, timestamp, redelivery count and global ordinal.
    var full_snapshot = CheckpointSnapshot(
        UInt64(9), UInt64(8), full_topology^
    )
    var full_encoded = encode_checkpoint(full_snapshot)
    var decoded_snapshot = decode_checkpoint(full_encoded.copy())
    if (
        decoded_snapshot.generation != UInt64(9)
        or decoded_snapshot.next_ordinal != UInt64(8)
        or decoded_snapshot.topology.recovered_messages
            != seeded_topology.recovered_messages
        or decoded_snapshot.topology.removed_total
            != seeded_topology.removed_total
        or len(decoded_snapshot.topology.exchanges)
            != len(seeded_topology.exchanges)
        or len(decoded_snapshot.topology.queues)
            != len(seeded_topology.queues)
        or len(decoded_snapshot.topology.bindings)
            != len(seeded_topology.bindings)
    ):
        raise "checkpoint codec changed snapshot header or collection counts"
    if (
        decoded_snapshot.topology.exchanges[0].name
            != seeded_topology.exchanges[0].name
        or decoded_snapshot.topology.exchanges[0].type_code
            != seeded_topology.exchanges[0].type_code
        or decoded_snapshot.topology.bindings[0].exchange
            != seeded_topology.bindings[0].exchange
        or decoded_snapshot.topology.bindings[0].destination
            != seeded_topology.bindings[0].destination
        or decoded_snapshot.topology.bindings[0].routing_key
            != seeded_topology.bindings[0].routing_key
        or decoded_snapshot.topology.bindings[0].e2e
            != seeded_topology.bindings[0].e2e
    ):
        raise "checkpoint codec changed exchange or binding state"
    if (
        decoded_snapshot.topology.queues[0].name
            != seeded_topology.queues[0].name
        or decoded_snapshot.topology.queues[0].durable
            != seeded_topology.queues[0].durable
        or decoded_snapshot.topology.queues[0].capacity
            != seeded_topology.queues[0].capacity
        or decoded_snapshot.topology.queues[0].ttl_ms
            != seeded_topology.queues[0].ttl_ms
        or decoded_snapshot.topology.queues[0].max_length
            != seeded_topology.queues[0].max_length
        or decoded_snapshot.topology.queues[0].overflow_reject
            != seeded_topology.queues[0].overflow_reject
        or decoded_snapshot.topology.queues[0].dlx
            != seeded_topology.queues[0].dlx
        or decoded_snapshot.topology.queues[0].dlrk
            != seeded_topology.queues[0].dlrk
        or len(decoded_snapshot.topology.queues[0].msgs)
            != len(seeded_topology.queues[0].msgs)
    ):
        raise "checkpoint codec changed queue state"
    if (
        decoded_snapshot.topology.queues[0].msgs[0].seq
            != seeded_topology.queues[0].msgs[0].seq
        or decoded_snapshot.topology.queues[0].msgs[0].routing_key
            != seeded_topology.queues[0].msgs[0].routing_key
        or decoded_snapshot.topology.queues[0].msgs[0].prop_flags
            != seeded_topology.queues[0].msgs[0].prop_flags
        or decoded_snapshot.topology.queues[0].msgs[0].prop_bytes
            != seeded_topology.queues[0].msgs[0].prop_bytes
        or decoded_snapshot.topology.queues[0].msgs[0].payload
            != seeded_topology.queues[0].msgs[0].payload
        or decoded_snapshot.topology.queues[0].msgs[0].stamp_ns
            != seeded_topology.queues[0].msgs[0].stamp_ns
        or decoded_snapshot.topology.queues[0].msgs[0].bumps
            != seeded_topology.queues[0].msgs[0].bumps
    ):
        raise "checkpoint codec changed live message state"

    var corrupt_checkpoint = full_encoded.copy()
    corrupt_checkpoint[len(corrupt_checkpoint) - 1] = (
        corrupt_checkpoint[len(corrupt_checkpoint) - 1] ^ UInt8(0x01)
    )
    var rejected_checkpoint_crc = False
    try:
        _ = decode_checkpoint(corrupt_checkpoint^)
    except:
        rejected_checkpoint_crc = True
    if not rejected_checkpoint_crc:
        raise "checkpoint decoder accepted a CRC-corrupt snapshot"

    # Publish through the filesystem seam: temp write -> file sync -> atomic
    # rename -> parent-directory sync. A second publication replaces the
    # committed sidecar without appending to the old file.
    var checkpoint_ops = SystemFileSystemOps()
    var checkpoint_base = String(
        "build/hyrxmq-persistence-migration-source/checkpoint-fixture"
    )
    write_checkpoint_atomic(
        checkpoint_ops, checkpoint_base.copy(), decoded_snapshot
    )
    var disk_snapshot = read_checkpoint(
        checkpoint_ops, checkpoint_base.copy()
    )
    if (
        disk_snapshot.generation != UInt64(9)
        or disk_snapshot.next_ordinal != UInt64(8)
        or disk_snapshot.topology.queues[0].msgs[0].bumps != 2
        or disk_snapshot.topology.queues[0].msgs[0].payload
            != seeded_topology.queues[0].msgs[0].payload
    ):
        raise "durable checkpoint sidecar roundtrip changed state"
    var temporary_checkpoint = (
        checkpoint_base.copy()
        + ".checkpoint."
        + String(UInt64(9))
        + ".tmp"
    )
    if checkpoint_ops.exists(temporary_checkpoint^):
        raise "checkpoint temporary file remained after atomic publication"

    # Re-publish the same generation to exercise replacement of an existing
    # committed checkpoint rather than accidental append semantics.
    write_checkpoint_atomic(
        checkpoint_ops, checkpoint_base.copy(), decoded_snapshot
    )
    var replaced_snapshot = read_checkpoint(
        checkpoint_ops, checkpoint_base.copy()
    )
    if (
        replaced_snapshot.generation != UInt64(9)
        or replaced_snapshot.next_ordinal != UInt64(8)
        or replaced_snapshot.topology.queues[0].msgs[0].seq
            != UInt64(first_seq)
    ):
        raise "atomic checkpoint replacement changed the committed snapshot"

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
            String("build/hyrxmq-persistence-migration-source/legacy.journal"),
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
        String("build/hyrxmq-persistence-migration-source/legacy.journal"),
        String("build/hyrxmq-persistence-migration/rust"),
    )
    if after_reject.appended_records != 0:
        raise "corrupt-source rejection mutated the staging WAL"

    if external_call["hyrxmq_persistence_migration_cleanup", c_int]() != 0:
        raise "could not clean legacy migration fixture"

    print("Legacy journal migration and idempotent resume smoke passed")
