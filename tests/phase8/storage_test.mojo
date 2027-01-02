# Current storage contract smoke tests.
#
# Broader journal framing, crash-tail, FileStorage failure, Rust WAL,
# checkpoint and recovery coverage lives in tests/phase10. This file keeps
# the phase-8 foundational memory-journal contract small and Mojo 1.0-native.

from std.collections import List

from hyrx.core.storage import (
    MemoryStorage,
    MessageJournal,
    RecoveryBuilder,
    parse_journal,
)
from hyrx.testing import check


def test_memory_journal_round_trip() raises:
    var journal = MessageJournal.memory()
    _ = journal.write_queue_declare(
        "storage-q", True, 100, 0, 0, False, String(""), String("")
    )
    var payload = List[UInt8]()
    payload.append(UInt8(0x41))
    payload.append(UInt8(0xFE))
    _ = journal.write_enqueue(
        "storage-q", "storage-rk", UInt16(0x1000),
        List[UInt8](), payload^, 7
    )

    var pages = journal.mem_pages()
    var parsed = parse_journal(pages.copy())
    check(parsed.complete, "memory journal: complete replay")
    check(len(parsed.records) == 2, "memory journal: declaration and message records")

    var builder = RecoveryBuilder()
    builder.apply(parsed^)
    var topology = builder.finalize()
    check(topology.recovered_messages == 1, "memory journal: one message recovers")
    check(len(topology.queues) == 1, "memory journal: queue topology recovers")
    check(
        topology.queues[0].msgs[0].payload[0] == UInt8(0x41)
        and topology.queues[0].msgs[0].payload[1] == UInt8(0xFE),
        "memory journal: payload bytes remain exact",
    )


def test_memory_storage_empty_replay() raises:
    var storage = MemoryStorage()
    var parsed = storage.replay()
    check(parsed.complete, "empty memory storage: complete replay")
    check(len(parsed.records) == 0, "empty memory storage: no records")


def test_memory_journal_torn_tail() raises:
    var journal = MessageJournal.memory()
    _ = journal.write_queue_declare(
        "tail-q", True, 100, 0, 0, False, String(""), String("")
    )
    _ = journal.write_enqueue(
        "tail-q", "rk", UInt16(0x1000),
        List[UInt8](), List[UInt8](), 1
    )
    var pages = journal.mem_pages()
    pages.append(UInt8(0))
    pages.append(UInt8(0))
    pages.append(UInt8(0))
    var parsed = parse_journal(pages^)
    check(not parsed.complete, "torn memory journal: incomplete tail detected")
    check(len(parsed.records) == 2, "torn memory journal: complete prefix preserved")


def main() raises:
    test_memory_journal_round_trip()
    test_memory_storage_empty_replay()
    test_memory_journal_torn_tail()
    print("STORAGE_TEST=PASS")
