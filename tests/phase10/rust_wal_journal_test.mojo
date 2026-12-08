from hyrx.core.storage import MessageJournal, RECORD_DECLARE_QUEUE
from hyrx.testing import check


def main() raises:
    var path = String("build/rust-wal-journal-data/wal")
    var journal = MessageJournal.rust_wal(path.copy(), UInt64(256))

    var first = journal.write_queue_declare(
        String("durable.q"), True, 128, 0, 0, False, String(""), String("")
    )
    var second = journal.write_exchange_declare(String("events"), 1)
    check(first == 0, "first journal record keeps ordinal zero")
    check(second == 1, "second journal record keeps ordinal one")
    journal.sync()

    var parsed = journal.replay()
    check(len(parsed.records) == 2, "Rust WAL replay restores both journal records")
    check(parsed.records[0].seq == UInt64(0), "first record identity is stable")
    check(parsed.records[1].seq == UInt64(1), "second record identity is stable")
    check(
        parsed.records[0].rtype == Int(RECORD_DECLARE_QUEUE()),
        "opaque Rust WAL payload preserves HyrxMQ record type",
    )
    check(journal.records_written() == 2, "next ordinal follows replayed records")
    journal.close()

    var reopened = MessageJournal.rust_wal(path.copy(), UInt64(256))
    var third = reopened.write_exchange_delete(String("events"))
    check(third == 2, "reopened WAL continues global journal ordinals")
    var after = reopened.replay()
    check(len(after.records) == 3, "reopened WAL replays appended journal frame")
    check(after.records[2].seq == UInt64(2), "post-restart identity is stable")
    reopened.sync()
    reopened.close()
    print("RUST_WAL_JOURNAL_TEST=PASS")
