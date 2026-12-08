from hyrx.core.router import Router
from hyrx.core.storage import MessageJournal
from hyrx.testing import check


def main() raises:
    var path = String("build/rust-wal-no-checkpoint-data/wal")
    var journal = MessageJournal.rust_wal(path.copy(), UInt64(32))
    var long_queue_name = String(
        "queue-name-long-enough-to-force-each-record-into-a-new-wal-segment"
    )
    for i in range(4):
        _ = journal.write_queue_declare(
            long_queue_name.copy(), True, 128, 0, 0, False, String(""), String("")
        )
    journal.sync()
    var next_ordinal = journal.records_written()
    check(next_ordinal == 4, "four durable journal records were appended")
    var deleted = journal.reclaim_prefix(UInt64(next_ordinal))
    check(deleted > 0, "prefix reclamation removed covered WAL segments")
    journal.close()

    var reopened = MessageJournal.rust_wal(path.copy(), UInt64(32))
    check(
        reopened.rust_first_ordinal() > UInt64(0),
        "reopened WAL begins after the reclaimed prefix",
    )
    var router = Router(4096, 64, False)
    router.attach_journal(reopened^)
    var raised = False
    try:
        _ = router.recover()
    except:
        raised = True
    check(
        raised,
        "Router refuses a reclaimed Rust WAL prefix when no checkpoint exists",
    )
    print("RUST_WAL_MISSING_CHECKPOINT_TEST=PASS")
