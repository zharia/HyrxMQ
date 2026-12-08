# Rust WAL segment sync failure must reach Router and remain recoverable.
from hyrx.core.exchange import ExchangeType
from hyrx.core.router import Router
from hyrx.core.storage import MessageJournal, SystemFileSystemOps
from hyrx.core.checkpoint import read_checkpoint
from hyrx.testing import check

def main() raises:
    var wal_path = String("build/rust-wal-sync-failure/wal")
    var checkpoint_base = wal_path.copy() + "/hyrxmq-state"
    var journal = MessageJournal.rust_wal(wal_path.copy(), UInt64(1048576))
    var router = Router()
    router.attach_journal(journal^)

    check(router.declare_exchange("sync-a", ExchangeType.direct()), "first WAL record accepted")
    check(router.declare_exchange("sync-b", ExchangeType.fanout()), "second WAL record accepted")

    var failed = False
    try:
        _ = router.maybe_checkpoint_journal(UInt64(2))
    except:
        failed = True
    check(failed, "Rust WAL segment fsync EIO reaches Router caller")

    var ops = SystemFileSystemOps()
    check(not ops.exists(checkpoint_base.copy() + ".checkpoint"), "WAL sync failure cannot publish a checkpoint")

    _ = router.maybe_checkpoint_journal(UInt64(2))
    check(not ops.exists(checkpoint_base.copy() + ".checkpoint"), "same-ordinal retry is throttled")

    check(router.declare_exchange("sync-c", ExchangeType.topic()), "Router accepts writes after WAL sync EIO")
    check(router.declare_exchange("sync-d", ExchangeType.headers()), "WAL ordinal advances after failed sync")

    _ = router.maybe_checkpoint_journal(UInt64(2))
    var committed = read_checkpoint(ops, checkpoint_base.copy())
    check(committed.next_ordinal == UInt64(4), "checkpoint succeeds after WAL sync recovers")
    check(router.exchange_count() == 4, "live topology survives WAL sync failure and retry")
    print("RUST_WAL_SYNC_FAILURE_TEST=PASS")
