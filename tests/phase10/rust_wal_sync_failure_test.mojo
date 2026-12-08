# Rust WAL segment sync failure must close the handle and fail closed at Router.
from hyrx.core.exchange import ExchangeType
from hyrx.core.router import Router
from hyrx.core.storage import MessageJournal, SystemFileSystemOps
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

    var append_failed = False
    try:
        _ = router.declare_exchange("must-not-commit", ExchangeType.topic())
    except:
        append_failed = True
    check(append_failed, "closed WAL rejects subsequent topology writes")
    check(router.exchange_count() == 2, "failed append does not mutate live topology")
    check(not ops.exists(checkpoint_base.copy() + ".checkpoint"), "no checkpoint is fabricated after WAL sync failure")
    print("RUST_WAL_SYNC_FAILURE_TEST=PASS")
