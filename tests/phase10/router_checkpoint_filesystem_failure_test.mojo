# Real Router + Rust WAL test for an ordinary checkpoint filesystem error.
from hyrx.core.exchange import ExchangeType
from hyrx.core.router import Router
from hyrx.core.storage import MessageJournal, SystemFileSystemOps
from hyrx.core.checkpoint import read_checkpoint
from hyrx.testing import check

def main() raises:
    var wal_path = String("build/router-checkpoint-filesystem-failure/wal")
    var checkpoint_base = wal_path.copy() + "/hyrxmq-state"
    var journal = MessageJournal.rust_wal(wal_path.copy(), UInt64(1048576))
    var router = Router()
    router.attach_journal(journal^)

    check(router.declare_exchange("initial-a", ExchangeType.direct()), "first topology record accepted")
    check(router.declare_exchange("initial-b", ExchangeType.fanout()), "second topology record accepted")

    var failed = False
    try:
        _ = router.maybe_checkpoint_journal(UInt64(2))
    except:
        failed = True
    check(failed, "injected checkpoint fsync EIO reaches Router caller")

    var ops = SystemFileSystemOps()
    check(not ops.exists(checkpoint_base.copy() + ".checkpoint"), "failed publication creates no committed checkpoint")

    _ = router.maybe_checkpoint_journal(UInt64(2))
    check(not ops.exists(checkpoint_base.copy() + ".checkpoint"), "same-ordinal retry is throttled")

    check(router.declare_exchange("during-failure-a", ExchangeType.topic()), "Router accepts topology changes after checkpoint EIO")
    check(router.declare_exchange("during-failure-b", ExchangeType.headers()), "Router continues journaling while retry is deferred")

    _ = router.maybe_checkpoint_journal(UInt64(2))
    var committed = read_checkpoint(ops, checkpoint_base.copy())
    check(committed.next_ordinal == UInt64(4), "checkpoint commits at advanced WAL ordinal")
    check(router.exchange_count() == 4, "live topology survives failed and successful checkpoint")
    print("ROUTER_CHECKPOINT_FILESYSTEM_FAILURE_TEST=PASS")
