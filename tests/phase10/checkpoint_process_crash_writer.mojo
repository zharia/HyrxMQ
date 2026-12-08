# Child process used by checkpoint_process_crash_harness.sh.
from hyrx.core.storage import RecoveredTopology, SystemFileSystemOps
from hyrx.core.checkpoint import CheckpointSnapshot, write_checkpoint_atomic

def main() raises:
    var ops = SystemFileSystemOps()
    var base = String("build/checkpoint-process-crash/state")
    var first_topology = RecoveredTopology()
    var first = CheckpointSnapshot(UInt64(1), UInt64(0), first_topology^)
    write_checkpoint_atomic(ops, base.copy(), first)
    var second_topology = RecoveredTopology()
    var second = CheckpointSnapshot(UInt64(2), UInt64(0), second_topology^)
    write_checkpoint_atomic(ops, base.copy(), second)
    print("CHECKPOINT_CRASH_WRITER=COMPLETE")
