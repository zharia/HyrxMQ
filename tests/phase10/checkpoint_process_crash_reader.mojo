# Fresh-process recovery verifier for checkpoint process-crash tests.
from hyrx.core.storage import SystemFileSystemOps
from hyrx.core.checkpoint import read_checkpoint

def main() raises:
    var ops = SystemFileSystemOps()
    var recovered = read_checkpoint(ops, String("build/checkpoint-process-crash/state"))
    if recovered.generation != UInt64(1) and recovered.generation != UInt64(2):
        raise "checkpoint crash recovery returned an unexpected generation"
    if recovered.next_ordinal != UInt64(0):
        raise "checkpoint crash recovery changed the next ordinal"
    print("CHECKPOINT_CRASH_RECOVERY=PASS")
