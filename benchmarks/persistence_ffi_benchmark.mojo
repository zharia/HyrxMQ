# Preliminary persistence microbenchmark.
#
# Compares the existing Mojo FileStorage path with RustWal append+sync using
# identical HyrxMQ frame contents. Run repeatedly on the same otherwise-idle
# host; this is a directional A/B harness, not a stable CI performance gate.

from std.ffi import c_int, external_call
from std.time import perf_counter_ns
from hyrx.core.persistence_ffi import RustWal
from hyrx.core.storage import (
    FileStorage,
    RECORD_MSG,
    SystemFileSystemOps,
    _encode_frame,
)


def main() raises:
    var status = external_call[
        "hyrxmq_persistence_benchmark_prepare", c_int
    ]()
    if status != 0:
        raise "could not prepare persistence benchmark directory"

    var count = 25_000
    var payload_size = 256
    var body = List[UInt8]()
    for i in range(payload_size):
        body.append(UInt8(i & 0xFF))

    # Existing native Mojo WAL.
    var ops = SystemFileSystemOps()
    var native_path = String("build/hyrxmq-persistence-bench/native.log")
    var native = FileStorage[SystemFileSystemOps](ops^, native_path^)
    var native_start = perf_counter_ns()
    for _ in range(count):
        _ = native.write_bytes(RECORD_MSG(), body.copy())
    native.sync()
    var native_elapsed = perf_counter_ns() - native_start
    native.close()

    # Rust WAL adapter. Frame encoding remains Mojo-owned; Rust stores each
    # complete HyrxMQ frame as an opaque payload and adds its own WAL framing.
    var rust = RustWal(
        String("build/hyrxmq-persistence-bench/rust"),
        UInt64(64 * 1024 * 1024),
    )
    var rust_start = perf_counter_ns()
    for _ in range(count):
        var frame = _encode_frame(body.copy(), RECORD_MSG())
        _ = rust.append(frame^)
    rust.sync()
    var rust_elapsed = perf_counter_ns() - rust_start
    rust.close()

    if external_call["hyrxmq_persistence_benchmark_cleanup", c_int]() != 0:
        raise "could not clean persistence benchmark directory"

    var native_seconds = Float64(native_elapsed) / 1_000_000_000.0
    var rust_seconds = Float64(rust_elapsed) / 1_000_000_000.0
    var native_rate = Float64(count) / native_seconds
    var rust_rate = Float64(count) / rust_seconds

    print("Persistence A/B: " + String(count) + " records x " + String(payload_size) + " bytes")
    print("Native Mojo FileStorage: " + String(native_rate) + " records/s (" + String(native_seconds) + " s)")
    print("RustWal FFI adapter:     " + String(rust_rate) + " records/s (" + String(rust_seconds) + " s)")
    print("Rust/native throughput ratio: " + String(rust_rate / native_rate) + "x")
