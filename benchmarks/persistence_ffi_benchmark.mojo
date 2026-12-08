# Preliminary persistence microbenchmark.
#
# Compares the existing Mojo FileStorage path with RustWal append+sync using
# identical HyrxMQ frame contents. Both sides perform file fsync plus a parent
# directory sync. Five fresh-directory samples are aggregated to reduce
# single-run noise. This remains a directional A/B harness, not a release gate.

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
    var samples = 5
    var payload_size = 256
    var body = List[UInt8]()
    for i in range(payload_size):
        body.append(UInt8(i & 0xFF))

    var native_elapsed_total: Int = 0
    var rust_elapsed_total: Int = 0
    var native_samples = List[Int]()
    var rust_samples = List[Int]()

    for sample in range(samples):
        # Existing native Mojo WAL. Include a parent-directory sync so its
        # durability barrier matches the Rust adapter's file+directory sync.
        var ops = SystemFileSystemOps()
        var native_path = String(
            "build/hyrxmq-persistence-bench/native-" + String(sample) + "/journal.log"
        )
        var native = FileStorage[SystemFileSystemOps](ops^, native_path.copy())
        var native_start = perf_counter_ns()
        for _ in range(count):
            _ = native.write_bytes(RECORD_MSG(), body.copy())
        native.sync()
        if external_call["hyrxmq_persistence_benchmark_sync_native_parent", c_int](sample) != 0:
            raise "native benchmark parent-directory sync failed"
        var native_elapsed = perf_counter_ns() - native_start
        native_elapsed_total += native_elapsed
        native_samples.append(native_elapsed)
        print("Native sample " + String(sample + 1) + " sync passed")
        native.close()

        # Rust WAL adapter. Frame encoding remains Mojo-owned; Rust stores
        # each complete HyrxMQ frame as an opaque payload.
        var rust_path = String(
            "build/hyrxmq-persistence-bench/rust-" + String(sample)
        )
        var rust = RustWal(rust_path, UInt64(64 * 1024 * 1024))
        var rust_start = perf_counter_ns()
        for _ in range(count):
            var frame = _encode_frame(body.copy(), RECORD_MSG())
            _ = rust.append(frame^)
        rust.sync()
        var rust_elapsed = perf_counter_ns() - rust_start
        rust_elapsed_total += rust_elapsed
        rust_samples.append(rust_elapsed)
        print("Rust sample " + String(sample + 1) + " sync passed")
        rust.close()

    if external_call["hyrxmq_persistence_benchmark_cleanup", c_int]() != 0:
        raise "could not clean persistence benchmark directory"

    var total_records = count * samples
    for sample in range(samples):
        print(
            "Sample " + String(sample + 1)
            + ": native " + String(native_samples[sample]) + " ns; Rust "
            + String(rust_samples[sample]) + " ns; Rust/native "
            + String(Float64(native_samples[sample]) / Float64(rust_samples[sample]))
            + "x"
        )
    var native_seconds = Float64(native_elapsed_total) / 1_000_000_000.0
    var rust_seconds = Float64(rust_elapsed_total) / 1_000_000_000.0
    var native_rate = Float64(total_records) / native_seconds
    var rust_rate = Float64(total_records) / rust_seconds

    print(
        "Persistence A/B: "
        + String(samples)
        + " samples x "
        + String(count)
        + " records x "
        + String(payload_size)
        + " bytes"
    )
    print(
        "Native Mojo FileStorage: "
        + String(native_rate)
        + " records/s ("
        + String(native_seconds)
        + " s total)"
    )
    print(
        "RustWal FFI adapter:     "
        + String(rust_rate)
        + " records/s ("
        + String(rust_seconds)
        + " s total)"
    )
    print("Rust/native throughput ratio: " + String(rust_rate / native_rate) + "x")
