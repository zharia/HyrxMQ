# Isolated Router.consume microbenchmark for M4.3.
#
# Each message is published before the timed interval and acknowledged after it.
# Queue depth remains approximately one. Only Router.consume() is timed.
# Run the same source against the baseline and candidate Router implementations.

from std.time import perf_counter_ns
from std.collections import List, Dict

from hyrx.core.buffer import Buffer
from hyrx.core.message import Message, MessageID, Envelope
from hyrx.core.exchange import ExchangeType, HeaderArgs
from hyrx.core.router import Router
from hyrx.testing import check

from direct_benchmark import compute_percentiles, format_ns


def make_message(seq: Int, payload_size: Int) raises -> Message:
    var headers = Dict[String, String]()
    var env = Envelope(MessageID(UInt64(seq)), "bench.key", headers^)
    var buf = Buffer(payload_size)
    buf.resize(payload_size)
    for i in range(payload_size):
        buf[i] = UInt8((seq + i) & 0xFF)
    return Message(env^, buf^)


def benchmark_consume(message_count: Int, payload_size: Int) raises:
    var router = Router()
    _ = router.declare_exchange("bench", ExchangeType.direct())
    _ = router.declare_queue("bench_q", 1_000_000)
    _ = router.bind_queue("bench_q", "bench", "bench.key", HeaderArgs())
    var cid = router.register_consumer("bench_q", 0)

    # Warm-up uses the same bounded publish -> consume -> ack cycle.
    var warmup = min(2_000, message_count)
    for i in range(warmup):
        var m = make_message(i, payload_size)
        check(router.publish(m^, "bench") == 1, "warm-up message routed")
        var d = router.consume(cid)
        check(d.__bool__(), "warm-up message consumed")
        check(router.acknowledge(cid, d.value().delivery_tag()), "warm-up ack")

    var samples = List[Float64]()
    var consume_ns: Float64 = 0.0
    for i in range(message_count):
        # Publish is deliberately outside the timed interval.
        var m = make_message(warmup + i, payload_size)
        check(router.publish(m^, "bench") == 1, "message routed")

        var t0 = perf_counter_ns()
        var d = router.consume(cid)
        var t1 = perf_counter_ns()
        check(d.__bool__(), "message consumed")
        var elapsed = Float64(t1 - t0)
        samples.append(elapsed)
        consume_ns += elapsed

        # Acknowledge is deliberately outside the timed interval.
        check(router.acknowledge(cid, d.value().delivery_tag()), "message ack")

    var stats = compute_percentiles(samples^)
    var throughput = Float64(message_count) * 1_000_000_000.0 / consume_ns
    print("---")
    print("  Workload: Router.consume, " + String(payload_size) + " B")
    print("  Messages: " + String(message_count))
    print("  Throughput: " + String(throughput) + " msgs/sec")
    print("    p50: " + format_ns(stats.p50))
    print("    p95: " + format_ns(stats.p95))
    print("    p99: " + format_ns(stats.p99))
    print("    min: " + format_ns(stats.min_ns))
    print("    max: " + format_ns(stats.max_ns))
    print("    mean: " + format_ns(stats.mean_ns))


def main() raises:
    print("M4.3 isolated Router.consume benchmark")
    print("=" * 64)
    benchmark_consume(50_000, 64)
    benchmark_consume(50_000, 256)
    print("=" * 64)
    print("DONE")
