# HyrxWASM vs HyrxMQ — performance profile

**Status:** First diagnostic run captured; repeat qualification pending.
**Primary execution:** [Performance profile workflow #2](https://github.com/zharia/HyrxMQ/actions/runs/53244721138), source `86700c1741cc7be54ed5e8ef20fae335c940f4e7`.
**First-run artifact:** [Raw measurements and environment](https://github.com/zharia/HyrxMQ/actions/runs/53244721138/artifacts/18444192721).

## Existing baselines (historical context only)

### HyrxWASM

| Profile | Workload | Throughput | p95 | Memory |
|---|---|---:|---:|---|
| Embedded WASM | 256 B publish/deliver/ack | 50,675 ops/s | 0.036328 ms/op | 0 B WASM linear-memory growth |
| Remote WSS | 256 B publish/get/ack | 1,812 round trips/s | 0.673756 ms/op | +1.22 MB heap; +11.66 MB RSS |

### HyrxMQ

The repository contains interleaved native in-process, transport, fan-out/copy, phase profiling, broker A/B, certification/soak and historical 80-cell three-broker suites.

## First diagnostic run

Environment: AMD EPYC 7763, four logical CPUs, Linux 7.0.0-1024-azure, Node 24.24.0, Mojo 1.0.0.

| Payload | WASM AMQP facade ops/s | WASM facade p50 | HyrxMQ native ops/s | Native p50 |
|---:|---:|---:|---:|---:|
| 64 B | 63,857 | 12.093 µs | 1,073,115 | 662 ns |
| 256 B | 70,243 | 11.992 µs | 709,520 | 691 ns |
| 1 KiB | 59,961 | 14.496 µs | 310,232 | 691 ns |
| 4 KiB | 48,121 | 18.405 µs | 96,386 | 691 ns |
| 64 KiB | 9,200 | 97.002 µs | 6,485 | 741 ns |

WASM fan-out, 256 B payload:

| Destinations | Messages/s | Deliveries/s | p50 |
|---:|---:|---:|---:|
| 1 | 51,348 | 51,348 | 0.015579 ms |
| 4 | 21,963 | 87,852 | 0.041637 ms |
| 16 | 6,202 | 99,236 | 0.150371 ms |
| 64 | 1,212 | 77,563 | 0.783543 ms |

Additional observations:
- WASM artifact: 41,349 bytes.
- Module instantiate + initialise: 176.420 ms.
- WASM linear-memory growth during each payload-size sample: 0 bytes.
- Final WASM linear memory after fan-out tests: 4,128,768 bytes.

**Fairness warning:** the AMQP facade path includes JS semantic processing and delivery-body materialisation. The HyrxMQ Mojo direct path does not copy delivery bodies to a host-language buffer. The first table is diagnostic only, not a pure engine comparison. A preallocated raw-WASM-ABI benchmark has been added for the repeat run. Its first implementation used the direct-queue export, which bypassed the exchange-routing work in the native benchmark; the raw probe has therefore been corrected to publish through a direct exchange and binding before any raw-WASM/native ratio is reported.

## First-run defect

The native direct benchmark, transport matrix, fan-out copy probe and phase profiler passed after correcting stale `HeaderArgs()` arguments in the benchmark harnesses. The `channel_max` inclusive-boundary defect is corrected. The broker matrix's native TCP and UDS cells then ran; the Docker bridge and host-network cells failed because the throwaway image omitted transitive dependencies of dynamically loaded `libflare_tls.so`. The image builder now copies those dependencies and retains container logs on failure. The JS WSS client completed 100 round trips at 3,547/s (256 B, p50 0.288 ms, p95 0.338 ms; heap +2.45 MB, RSS +3.28 MB). The Chromium probe failed because Playwright was absent from this workflow; pinned Playwright 1.66.1 and Chromium installation are now added.

## Final comparative results

Pending successful repeat workflow. This section will contain the matched raw-WASM/native results, transport and broker matrices, WSS results, resource profile, soak verdict and exact source SHA. No missing measurement will be inferred.

## Interpretation

Do not infer that a broker is slower than an embedded engine from raw messages/s. The broker includes network, protocol negotiation, scheduling, concurrency and optionally durability. The embedded engine omits those costs. Useful comparisons are (a) matched raw in-process engine cycles and (b) remote transport overhead measured against the same broker and host.
