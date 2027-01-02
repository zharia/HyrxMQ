# PI-HW-PERF-001 — HyrxWASM vs HyrxMQ performance profile

**Status:** EXECUTION REQUIRED — benchmark harness and automated profile workflow added; no new comparative measurements are claimed until the workflow completes.
**Baseline source:** `844b86c6033c242de79135be67ecd2a3d2deddd0` (HyrxWASM PI-HW-AMQP-001 closure).
**Execution:** `.github/workflows/performance-profile.yml`; raw evidence retained as a GitHub Actions artifact.

## Objective

Establish a reproducible, multi-dimensional performance profile for HyrxWASM and HyrxMQ. Separate embedded execution, broker execution, transport, AMQP/WSS client overhead, and persistence. Do not compare unlike workloads or collapse all paths into one headline number.

## Workload taxonomy

| Layer | HyrxWASM | HyrxMQ | Comparison rule |
|---|---|---|---|
| Embedded engine | Actual WASM module via AMQP semantic facade | Native Mojo in-process engine | Same publish → route → consume → acknowledge cycle and payload sizes |
| Payload scaling | 64 B, 256 B, 1 KiB, 4 KiB, 64 KiB | Same sizes in native direct benchmark | Compare throughput, bandwidth and latency distributions |
| Fan-out | 1, 4, 16, 64 destinations | Native fan-out/copy investigation | Compare per-message and per-delivery cost; note implementation differences |
| Transport | WSS client to live HyrxMQ | UDS, TCP, AMQP/TCP, TLS | Attribute network/protocol overhead; do not call WSS and in-process paths equivalent |
| Broker | WSS client against HyrxMQ | HyrxMQ broker native/transport | Treat client-to-broker round trips separately from broker throughput |
| Persistence | Not implemented in embedded profile | HyrxMQ WAL and durable broker certification | Report as an intentional capability asymmetry, not a performance loss |
| Broker reference | n/a | HyrxMQ vs RabbitMQ via same AMQP client | Context only; not a direct HyrxWASM-vs-HyrxMQ comparison |

## Measurements

Required where meaningful:

- operations/messages per second and payload MiB/s;
- p50, p95, p99 and p99.9 operation latency, plus min/max/mean;
- cold module instantiate/initialise time and WASM artifact size;
- WASM linear memory, Node heap and process RSS deltas;
- fan-out deliveries/s and per-message cost;
- broker throughput and tail latency across payloads;
- TLS overhead;
- broker RSS/message, file-descriptor growth and latency drift;
- one-hour sustained soak;
- host CPU, logical CPU count, kernel, runtime/toolchain versions, source SHA and exact commands.

## Methodological controls

1. The WASM and native embedded tests use matching payload sizes, warm-up policy, and interleaved publish/route/consume/ack semantics. Message fixture construction is outside the timed cycle where possible.
2. The WSS test is a remote request/response measurement and is never compared numerically to an embedded engine operation.
3. The HyrxMQ transport matrix reports direct, UDS, TCP and AMQP/TCP separately.
4. The broker A/B harness uses the same AMQP client for RabbitMQ and HyrxMQ. It is contextual evidence only.
5. The broker certification and soak are run independently of microbenchmarks.
6. Preserve raw output, environment metadata, exact source SHA, and every repetition. No silent outlier removal.
7. CI-host results are runner-specific. A later target-host run is required before treating them as deployment capacity.

## Milestones and acceptance

| # | Milestone | Acceptance evidence | Initial status |
|---:|---|---|---|
| 1 | Scope and comparison contract | This PI defines workload layers and comparability | Complete |
| 2 | HyrxWASM embedded matrix | Actual-WASM measurements for five payload sizes and fan-out 1/4/16/64 | Harness added; execution pending |
| 3 | HyrxMQ native matrix | Interleaved direct benchmark and transport matrix for matching sizes | Existing harness; execution pending |
| 4 | Broker matrix | HyrxMQ/RabbitMQ paired run, six payload sizes and four transport cells | Workflow added; execution pending |
| 5 | Resource profile | WASM/heap/RSS, broker memory, environment capture | Harness/workflow added; execution pending |
| 6 | WSS profile | Live TLS/WSS client probe and recorded latency/throughput | Existing probe wired into workflow; execution pending |
| 7 | Durability and soak | Full broker certification plus 3,600-second soak | Workflow added; execution pending |
| 8 | Analysis and report | Matched tables, ratios, bottleneck attribution, caveats, final SHA and artifacts | Blocked on completed run |

**Progress:** 1/8 milestones complete (12.5%); 7 outstanding. This is harness/documentation progress, not performance qualification.

## Execution commands

The workflow runs the following on one quiet job, serially:

```sh
make -C src/hyrx_wasm clean wasm
node --expose-gc src/hyrx_wasm/tests/performance_matrix.mjs
pixi run bench-direct
pixi run bench-transport
pixi run bench-fanout
pixi run bench-profile
pixi run bench-fair
SOAK_DURATION=3600 bash benchmarks/certification/run_certification.sh
pixi run python scripts/interop/wss_tls_probe.py
```

## Known interpretation boundaries

- HyrxWASM's embedded mode is a single-process WASM engine plus JavaScript semantic facade; it is not the HyrxMQ broker.
- HyrxWASM embedded mode intentionally excludes persistence and remote networking. HyrxWASM WSS mode is a client transport.
- HyrxMQ native direct throughput, HyrxMQ broker throughput and HyrxWASM embedded throughput represent different software layers even when the core message cycle is matched.
- Existing HyrxWASM baseline values (50,675 ops/s embedded at 256 B; 1,812 WSS round trips/s at 256 B) are historical CI samples, not the new suite's results.
- Existing HyrxMQ broker certification and historical three-broker report are reference evidence, not substitutes for the paired run from this increment.

## Closure rule

Do not mark complete until the workflow succeeds, raw artifacts are retained, the report analyses every available measurement, failed/skipped cells are explicitly explained, and all documentation claims point to the exact completed source revision. A skipped or unavailable measurement is never counted as a pass.
