# PI-HW-PERF-001 — HyrxWASM vs HyrxMQ performance profile

**Status:** EXECUTION REQUIRED — first diagnostic run captured HyrxWASM and native direct measurements. The transport matrix exposed a missing `HeaderArgs` argument in its existing setup. The harness correction and a preallocated raw-WASM-ABI probe are included in the repeat run.
**Baseline source:** `844b86c6033c242de79135be67ecd2a3d2deddd0`.
**Execution:** `.github/workflows/performance-profile.yml`; raw evidence retained as a GitHub Actions artifact.

## Objective

Establish a reproducible, multi-dimensional performance profile for HyrxWASM and HyrxMQ. Separate embedded execution, broker execution, transport, AMQP/WSS client overhead, and persistence. Do not compare unlike workloads or collapse all paths into one headline number.

## Workload taxonomy

| Layer | HyrxWASM | HyrxMQ | Comparison rule |
|---|---|---|---|
| Embedded raw engine | Preallocated raw WASM ABI | Native Mojo in-process engine | Matched publish → route → consume → acknowledge cycle and exact payload sizes |
| AMQP semantic facade | AMQPEmbeddedConnection | Native engine | Measure facade and delivery materialisation overhead separately |
| Payload scaling | 64 B, 256 B, 1 KiB, 4 KiB, 64 KiB | Same sizes in native direct benchmark | Throughput, bandwidth and p50/p95/p99/p99.9 |
| Fan-out | 1, 4, 16, 64 destinations | Native fan-out/copy investigation | Compare per-message and per-delivery cost; state semantic differences |
| Transport | WSS client to live HyrxMQ | UDS, TCP, AMQP/TCP, TLS | Attribute network/protocol overhead; not equivalent to embedded execution |
| Broker | WSS client against HyrxMQ | HyrxMQ broker native/transport | Separate remote-client round trips from broker throughput |
| Persistence | Not implemented in embedded profile | HyrxMQ WAL and durable broker certification | Capability asymmetry, not a direct performance loss |
| Broker reference | n/a | HyrxMQ vs RabbitMQ using same AMQP client | Context only; not a direct WASM-vs-broker comparison |

## Measurements

- operations/messages per second and payload MiB/s;
- p50, p95, p99, p99.9, min, max and mean latency;
- cold module instantiate/initialise time and WASM artifact size;
- WASM linear memory, Node heap and process RSS deltas;
- fan-out deliveries/s and per-message cost;
- broker throughput and tail latency across payloads;
- TLS overhead;
- broker RSS/message, file-descriptor growth and latency drift;
- one-hour sustained soak;
- host CPU, logical CPU count, kernel, runtime/toolchain versions, source SHA and exact commands.

## Methodological controls

1. Raw WASM ABI buffers are preallocated outside the timed loop, and the message is published through a direct exchange binding. This matches the native Mojo benchmark's exchange-routing path more closely than the direct-queue API.
2. The AMQP semantic-facade probe separately includes JS wrapper logic and delivery-body materialisation. It is not the raw-engine comparison.
3. Both raw embedded tests use the same payload sizes, 2,000-operation warm-up, and interleaved publish/consume/ack sequence.
4. WSS is a remote request/response measurement and is never compared numerically to an embedded engine operation.
5. HyrxMQ transport matrix reports direct, UDS, TCP and AMQP/TCP separately.
6. Broker A/B uses the same AMQP client for RabbitMQ and HyrxMQ; contextual evidence only.
7. Preserve raw output, environment metadata, exact source SHA, and every repetition. No silent outlier removal.
8. CI-host results are runner-specific. Target-host qualification is still required for deployment capacity.

## Milestones and acceptance

| # | Milestone | Acceptance evidence | Current status |
|---:|---|---|---|
| 1 | Scope and comparison contract | This PI defines workload layers and comparability | Complete |
| 2 | HyrxWASM embedded matrix | Actual-WASM raw ABI + AMQP facade for five sizes and fan-out 1/4/16/64 | First run passed; raw ABI added for repeat |
| 3 | HyrxMQ native matrix | Interleaved direct benchmark and transport matrix for matching sizes | Direct passed; transport setup fixed for repeat |
| 4 | Broker matrix | HyrxMQ/RabbitMQ paired run, six payload sizes and four transport cells | Pending |
| 5 | Resource profile | WASM/heap/RSS, broker memory, environment capture | First WASM sample captured; broker pending |
| 6 | WSS profile | Live TLS/WSS client probe and recorded latency/throughput | Pending |
| 7 | Durability and soak | Full broker certification plus 3,600-second soak | Pending |
| 8 | Analysis and report | Matched tables, ratios, bottleneck attribution, caveats, final SHA and artifacts | Pending |

**Progress:** 1/8 milestones complete (12.5%) by acceptance; 2/8 (25%) have first-run execution evidence but still require repeat/remaining cells. First-run evidence is diagnostic, not final qualification.

## First-run diagnostic evidence

Workflow #2: `86700c1741cc7be54ed5e8ef20fae335c940f4e7`.

Environment: AMD EPYC 7763, four logical CPUs, Linux 7.0.0-1024-azure, Node 24.24.0, Mojo 1.0.0.

| Payload | WASM AMQP facade ops/s | WASM facade p50 | HyrxMQ native ops/s | Native p50 |
|---:|---:|---:|---:|---:|
| 64 B | 63,857 | 12.093 µs | 1,073,115 | 662 ns |
| 256 B | 70,243 | 11.992 µs | 709,520 | 691 ns |
| 1 KiB | 59,961 | 14.496 µs | 310,232 | 691 ns |
| 4 KiB | 48,121 | 18.405 µs | 96,386 | 691 ns |
| 64 KiB | 9,200 | 97.002 µs | 6,485 | 741 ns |

WASM fan-out at 256 B: 1 destination = 51,348 messages/s; 4 = 21,963; 16 = 6,202; 64 = 1,212. Delivery throughput respectively 51,348 / 87,852 / 99,236 / 77,563 deliveries/s. WASM linear-memory growth was zero during each payload-size run. Artifact size was 41,349 bytes; instantiate+initialise measured 176.420 ms.

**Fairness warning:** the AMQP-facade timings include JS semantic processing and delivery-body materialisation. HyrxMQ's Mojo benchmark times the engine cycle without copying the delivery body to a host-language buffer. Do not interpret the raw throughput ratio as a pure WASM-vs-native engine ratio.

The native direct, transport, fan-out, phase profiler and persistence A/B probes pass. The paired broker matrix exposed two additional product/runtime defects: `channel_max` was enforced as an exclusive rather than inclusive upper bound (rejecting channel 1 when max=1), and the Docker benchmark image omitted dynamically loaded `libflare_tls.so`. Both are corrected; the workflow now gates on all five broker cells being explicitly `OK` and retains the raw matrix and certification logs.

## Execution commands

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

## Interpretation boundaries

- HyrxWASM embedded mode is a single-process WASM engine plus JavaScript semantic facade; it is not the HyrxMQ broker.
- Embedded HyrxWASM intentionally excludes persistence and remote networking. HyrxWASM WSS mode is a client transport.
- HyrxMQ native direct throughput, broker throughput and HyrxWASM embedded throughput are different software layers.
- Existing HyrxWASM 256 B baseline (50,675 ops/s embedded; 1,812 WSS round trips/s) is historical CI evidence, not a result of this increment.
- Existing HyrxMQ certification and historical three-broker report are reference evidence, not substitutes for the paired run.

## Closure rule

Do not mark complete until the repeat workflow succeeds, raw artifacts are retained, the report analyses every available measurement, failed/skipped cells are explicitly explained, and documentation points to the exact completed source revision. A skipped or unavailable measurement is never counted as a pass.
