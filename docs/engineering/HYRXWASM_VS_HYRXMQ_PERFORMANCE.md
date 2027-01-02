# HyrxWASM vs HyrxMQ — performance profile

**Status:** Awaiting PI-HW-PERF-001 execution.
**Source:** See the exact commit recorded by the performance workflow artifact.
**No new measurements are asserted in this document.**

## Existing baselines (historical context only)

### HyrxWASM

| Profile | Workload | Throughput | p95 | Memory |
|---|---|---:|---:|---|
| Embedded WASM | 256 B publish/deliver/ack | 50,675 ops/s | 0.036328 ms/op | 0 B WASM linear-memory growth |
| Remote WSS | 256 B publish/get/ack | 1,812 round trips/s | 0.673756 ms/op | +1.22 MB heap; +11.66 MB RSS |

These are historical fast-CI samples and not the output of PI-HW-PERF-001.

### HyrxMQ

The repository already has:
- an interleaved native in-process engine benchmark;
- a direct/UDS/TCP/AMQP-TCP transport matrix;
- fan-out/copy and phase-profiling probes;
- a RabbitMQ-vs-HyrxMQ AMQP benchmark harness;
- a thresholded broker certification and soak harness;
- a historical 80-cell HyrxMQ/RabbitMQ/LavinMQ comparison.

Historical broker results are not re-labelled as HyrxWASM measurements.

## Results

The table below is populated only from the completed workflow artifact.

| Workload | HyrxWASM | HyrxMQ | Ratio / interpretation |
|---|---:|---:|---|
| Embedded 64 B | pending | pending | matched publish/route/consume/ack |
| Embedded 256 B | pending | pending | matched publish/route/consume/ack |
| Embedded 1 KiB | pending | pending | matched publish/route/consume/ack |
| Embedded 4 KiB | pending | pending | matched publish/route/consume/ack |
| Embedded 64 KiB | pending | pending | matched publish/route/consume/ack |
| Fan-out 1/4/16/64 | pending | pending | report delivery rate and per-delivery cost |
| UDS / TCP / AMQP-TCP | n/a | pending | native transport overhead |
| WSS remote | pending | n/a | separate remote-client metric |
| Durable broker / one-hour soak | not in embedded profile | pending | capability asymmetry |

## Interpretation

Do not infer that a broker is slower than an embedded engine from raw messages/s. The broker includes network, protocol negotiation, scheduling, concurrency, and optionally durability. The embedded engine omits those costs. The useful comparisons are (a) matched in-process engine cycles and (b) remote transport overhead measured against the same broker and host.

## Run evidence

Pending workflow run. Attach:
- environment metadata;
- raw JSONL and logs;
- benchmark report with median and spread across repeated samples;
- workflow URL and source SHA;
- explicit failures, skips and caveats.
