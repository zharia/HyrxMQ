# HyrxWASM AMQP Performance Baseline

**Programme:** PI-HW-AMQP-001  
**Baseline run:** [Hyrx fast CI #1109](https://github.com/zharia/HyrxMQ/actions/runs/53227232817)  
**Environment:** GitHub-hosted Linux runner, Node.js 22, WebAssembly WASI module  
**Status:** Initial embedded and WSS baselines recorded; WSS repeat sample passed provisional guardrails; embedded repeat and exact-final-head qualification remain pending.

## 1. Embedded WASM

Probe: `src/hyrx_wasm/tests/amqp_performance.mjs`.

Workload:
- 1,000 warm-up operations;
- 10 measured batches × 1,000 operations;
- each operation publishes a 256-byte message, obtains one consumer delivery and acknowledges it;
- no network, TCP or broker process.

Recorded output:

| Metric | Result |
|---|---:|
| Operations | 10,000 |
| Payload | 256 bytes |
| Elapsed | 116.991 ms |
| Throughput | 85,477 operations/s |
| Batch p50 latency / operation | 0.008622 ms |
| Batch p95 latency / operation | 0.020094 ms |
| WASM linear memory before | 1,310,720 bytes |
| WASM linear memory after | 1,310,720 bytes |
| WASM linear memory delta | 0 bytes |
| Node heap-used delta | +794,080 bytes |
| Node RSS delta | +3,063,808 bytes |

This is a reproducible CI baseline for the measured workload, not a production capacity guarantee. It does show no WebAssembly linear-memory growth across the measured 10,000-operation batch after warm-up.

## 2. Remote WSS

Probe: `src/hyrx_wasm/tests/wss_broker_integration.mjs`, run by `scripts/interop/wss_tls_probe.py`.

Workload:
- 5 batches × 20 sequential publish/get/ack round trips;
- each message body is 256 bytes;
- loopback TLS-protected WebSocket transport to the HyrxMQ broker.

The WSS integration step passed 8/8 probes in fast CI #1141. Recorded output from the Node client:

| Metric | Result |
|---|---:|
| Operations | 100 |
| Payload | 256 bytes |
| Elapsed | 54.389 ms |
| Throughput | 1,839 round trips/s |
| Batch p50 latency / operation | 0.600845 ms |
| Batch p95 latency / operation | 0.671884 ms |
| Node heap-used delta | +1,218,904 bytes |
| Node RSS delta | +11,726,848 bytes |



### Repeat WSS sample — fast CI #1148

| Metric | First sample (#1141) | Repeat sample (#1148) |
|---|---:|---:|
| Operations | 100 | 100 |
| Payload | 256 bytes | 256 bytes |
| Elapsed | 54.389 ms | 55.106 ms |
| Throughput | 1,839 round trips/s | 1,815 round trips/s |
| Batch p50 | 0.600845 ms/op | 0.529597 ms/op |
| Batch p95 | 0.671884 ms/op | 0.792452 ms/op |
| Node heap delta | +1,218,904 bytes | +1,165,008 bytes |
| Node RSS delta | +11,726,848 bytes | +11,665,408 bytes |

The repeat sample is within the initial WSS guardrails: throughput remains above 1,471 round trips/s, p95 remains below 0.8063 ms/op, heap delta below 2.5 MB and RSS delta below 24 MB.

## 3. Regression budget policy

Use separate mode-specific regression gates and retain workload, runtime and runner metadata. Do not compare embedded operations/s with WSS round trips/s as though they were the same unit of work. The initial guardrails in section 4 are provisional engineering regression thresholds, not production capacity commitments. The next exact-head CI run supplies a repeat sample; recalibrate if runner variance makes the thresholds unstable.


## 4. Initial regression guardrails

The initial engineering guardrails are mode-specific and deliberately do not compare embedded operations/s with WSS round trips/s:

| Metric | Embedded guardrail | Remote WSS guardrail |
|---|---:|---:|
| Throughput | ≥ 68,382 ops/s (80% of baseline) | ≥ 1,471 round trips/s (80% of baseline) |
| Batch p95 | ≤ 0.0242 ms/op (120% of baseline) | ≤ 0.8063 ms/op (120% of baseline) |
| WASM linear-memory growth | 0 bytes after warm-up | Not applicable to remote browser client |
| Node heap delta | Record; investigate > 2× baseline | ≤ 2.5 MB |
| Node RSS delta | Record; investigate > 2× baseline | ≤ 24 MB |

These are initial CI regression guardrails, not production capacity commitments. The next exact-head CI run is a repeat sample; if it shows material runner variance, recalibrate before treating the thresholds as stable.
