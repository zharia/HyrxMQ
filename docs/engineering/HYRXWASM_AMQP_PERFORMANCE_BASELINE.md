# HyrxWASM AMQP Performance Baseline

**Programme:** PI-HW-AMQP-001  
**Baseline run:** [Hyrx fast CI #1109](https://github.com/zharia/HyrxMQ/actions/runs/53227232817)  
**Environment:** GitHub-hosted Linux runner, Node.js 22, WebAssembly WASI module  
**Status:** Embedded baseline measured; remote WSS baseline pending extraction from the same run.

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



## 3. Regression budget policy

Do not infer production throughput or latency from a single hosted-runner observation. Once both mode baselines are recorded, use separate mode-specific regression gates and retain workload, runtime and runner metadata. Do not compare embedded operations/s with WSS round trips/s as though they were the same unit of work.

No fixed regression threshold is approved in this document yet; a threshold must be calibrated against repeat runs and CI variance rather than invented from one sample.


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
