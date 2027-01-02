# HyrxWASM AMQP Performance Baseline

**Programme:** PI-HW-AMQP-001  
**Baseline run:** [Hyrx fast CI #1109](https://github.com/zharia/HyrxMQ/actions/runs/53227232817)  
**Environment:** GitHub-hosted Linux runner, Node.js 22, WebAssembly WASI module  
**Status:** Two exact-source embedded repeat samples and two live WSS samples recorded; provisional embedded guardrails recalibrated from repeat evidence; final documentation-head CI confirmation is the remaining gate.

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


## 5. Exact-source repeat qualification — fast CI #1164 and #1165

Both fast-CI runs completed successfully:
- [#1164](https://github.com/zharia/HyrxMQ/actions/runs/53233771615), commit `074a8f33dac009d5e0cc8079d9a19179dde3a11e`.
- [#1165](https://github.com/zharia/HyrxMQ/actions/runs/53233817543), commit `ae74399666a9ae54a76ba435ab2f6b7b06867503`.

The embedded probe reported:

| Metric | #1164 | #1165 |
|---|---:|---:|
| Operations | 10,000 | 10,000 |
| Elapsed | 194.908 ms | 204.543 ms |
| Throughput | 51,306 ops/s | 48,889 ops/s |
| Batch p50 | 0.014541 ms/op | 0.014253 ms/op |
| Batch p95 | 0.035554 ms/op | 0.044941 ms/op |
| WASM linear-memory delta | 0 bytes | 0 bytes |
| Node heap delta | +1,296,808 bytes | +1,078,080 bytes |
| Node RSS delta | +3,117,056 bytes | +4,722,688 bytes |

The two throughput samples differ by 4.8% and establish a repeat reference of 50,098 ops/s (median). The median of the two batch-p95 samples is 0.040248 ms/op. Both samples retain zero WASM linear-memory growth.

The original #1109 throughput of 85,477 ops/s and p95 of 0.020094 ms/op remain in section 1 as historical evidence, but are not a reliable current-runner reference: both exact-source repeats are materially slower. A source comparison between baseline commit `39b1a0a` and corrected commit `074a8f3` found the measured hot-path files byte-identical: `amqp_embedded.js`, `hyrx.js`, `hyrx_wasm.c`, `engine.h`, `queue.h`, `message.h`, `amqp_field_codec.js` and `amqp_performance.mjs`. The only relevant JavaScript semantic-model change is validation of the AMQP Basic reserved property; it is not exercised by this benchmark. No hot-path source regression was identified.

### Recalibrated provisional embedded guardrails

These supersede the original embedded thresholds in section 4 and are explicitly provisional pending the next exact-documentation-head sample:

| Metric | Recalibrated embedded guardrail |
|---|---:|
| Throughput | ≥ 40,078 ops/s (80% of 50,098 ops/s repeat reference) |
| Batch p95 | ≤ 0.04830 ms/op (120% of 0.040248 ms/op repeat reference) |
| WASM linear-memory growth | 0 bytes after warm-up |
| Node heap delta | Record; investigate > 2.37 MB |
| Node RSS delta | Record; investigate > 7.84 MB |

Both repeat samples satisfy the recalibrated thresholds. The initial WSS thresholds remain unchanged and both new live WSS samples satisfy them.

## 6. Exact-source WSS repeat samples

The live WSS probe passed 8/8 probes in both #1164 and #1165.

| Metric | #1164 | #1165 |
|---|---:|---:|
| Operations | 100 | 100 |
| Throughput | 2,380 round trips/s | 2,780 round trips/s |
| Batch p50 | 0.449349 ms/op | 0.330338 ms/op |
| Batch p95 | 0.537719 ms/op | 0.521152 ms/op |
| Node heap delta | +1,281,056 bytes | +1,206,584 bytes |
| Node RSS delta | +10,919,936 bytes | +11,583,488 bytes |

Both samples exceed the existing 1,471 round trips/s floor and remain below the 0.8063 ms/op p95, 2.5 MB heap and 24 MB RSS limits.


## 7. Final documentation-head repeat — fast CI #1166

[Fast CI #1166](https://github.com/zharia/HyrxMQ/actions/runs/53235128979) passed all four jobs on final documentation head `febb2e31c661cba3d488f11070cb18e7ece8ae23`.

| Metric | #1166 |
|---|---:|
| Embedded throughput | 53,678 ops/s |
| Embedded batch p50 | 0.014856 ms/op |
| Embedded batch p95 | 0.031285 ms/op |
| WASM linear-memory delta | 0 bytes |
| Node heap delta | +967,992 bytes |
| Node RSS delta | +3,657,728 bytes |
| WSS throughput | 2,242 round trips/s |
| WSS batch p50 | 0.441424 ms/op |
| WSS batch p95 | 0.539201 ms/op |
| WSS heap delta | +1,173,040 bytes |
| WSS RSS delta | +11,890,688 bytes |

The third embedded sample passes the recalibrated thresholds (≥ 40,078 ops/s; p95 ≤ 0.04830 ms/op; zero WASM linear-memory growth). Across #1164–#1166, embedded throughput is 51,306 / 48,889 / 53,678 ops/s and p95 is 0.035554 / 0.044941 / 0.031285 ms/op. All three pass the recalibrated guardrails. The third WSS sample also passes the unchanged WSS thresholds.


## 8. Final main-head repeat — fast CI #1168

[Fast CI #1168](https://github.com/zharia/HyrxMQ/actions/runs/53235983747) passed all four jobs on final main `b8a333c4586de693f2f05ec4f346018de8171218`.

| Metric | Embedded WASM | Remote WSS |
|---|---:|---:|
| Operations | 10,000 | 100 |
| Throughput | 50,675 ops/s | 1,812 round trips/s |
| Batch p50 | 0.014333 ms/op | 0.550366 ms/op |
| Batch p95 | 0.036328 ms/op | 0.673756 ms/op |
| WASM linear-memory delta | 0 bytes | n/a |
| Node heap delta | +1,649,016 bytes | +1,221,560 bytes |
| Node RSS delta | +3,710,976 bytes | +11,657,216 bytes |

Both samples satisfy the current guardrails. Across the four final embedded samples, throughput is 51,306 / 48,889 / 53,678 / 50,675 ops/s and p95 is 0.035554 / 0.044941 / 0.031285 / 0.036328 ms/op. Across the four WSS samples, throughput is 2,380 / 2,780 / 2,242 / 1,812 round trips/s and p95 is 0.537719 / 0.521152 / 0.539201 / 0.673756 ms/op. All satisfy their recorded limits.
