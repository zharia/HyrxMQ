# HyrxMQ benchmark suite

This directory contains the empirical workloads used to understand the Hyrx
messaging engine, its transports, the HyrxMQ broker assembly and the
WebAssembly distribution. It is not one interchangeable benchmark: each
harness measures a different semantic and transport boundary.

## Benchmark families

| Family / path | Purpose | Typical entry point |
|---|---|---|
| `direct_benchmark.mojo` | Original direct in-process publish-all/consume-all seed experiment. Retained for historical context; not the maintained steady-state benchmark entry point. | Source-only historical experiment; use the maintained `bench-direct` task for measurements. |
| `interleaved_direct.mojo` | Bounded publish → route → consume → ack loop; interleaving models steady-state operation. | `pixi run bench-direct` |
| `transport_matrix.mojo` | Same logical workload over direct, Unix-domain socket, Hyrx TCP and AMQP/TCP paths. | `pixi run bench-transport` |
| `fanout_copy.mojo` | Measures fan-out cost at varying destination counts; used to investigate payload copies and shared-buffer ownership. | `pixi run bench-fanout` |
| `profiling_probe.mojo` | Attributes time to allocation, route, delivery and acknowledgement phases and records copy counters. | `pixi run bench-profile` |
| `native_cycle_bench.mojo` | Native HyrxMQ in-process cycle throughput and latency used by the performance-profile workflow. | Run through the `HyrxMQ native in-process steady-state benchmark` workflow step; no separate Pixi task is defined. |
| `m4_3_consume_bench.mojo`, `p4_codec_ab.mojo`, `pool_ab.mojo`, `g0_copy_attribution.mojo` | Focused consumer, codec, pool and copy-attribution experiments. | Focused development probes; see source comments and the workflow that invokes each. |
| `persistence_ffi_benchmark.mojo` | Historical engineering-only comparison of the native Mojo journal path and the isolated Rust WAL adapter. It is not broker durability qualification. | `pixi run persistence-ffi-benchmark` |
| `perf/` | Fair Pika/RabbitMQ versus HyrxMQ networked broker comparison, native/transport matrices, ratings and historical regression comparison. | `pixi run bench-fair` or `bash benchmarks/perf/run_all.sh` |
| `certification/` | Thresholded broker throughput, latency, memory measurements and extended soak. | `bash benchmarks/certification/run_certification.sh` |

Pixi task names and environment settings are defined in the repository-root
`pixi.toml`. Use `pixi task list` to inspect the executable task contract
rather than copying a historical shell invocation.

## Measurement rules

Every reported result must identify the exact source revision and environment,
including compiler/runtime versions, CPU and logical CPU count, kernel and
governor, broker/client versions, workload and transport, message count,
payload size, warm-up, duration/repetitions, latency percentiles, throughput,
memory/allocation/copy measures where applicable, command and raw artifact.

All results are evidence, not promises. A benchmark must preserve its workload
definition when comparing versions. In particular:

- Embedded native operations, raw WASM ABI operations, JavaScript AMQP facade
  calls, live WSS round trips and broker-to-broker AMQP messages are different
  workloads. Their absolute operations/second are not directly comparable.
- A closed-loop Pika comparison is not an open-loop load test. One connection
  does not prove multi-connection scalability or overload behaviour.
- A host/runtime mismatch makes a before/after comparison inconclusive.
  Source revision is expected to differ and is reported separately from host
  identity. The performance workflow checks the pre-optimisation source on the
  same runner, RabbitMQ image and Pika runtime, with the same current benchmark
  scripts applied to both code revisions.
- Missing required certification metrics are `INCOMPLETE`, not a pass.
  See [certification methodology](certification/README.md).
- Historical benchmark files are retained for provenance; their host
  signatures and runtime versions must be checked before drawing conclusions.

## Current measured profile

The latest completed full comparison is documented in
[`docs/engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md`](../docs/engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md)
and summarised in the root [README](../README.md). The measured code revision
for the 2 January 2027 profile was
`1702fad69325ca99a955b9e14a5a887494a5b03d`; subsequent HyrxWASM hot-path
optimisations are not attributed those older figures.

The profile found a measurable 1.52–2.60× gap between the JavaScript AMQP
facade and raw WASM ABI for its embedded workload. The facade does additional
semantic validation, encoding, marshalling, delivery materialisation and
settlement. A subsequent guarded default-exchange binary-publish fast path
targets that work while retaining the general validator for non-default
properties and options. Its replacement throughput result must come from the
current full performance workflow, not extrapolation from the earlier table.

## Raw results and acceptance

- [Paired broker comparison](perf/README.md)
- [Thresholded certification and soak](certification/README.md)
- [Combined HyrxWASM/HyrxMQ report](../docs/engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md)
- [Component ownership and source map](../docs/COMPONENTS.md)
- [Performance programme increment](../program-increments/hyrxwasm-vs-hyrxmq-performance/PROGRAM_INCREMENT.md)

Long-running certification and profiling are intentionally separate from the
fast correctness suite. A successful unit or fast-CI run is not a substitute
for the performance, TLS, interoperability or soak acceptance gates.


## Partial fast-path measurement record

[Run #41 artifact 18456354713](https://github.com/zharia/HyrxMQ/actions/runs/53276953190/artifacts/18456354713)
contains a complete five-payload HyrxWASM raw-ABI/embedded-facade matrix and
an 8/8 WSS probe for source `6bdbd41`, on Intel Xeon 6975P-C / four logical
CPUs. Raw ABI measured 292.4k–292.6k ops/s for 64–256 B, 278.3k at 1 KiB,
253.7k at 4 KiB and 61.2k at 64 KiB; the AMQP facade measured 143.4k, 139.4k,
130.6k, 112.6k and 29.9k ops/s respectively. Each individual WASM workload
reported zero linear-memory growth. This is a partial run artifact, not a
completed full performance-profile acceptance: its broker matrix lacked a
completed UDS cell and its baseline/certification/soak stages did not run.
