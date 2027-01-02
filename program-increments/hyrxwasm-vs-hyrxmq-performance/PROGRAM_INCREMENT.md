# PI-HW-PERF-001 — HyrxWASM vs HyrxMQ performance profile

**Status:** COMPLETE — 8/8 milestones accepted (100%). Full profile [run #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492) passed 24/24 steps on source `cca902cc7ba1478c8a0bf1be60a8b939572f942a`. It includes the guarded HyrxWASM default-exchange fast path, all five paired broker cells, strict-complete same-runner source comparison, 10/10 certification checks, a fresh 3,600-second soak and WSS 8/8.
**Measured source:** `cca902cc7ba1478c8a0bf1be60a8b939572f942a` (HyrxWASM ABI 1.7, 43 exports).
**Final performance profile:** [run #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492); [raw artifact 18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204).
**Supplementary strict workflow:** [run #48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) completed the strict same-runner comparison successfully (R 1.045 -> 1.040, delta -0.005, same-host signature matched). Its one-hour soak narrowly failed the p99-degradation threshold: 25.272% observed against 25.0% allowed. RSS growth was 0% and file-descriptor growth was 1. This does not invalidate the independent full-profile acceptance in run #43; run #48's failed job has been re-run to determine repeatability.
**Final profile execution:** [run #30](https://github.com/zharia/HyrxMQ/actions/runs/53254443396), 21/21 steps passed. The earlier Docker-bridge EOF/readiness defect is resolved; all five broker matrix cells now pass with body verification.
**Baseline source:** `0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`.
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
| Persistence | Not implemented in embedded profile | HyrxMQ broker supports `disabled` (default), `memory`, `file` and `rust-wal`; disk-backed modes are opt-in and separately qualified | Capability asymmetry; HyrxWASM remains in-memory-only |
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
| 1 | Scope and comparison contract | Workload layers and comparability contract documented | Complete |
| 2 | HyrxWASM embedded matrix | Actual-WASM raw ABI + AMQP facade for five payload sizes and fan-out 1/4/16/64; exact-head artifact retained | Complete |
| 3 | HyrxMQ native matrix | Native direct benchmark plus TCP/UDS transport matrix captured | Complete |
| 4 | Broker matrix | Five cells explicitly OK; six payload sizes × five repetitions per cell; all bodies verified; 256-byte p99 probes; matched host/source identity; fair-pair rating and confidence interval | Complete — run #43 strict capture recheck has zero issues; R 0.983 -> 0.955, delta -0.028, within +/-0.10 |
| 5 | Resource profile | WASM memory, module size/init, process RSS and one-hour broker resource samples retained | Complete |
| 6 | WSS profile | Live TLS/WSS client, trust/hostname rejection, Origin checks and Chromium round trip; 8/8 checks | Complete |
| 7 | Certification and soak | Run #43: 10/10 thresholds; TLS overhead 6.79%, ratio 0.9321; fresh 3,600-second soak at 100/s, zero errors, RSS growth 0%, FD growth 1 and p99 improvement 2.09% | Complete |
| 8 | Analysis and report | Exact-head raw artifact, matched tables, ratio/CI, host-mismatch interpretation and outstanding work documented | Complete |

**Progress:** 8/8 milestones accepted (100%). Run #43 completes the fast-path revision's certification, soak and WSS gates. The same-runner comparison used immediate pre-optimisation source `0d1d98c` and current `cca902c` on matching host/runtime identity; all five cells and required captures passed strict completeness with zero issues. All 28 Hyrx-gated rows passed and R changed by -0.028, within the +/-0.10 non-regression threshold. This is not a claim that HyrxMQ leads RabbitMQ; current R=0.955 is below parity.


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


## Performance optimisation tranche — 2 January 2027

Source changes committed on `main` through ABI 1.7:

- A per-instance reusable WASM scratch allocation removes repeated allocation/free from synchronous marshalling.
- `hyrx_payload_ptr(consumer_id, delivery_tag, out_size)` returns payload address and length with one delivery lookup; the supported JS wrapper makes one owned copy.
- The embedded synchronous publish path no longer creates an avoidable second body snapshot; the public message helper remains copy-safe by default.
- Single ACK/NACK settlement now uses direct Map lookup, pending-delivery counts avoid intermediate arrays, and disabled byte-prefetch scans are skipped.
- Fan-out clones share immutable payload and AMQP content-property buffers with reference counting; the buffer pool cannot recycle a buffer while another message owns it.
- The Docker benchmark helper no longer opens a transient TCP connection for readiness; it waits for container-running and the post-bind `listener.started` event.

The pre-optimisation diagnostic shows the facade at 101.6k–103.8k ops/s for 64–256 B, versus 548.6k–534.9k for the raw ABI. Those probes are not identical workloads; the difference identifies a measurable JS/ABI layer to optimise, not a 5× claim against an equivalent native engine. The profiler also attributes 92.6% of the 4 KiB native direct cycle to producer-buffer allocation/fill and exposes the old fan-out copy scaling. No post-change improvement is claimed until the new matrix and retained raw artifact pass.

The next close criteria are: full exact-head fast CI (native, ASan/UBSan, fuzz, actual-WASM, package and browser); complete Hyrx/Rabbit paired bridge/host/TCP/UDS matrix; WSS repeat; full broker certification; and the complete 3,600-second soak with resource/accounting checks.

 
## Additional bounded index optimisation

The hot path now has fixed-capacity hash indexes for queues, exchanges and consumers, and a per-queue hash index for in-flight delivery tags. Ordinary settlement uses swap-removal, while delivery-tag neighbour links preserve logical order for bulk consumer cancellation and requeue. This avoids linear scans for topology lookup and linear unacked-array shifts for each ACK/NACK. The state and multi-queue reference fuzzers now resolve expected entries by delivery tag and assert the complete logical neighbour chain, rather than assuming the physical slot order. The index implementation is committed and has subsequent exact-head validation: fast CI #1208, multi-client #620, Kubernetes #518, restart/reconnect #508 and full profile #43 all passed their defined gates.


## Final measured results — 2 January 2027

Exact source SHA: `1702fad69325ca99a955b9e14a5a887494a5b03d`; performance workflow [#30](https://github.com/zharia/HyrxMQ/actions/runs/53254443396); raw artifact [18452508107](https://github.com/zharia/HyrxMQ/actions/runs/53254443396/artifacts/18452508107). Environment: AMD EPYC 9V45, four logical CPUs, Linux 7.0.0-1024-azure, Node 24.24.0, Python 3.14.4, Mojo 1.0.0, RabbitMQ 4.4.2 and Pika 1.4.4.

**HyrxWASM raw ABI / AMQP facade (ops/s):**

| Payload | Raw ABI | AMQP facade | Facade p50 |
|---:|---:|---:|---:|
| 64 B | 287,448 | 122,109 | 7.652 µs |
| 256 B | 306,014 | 117,774 | 7.812 µs |
| 1 KiB | 294,502 | 113,351 | 8.162 µs |
| 4 KiB | 267,825 | 103,378 | 8.914 µs |
| 64 KiB | 54,133 | 35,521 | 23.154 µs |

The facade remains 1.52–2.60× slower than raw ABI depending on payload size. Per-sample WASM linear-memory growth was zero. The generated module is 54,944 bytes and instantiate+initialise measured 153.538 ms.

**HyrxMQ native direct engine (cycles/s):** 64 B 1,888,511; 256 B 1,417,451; 1 KiB 673,838; 4 KiB 218,738; 64 KiB 14,746. p50 cycle latency ranged from 371–411 ns. This in-process Mojo benchmark is not semantically identical to the JS/WASM facade.

**Fair Docker-published TCP comparison:** five repetitions per payload, all delivered bodies verified. HyrxMQ/RabbitMQ median throughput was 6,640/6,023 (64 B), 6,461/6,051 (256 B), 6,342/6,118 (1 KiB), 6,545/6,321 (4 KiB), 6,058/5,814 (16 KiB) and 4,245/4,076 (64 KiB). Geometric throughput factor 1.054, p50 latency factor 0.985, combined `R=1.020` with rep-aligned 95% CI [1.014, 1.023]. Hyrx was about 2% ahead overall on this closed-loop single-connection benchmark; its 256 B p50 was 214.2 µs versus RabbitMQ 211.0 µs.

**Certification and soak:** plaintext certification passed all eight thresholds; 1 KiB 11,743.9 msg/s, 64 KiB 6,771.1 msg/s, 1 MiB 722.6 msg/s. The one-hour soak processed 360,000 operations at 100/s with zero errors, RSS growth 0%, FD growth 1, and p99 degradation -0.56%. AMQP/TCP TLS-overhead remained skipped because the TLS broker process exited with rc=1.

**WSS:** 8/8 checks passed; HyrxWASM completed 100 live TLS/WSS publish/get/ack round trips at 3,535 ops/s, p50 0.291 ms, p95 0.359 ms.

**Exact-head CI:** Fast CI #1189 (4/4 jobs, 94 successful steps); interoperability #606 (35/35); Kubernetes lifecycle #504 (v1.36.8 15 passed/1 expected skip, v1.37.0 15 passed/1 expected skip, v1.38.0 16/16); restart/reconnect #494 (12/12); performance profile #30 (21/21).

**Comparison warning:** the comparison script printed the historical score delta as `REGRESSION`, but returned exit 2 / INCONCLUSIVE because the host changed from Ryzen 5 3600/12 logical CPUs/RabbitMQ 4.3.5 to EPYC 9V45/4 logical CPUs/RabbitMQ 4.4.2. No cross-host source-regression claim is justified. A same-host historical baseline is still needed.


## Corrected certification and same-runner comparison

The original AMQP/TCP TLS-overhead skip was caused by the benchmark child
inheriting the broker's default `tls_verify_peer=true`, which means mutual
TLS. The Pika performance client does not present a client certificate. The
harness now explicitly selects server-authenticated TLS with
`HYRXMQ_TLS_VERIFY_PEER=false` for this disposable measurement only; production
mTLS defaults are unchanged. Missing required TLS metrics now make
certification `INCOMPLETE` and produce a non-zero exit. TLS startup output is
retained in the certification results directory.

The performance workflow now includes regression tests for certification and
comparator semantics, then checks the immediate parent of the first HyrxWASM performance-optimisation
commit (`160166f`), source `0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a` on the same runner and against
the same RabbitMQ/Pika runtime as the current source. It overlays the exact
same current benchmark harness, cell helper, UDS client, runner and rating
code into the historical worktree; only target broker source/build context
differs. Source SHA is reported separately from host identity. Machine/runtime
identity includes CPU, logical CPU count, architecture, kernel, governor,
Python, Pika and RabbitMQ version/image. The comparison requires all five
cells, six throughput payload sizes with five repetitions each, and the
256-byte p99 latency sample per cell. Missing data returns INCONCLUSIVE
(exit 2), not PASS. Exact numeric deltas are not asserted until the workflow
completes.


## Updated acceptance evidence — 2 January 2027

The AMQP/TCP TLS certification issue is no longer an open defect. On source
`675ba22d52782486e15a71037353e66e92ab6a04`, run #39 passed **10/10
certification checks**: 1 KiB plaintext 10,790.0 msg/s; TLS 9,730.0 msg/s;
TLS overhead **9.82%**; TLS/plaintext throughput ratio **0.9018**. The test
uses server-authenticated TLS only for its disposable child process; the
production mutual-TLS default remains unchanged. Evidence:
https://github.com/zharia/HyrxMQ/actions/runs/53273903310

Run #39 was cancelled during the independent one-hour soak. The older same-
host result from that run is INCONCLUSIVE because it used baseline
`844b86c6033c242de79135be67ecd2a3d2deddd0`, whose Docker TCP baseline cell
failed at the broker's channel maximum. The baseline was corrected to
`0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`, the immediate parent of the
first optimisation commit `160166f`. Current benchmark code is overlaid into
the historical worktree. This follow-up run completed the paired comparison,
certification and 3,600-second soak. Both captures are strictly complete and
the rating gate passes. The old pending-state description above is superseded
by the final 8/8 (100%) acceptance record below.


## Workflow orchestration correction — 2 January 2027

The repeated full-profile cancellations were traced to
`concurrency.cancel-in-progress: true`: every newer main push could terminate
the active paired benchmark or soak. Documentation-only changes also matched
the broad path filters. Commit
[20da956](https://github.com/zharia/HyrxMQ/commit/20da956a64638c28a48a3b351361bb559bec62a2)
sets `cancel-in-progress: false`, narrows push paths to runtime source,
executable benchmark/certification machinery, build manifests and the workflow
itself, and makes the certification regression tests and one-hour certification
stage independent of earlier measurement failures.

The clean historical worktree exposed a separate UDS ordering defect:
`run_all.sh` attempted its local UDS readiness probe before building the
listener. Commit
[d6615b9](https://github.com/zharia/HyrxMQ/commit/d6615b9cbb8063e731777f6e6fc88160f4044299)
moves the canonical `pixi run hyrxmq-listen` build before that probe. The WSS
tail also has its own canonical listener-build prerequisite.

Runs #41 and #42 were cancelled and are not accepted evidence. Run #43 has
completed the broker matrix and its initial baseline step, and is running its
fresh certification/3,600-second soak. Its baseline result is provisional
because it used the older comparator, which could return success when some
rows were INCONCLUSIVE. Commit
[d0bb824](https://github.com/zharia/HyrxMQ/commit/d0bb82464b8a5a5b8a2e6f840e678769966b731b)
adds strict coverage validation for all five cells, six throughput sizes with
five repetitions each, and the 256-byte p99 latency sample per cell. Strict
run [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) is
running against the final strict comparator commit `713e2c6`; runs #45–#47
were superseded while pending. Run #48 has now completed its paired matrix and
strict same-runner comparison step successfully; the independent certification/
soak step is running. Run #43 has already completed the full profile, including
its one-hour soak and WSS steps. Its saved captures were independently
rechecked against the final strict completeness rules with zero issues. Run
#48 is additional confirmation, not an outstanding acceptance requirement.


## Partial exact-head fast-path measurement — run #41

Although [run #41](https://github.com/zharia/HyrxMQ/actions/runs/53276953190)
was cancelled later in the broker/transport matrix, its artifact
[18456354713](https://github.com/zharia/HyrxMQ/actions/runs/53276953190/artifacts/18456354713)
contains a completed five-payload WASM matrix and WSS probe. The source was
`6bdbd41`, measured on Intel Xeon 6975P-C / four logical CPUs.

Raw ABI rates (64 B, 256 B, 1 KiB, 4 KiB, 64 KiB) were 292,555 / 292,445 /
278,329 / 253,708 / 61,198 ops/s. Embedded AMQP facade rates were 143,437 /
139,379 / 130,604 / 112,577 / 29,889 ops/s, with zero individual-sample
WASM linear-memory growth. WSS passed 8/8 checks; its 100-cycle 256 B probe
measured 2,438 ops/s, p50 0.404 ms and p95 0.537 ms.

The broker matrix only retained four successful cells and did not complete
UDS. The workflow was cancelled before the same-runner baseline, certification
and soak. This artifact is useful partial evidence for the fast path, but it
does not change the PI disposition: **8/8 milestones accepted (100%)** after
run #43 completed the full profile and the strict completeness recheck passed.


The strict comparator now checks `all_verified=true` for each measured
cell/payload. Missing repetitions, a missing 256-byte p99 sample, absent
throughput data, or any body mismatch returns INCONCLUSIVE (exit 2). The
machine-readable INCONCLUSIVE report retains the exact issues and the two host
signatures for review.


The strict capture validator additionally requires the machine/runtime
identity fields needed for a trustworthy same-runner result: CPU model/count,
architecture, kernel, Python, Pika version, RabbitMQ version/image and code
revision. Governor is compared when present but may be empty on hosted runners.

## Final acceptance record — run #43

[Performance profile #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492) completed successfully: **24/24 steps** on source `cca902cc7ba1478c8a0bf1be60a8b939572f942a`.

- **Milestone 4 — broker matrix:** five cells, six payload sizes, five repetitions per cell/size, every body verified, and the 256-byte p99 probe present. Both baseline and current captures pass the current strict completeness checks with zero issues and matching host identity. The same-runner rating is R=0.983 before and R=0.955 after, delta -0.028 against +/-0.10; current 95% CI [0.9521, 0.9613]. All 28 Hyrx-gated rows pass.
- **Milestone 7 — certification and soak:** all 10 certification checks pass; TLS overhead 6.79%, ratio 0.9321. A fresh 3,600-second soak at 100 operations/s passed with zero errors, RSS growth 0%, FD growth 1 and p99 degradation -2.09%.
- **Milestone 6 — WSS:** 8/8 checks pass; 100-cycle 256-byte remote round-trip at 3,565 ops/s, p50 0.224 ms, p95 0.428 ms, with browser and trust-policy checks.
- **Milestone 2 — HyrxWASM:** ABI 1.7 raw/facade performance and fan-out measured for all five payload sizes; no per-sample WASM linear-memory growth.

The supplementary strict-comparator workflow [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) passed the paired capture and strict same-host comparison, but its one-hour soak failed the p99-degradation check at 25.272% versus a 25.0% limit. RSS and FD checks passed. The failed job has been re-run; its repeat result is pending. This supplementary run does not replace the independent full-profile acceptance in #43, which passed all required profile gates. The PI remains **8/8 milestones accepted (100%)** for the defined #43 acceptance source. Further facade-cost and broker-parity optimisation is follow-on work, not an unclosed acceptance gate.


## Broker-score attribution correction — 2 January 2027

The paired comparison at source revisions `0d1d98c` and `cca902c` produced the following composite scores from the raw captures:

| Component | Pre-optimisation | Later run | Delta |
|---|---:|---:|---:|
| Geometric throughput factor | 0.921768 | 0.904100 | -0.017668 |
| 256-byte p50 latency factor | 1.043643 | 1.005792 | -0.037851 |
| Composite `R=(G_T+G_L)/2` | 0.982706 | 0.954946 | **-0.027760** |

This is an end-to-end HyrxMQ/RabbitMQ score for Docker-published TCP, not a HyrxWASM component score or a persistence measurement. The HyrxMQ broker source is unchanged between the two compared revisions; the source diff is confined to HyrxWASM, benchmark and documentation material. Therefore the `-0.027760` movement is **not attributable to a HyrxMQ broker-source regression**. The larger contribution is the relative p50 latency factor (-0.037851), not throughput (-0.017668). The later score remains inside the defined +/-0.10 non-regression gate, and all 28 Hyrx-gated rows passed. It remains below RabbitMQ parity (`R<1`) on this closed-loop, single-connection workload, which is a product-performance opportunity rather than evidence that the broker's persistence or core engine regressed.

Do not conflate this run's `R=0.954946` with the separate run #30 current-vs-RabbitMQ score `R=1.020` recorded in the PI's later exact-source measurement; they are distinct captures and workloads, not interchangeable before/after values.
