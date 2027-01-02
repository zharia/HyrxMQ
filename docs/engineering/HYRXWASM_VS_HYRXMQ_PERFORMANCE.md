# HyrxWASM vs HyrxMQ — performance profile

**Status:** The latest full profile is complete: [run #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492), source `cca902cc7ba1478c8a0bf1be60a8b939572f942a`, 24/24 workflow steps passed. It closes the fresh certification/soak and same-runner comparison requirements for the guarded default-exchange fast-path revision. The raw artifact is [18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204). Both paired captures were revalidated against the current strict completeness contract with zero issues and no host mismatch; the rating gate is PASS (R=0.983 -> 0.955, delta -0.028, limit +/-0.10). The score is below parity and is not reported as a performance win. A subsequent formal strict-gate workflow [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) remains active as an additional CI confirmation.
**Latest measured execution:** [Performance profile run #30](https://github.com/zharia/HyrxMQ/actions/runs/53254443396), source `1702fad69325ca99a955b9e14a5a887494a5b03d`; [raw artifact 18452508107](https://github.com/zharia/HyrxMQ/actions/runs/53254443396/artifacts/18452508107).
**Diagnostic history:** Earlier runs #13 and #15 are retained below as historical development evidence, not current-source performance results.

## Diagnostic environment

Intel Xeon 6975P-C, four logical CPUs, Linux 7.0.0-1021-aws, Node 22, Python 3.14.4, Pika 1.4.4, RabbitMQ 4.4.2. The environment differs from the first diagnostic run; cross-run deltas are therefore not a controlled regression comparison.

## HyrxWASM embedded measurements

| Payload | Raw ABI cycles/s | Raw ABI p50 | AMQP facade cycles/s | Facade p50 | Facade p95 |
|---:|---:|---:|---:|---:|---:|
| 64 B | 548,618 | 1.668 µs | 101,550 | 7.642 µs | 20.220 µs |
| 256 B | 534,880 | 1.734 µs | 103,797 | 7.676 µs | 19.709 µs |
| 1 KiB | 461,402 | 2.077 µs | 94,812 | 8.489 µs | 21.016 µs |
| 4 KiB | 286,240 | 3.398 µs | 70,669 | 11.493 µs | 25.706 µs |
| 64 KiB | 32,754 | 29.814 µs | 12,215 | 66.094 µs | 116.693 µs |

The raw ABI test preallocates its buffers outside the timed loop. The AMQP facade test includes semantic validation, envelope/content-header encoding, WASM marshalling, delivery materialisation and settlement. It is not a pure engine-to-engine comparison. The raw ABI is roughly 5.1–5.3× the facade rate at 64–256 B in this run, exposing a material wrapper/marshalling cost. WASM linear memory did not grow during any measured payload-size sample. The artefact was 41,349 bytes; instantiate plus initialisation took 95.109 ms.

### Fan-out

256 B payload, embedded AMQP facade:

| Destinations | Messages/s | Deliveries/s | p50 |
|---:|---:|---:|---:|
| 1 | 75,540 | 75,540 | 9.275 µs |
| 4 | 30,954 | 123,817 | 24.465 µs |
| 16 | 9,397 | 150,356 | 94.740 µs |
| 64 | 1,751 | 112,066 | 541.789 µs |

The diagnostic fan-out run predates the optimisation below: each destination previously received a full payload and content-properties copy. The new clone path shares those immutable buffers with checked reference counting while keeping independent envelope metadata. The pre-change fan-out rates are historical baseline data; post-change scaling must be remeasured before claiming an improvement.

## Native engine diagnostic

The Mojo direct-engine loop reported 1,626,308, 1,105,914, 474,900, 144,400 and 9,600 cycles/s at 64 B, 256 B, 1 KiB, 4 KiB and 64 KiB respectively. Its latency probe excludes some payload-copy costs and the harness does not have identical semantics to the JS facade, so these figures are contextual, not a headline ratio.

The phase profiler attributes most large-payload time to producer-buffer allocation/fill: 6.442 µs or 92.6% of the 4 KiB profiled cycle. At 64 B, the measured split was allocation 20.6%, routing 34.8%, delivery 26.3%, acknowledgement 18.3%. Fan-out marginal destination clones were measured separately. The persistence FFI A/B probe was approximately 96.5% of the native Mojo baseline for its sync-and-directory-fsync workload; persistence FFI is not the identified throughput bottleneck for this broker profile.

## Transport and broker matrix

Reference RabbitMQ over Docker-published TCP measured approximately 6,193, 6,341, 6,104, 6,224, 5,515 and 3,512 messages/s at payload sizes 64 B through 64 KiB. Hyrx native TCP measured approximately 10,630, 10,412, 10,192, 9,538, 8,821 and 5,797 messages/s; Hyrx UDS measured 11,796, 11,390, 11,407, 10,596 and 9,534 messages/s (the 64 KiB UDS sample is recorded in the raw artifact).

**The first Docker-bridge comparison was inconclusive.** Both bridge and host-network throwaway Hyrx cells terminated on first connection because Flare's path resolver tried the relative `build/libflare_tls.so` fallback from the wrong working directory. The listener initially bound successfully, so a TCP port-open probe alone did not detect the later FFI loading failure. The current `main` tip corrects the image by staging the shim at `/opt/hyrx/build/libflare_tls.so` and setting `WORKDIR /opt/hyrx`, so Flare's relative fallback resolves correctly. Workflow run `53249789925` is exercising that correction in both Docker network modes; closure remains pending its broker-matrix result.

The baseline comparison report flagged 13 apparent regressions, but its host signature changed materially: baseline AMD Ryzen 5 3600 / 12 logical CPUs / RabbitMQ 4.3.5 / HyrxMQ `49df444`; current AMD EPYC 9V74 / 4 logical CPUs / RabbitMQ 4.4.2 / HyrxMQ `96ccde4`. The comparison explicitly states it is not trustworthy. The regression gate now returns INCONCLUSIVE on a host-signature change; the workflow separately requires all five current broker cells to be `OK`. This preserves the deltas for inspection without mislabelling cross-machine variation as a product regression.

## WSS and browser qualification

The live WSS probe completed 100 publish/get/ack round trips over TLS at 3,369 ops/s for 256 B, with p50 0.320 ms and p95 0.351 ms. Chromium completed the AMQP publish/get/ack flow over the live WSS endpoint, and the full browser probe reported 8/8 checks passed. These are networked WSS results, not embedded-engine rates.

## Implemented optimisation tranche

The current patch addresses measured JS/ABI overhead while preserving the public API's owned-payload semantics:

1. Reuse a per-instance WASM scratch allocation across synchronous input/output marshalling instead of allocating/freeing it for every publish, metadata read, stats query, and string call. Growth replaces the scratch block only when the requested capacity exceeds the retained capacity; shutdown and successful instance replacement release it through the correct instance allocator.
2. Add ABI 1.7 `hyrx_payload_ptr()`, a borrowed, read-only pointer valid only while the delivery remains outstanding. The JS facade copies directly from the engine-owned WASM payload into one independent JS `Uint8Array`; it no longer asks C to copy into a temporary WASM buffer and then copies that temporary buffer into JS.
3. Keep the public `message()` helper's defensive body snapshot as its default, but let the synchronous embedded-channel publish path borrow the caller's view during the call. The engine takes its own copy before returning, so no caller-owned view is retained. Reuse one module-level `TextEncoder` and avoid an unnecessary copy of already-binary AMQP content-property input before the synchronous WASM copy.
4. Avoid the default-off byte-prefetch scans in `nextDelivery()`, count pending deliveries without allocating intermediate arrays, and provide O(1) Map lookup for single ACK/NACK settlements instead of spreading/filtering the entire pending-delivery map.
5. Share immutable payload and AMQP content-property buffers between fan-out clones with reference counting; envelope headers and routing identity remain independently owned. The native C test asserts shared references and release on replacement/destruction.
6. Correct the broker benchmark container's Flare FFI lookup by staging `libflare_tls.so` beneath `/opt/hyrx/build` and setting the image working directory to `/opt/hyrx`; the current comparative run checks both Docker networking modes.

These changes are implementation claims only until the follow-up workflow verifies the new ABI, ownership rules, runtime image and throughput.

## Outstanding acceptance gates

| Gate | Diagnostic result | Required closure evidence |
|---|---|---|
| Actual-WASM smoke + ABI ownership | Prior ABI 1.6 suite passed; ABI 1.7 requires rerun | Actual WASM smoke, native tests, ASan/UBSan, fuzz and browser client tests pass with ABI 1.7 |
| Facade throughput | 101.6k–103.8k ops/s at 64–256 B before optimisation | Re-run the same matrix; retain raw JSON and report delta by payload |
| Fair RabbitMQ/Hyrx TCP comparison | Inconclusive because Docker Hyrx cells crashed on Flare FFI resolution | Both Docker bridge and host-network cells return `OK`; complete all five broker cells |
| Full broker certification | Not run after matrix failure | Certification suite passes |
| One-hour soak | Skipped after matrix failure | Full 3,600-second soak passes with accounting and memory invariants |
| WSS/browser | 8/8 passed before the ABI 1.7 change | Rerun 8/8 after the ABI and JS marshalling changes |

No missing or failed measurement is converted into a performance rating. The fair engine comparison, one-hour soak and post-change resource profile remain release gates.


## ABI 1.7 optimisation status

The implementation reuses per-instance WASM scratch storage, returns delivery payload address and length in one ABI call, makes one owned host copy, removes an avoidable embedded-message snapshot, reduces single ACK/NACK lookup to a direct Map access, avoids disabled byte-prefetch scans, and shares immutable fan-out payload/content-property storage with guarded reference counting. The baseline in this document predates these changes. No post-change throughput delta is claimed until an exact-head benchmark artifact is available.

 
## Indexed hot-path structures — implementation added after the baseline

The engine now resolves queue names, exchange names and consumer IDs through fixed-capacity open-addressed hash indexes with tombstones. The indexes are bounded against the existing topology limits (512 name slots per registry; 2,048 consumer-ID slots), and index positions are repaired when the underlying compact arrays shift during deletion. Name entries refer to the stable heap-owned queue/exchange objects, avoiding stale key pointers when the pointer arrays compact.

Unacknowledged delivery tags now use a per-queue hash index sized to at least twice the queue capacity. ACK/NACK/discard swap-remove the physical array entry and repair the moved tag's index instead of shifting all later deliveries. A separate tag-linked logical order chain preserves the original delivery order for consumer cancellation/requeue. This separation is deliberate: O(1) settlement must not change message redelivery order. Regression and state-model tests verify key deletion/reuse, tag lookup, index updates, and order-chain integrity. The exact-head fuzz rerun is the release gate for these changes.


## Final exact-head results — 2 January 2027

**Measured source:** `1702fad69325ca99a955b9e14a5a887494a5b03d`  
**Performance profile:** [run #30](https://github.com/zharia/HyrxMQ/actions/runs/53254443396) — 21/21 steps passed.  
**Raw evidence:** [artifact 18452508107](https://github.com/zharia/HyrxMQ/actions/runs/53254443396/artifacts/18452508107).  
**Environment:** AMD EPYC 9V45, four logical CPUs, Linux 7.0.0-1024-azure, Node 24.24.0, Python 3.14.4, Mojo 1.0.0, RabbitMQ 4.4.2, Pika 1.4.4.

### HyrxWASM embedded throughput

| Payload | Preallocated raw ABI ops/s | AMQP facade ops/s | Facade p50 | Facade p95 |
|---:|---:|---:|---:|---:|
| 64 B | 287,448 | 122,109 | 7.652 µs | 11.758 µs |
| 256 B | 306,014 | 117,774 | 7.812 µs | 14.361 µs |
| 1 KiB | 294,502 | 113,351 | 8.162 µs | 14.712 µs |
| 4 KiB | 267,825 | 103,378 | 8.914 µs | 15.664 µs |
| 64 KiB | 54,133 | 35,521 | 23.154 µs | 42.133 µs |

The wrapper/facade path is still about 2.35–2.60× slower than the raw ABI at 64 B–4 KiB, and 1.52× slower at 64 KiB. This is the remaining embedded overhead to optimise. The earlier run measured a 5.1–5.3× small-message gap, but it ran on an Intel Xeon 6975P-C rather than this AMD host; the ratio contraction is useful diagnostic evidence, not a machine-controlled speedup claim. WASM linear memory did not grow during any individual payload-size sample. The module is 54,944 bytes; instantiate plus initialisation took 153.538 ms.

### Native HyrxMQ direct-engine benchmark

| Payload | Cycles/s | p50 cycle latency |
|---:|---:|---:|
| 64 B | 1,888,511 | 371 ns |
| 256 B | 1,417,451 | 380 ns |
| 1 KiB | 673,838 | 380 ns |
| 4 KiB | 218,738 | 371 ns |
| 64 KiB | 14,746 | 411 ns |

These are native Mojo in-process publish/consume/ack cycles. They are not directly equivalent to the WASM facade cycle, which includes JavaScript AMQP semantics and host-side delivery materialisation.

### Fan-out after shared-buffer implementation

256 B payload, 1,000 measured publications per cell:

| Destinations | Messages/s | Deliveries/s | p50 |
|---:|---:|---:|---:|
| 1 | 110,858 | 110,858 | 8.102 µs |
| 4 | 42,995 | 171,982 | 20.640 µs |
| 16 | 12,258 | 196,122 | 71.577 µs |
| 64 | 3,197 | 204,610 | 284.214 µs |

The shared-buffer fan-out path is operational and measured. Per-message rate still falls as destinations increase, while total delivery rate rises; 64-way fan-out is not constant-cost.

### HyrxMQ vs RabbitMQ — fair Docker-published TCP pair

Five repetitions per payload, same Pika client and Docker-published bridge path; all bodies verified:

| Payload | RabbitMQ msgs/s | HyrxMQ msgs/s | Hyrx throughput ratio |
|---:|---:|---:|---:|
| 64 B | 6,023 | 6,640 | 1.102× |
| 256 B | 6,051 | 6,461 | 1.068× |
| 1 KiB | 6,118 | 6,342 | 1.037× |
| 4 KiB | 6,321 | 6,545 | 1.035× |
| 16 KiB | 5,814 | 6,058 | 1.042× |
| 64 KiB | 4,076 | 4,245 | 1.042× |

The fair-pair geometric throughput factor was 1.054; the p50-latency factor was 0.985 (at 256 B, RabbitMQ p50 211.0 µs vs HyrxMQ 214.2 µs). The combined performance rating was **R = 1.020**, with rep-aligned 95% CI **[1.014, 1.023]**. Thus HyrxMQ was modestly ahead overall on this closed-loop, single-connection workload: a 5.4% geometric throughput advantage was partly offset by 1.5% worse p50 latency. This is not an open-loop producer, concurrent-client, durable-ack or production-capacity result.

Other Hyrx transports (median msgs/s, 64 B through 64 KiB): Docker host-network TCP 9,335 / 9,216 / 9,057 / 8,610 / 7,729 / 5,281; native loopback TCP 11,615 / 11,572 / 11,735 / 11,115 / 10,088 / 6,611; UDS 14,925 / 15,047 / 14,663 / 14,380 / 13,071 / 8,293.

The historical regression comparison printed `R 1.442 -> 1.020`, but the comparator correctly returned **INCONCLUSIVE (exit 2)** because the host signature changed: baseline AMD Ryzen 5 3600/12 logical CPUs/RabbitMQ 4.3.5 versus current AMD EPYC 9V45/4 logical CPUs/RabbitMQ 4.4.2. The apparent cross-host rating regression is not evidence of a source regression. A trustworthy historical delta requires a new baseline and repeat on the same host signature.

### Broker certification, soak and WSS

- Plaintext broker certification: **PASS**. Throughput was 11,743.9 msg/s at 1 KiB, 6,771.1 msg/s at 64 KiB and 722.6 msg/s at 1 MiB. Corresponding p99 latencies were 0.1258 ms, 0.1890 ms and 1.6198 ms. Memory probe measured 160 bytes/message.
- One-hour broker soak: **PASS**, 3,600 seconds, 721 samples, 360,000 operations at 100 operations/s, 1 KiB payload, zero errors, broker alive at end. RSS remained 176,000 KiB (0.0% growth); file descriptors 8 at start/end (maximum 9); p99 changed from 0.2263 ms in the first half to 0.2251 ms in the second (-0.56%).
- Live TLS/WSS: **8/8 PASS**. The HyrxWASM client completed 100 publish/get/ack round trips at 3,535 ops/s (256 B; p50 0.291 ms, p95 0.359 ms). Certificate trust/hostname rejection, TLS 1.3 upgrade and Origin allowlist checks passed; Chromium also completed the live WSS round trip.
- AMQP/TCP TLS overhead was subsequently measured in [run #39](https://github.com/zharia/HyrxMQ/actions/runs/53273903310): **10/10 PASS**, 1 KiB plaintext 10,790 msg/s, TLS 9,730 msg/s, 9.82% overhead and throughput ratio 0.9018. The test selected server-authenticated TLS only for the disposable benchmark process; the production mTLS default remains unchanged. This is separate evidence from the 8/8 WSS checks.

### Exact-head CI disposition

On the measured source SHA, all workflow runs completed successfully:
- Fast CI #1189: 4/4 jobs green — broker image 16/16, browser compatibility 11/11, Router/regression 40/40, native/WASM 27/27.
- Multi-client interoperability #606: 35/35.
- Kubernetes lifecycle #504: v1.36.8 15 passed/1 expected image-build skip; v1.37.0 15 passed/1 expected image-build skip; v1.38.0 16/16.
- Restart/reconnect churn #494: 12/12.
- Performance profile #30: 21/21.

### Remaining work

1. Complete a fresh 3,600-second soak on the later default-exchange fast-path source. The earlier run #30 soak passed on its own source revision; run #39 passed TLS certification but was superseded during its soak.
2. Complete and review the corrected same-runner pre-optimisation comparison. Run #39's attempt used a baseline whose Docker TCP cell failed with `channel_max exceeded`, so its aggregate result remains INCONCLUSIVE.
3. Re-measure the current HyrxWASM AMQP facade after the guarded publish fast path before prioritising further facade optimisation. The 1.52–2.60× gap is the preceding source's measurement and must not be presented as the post-change result.



## Certification corrections and current gate

The original performance profile showed plaintext broker certification and a
one-hour soak passing, but the AMQP/TCP TLS-overhead cell was skipped. Root
cause: the broker default `tls_verify_peer=true` denotes mutual TLS and
requires a client certificate plus a configured CA; the benchmark client only
presents the server-side self-signed test certificate. The harness now sets
`HYRXMQ_TLS_VERIFY_PEER=false` only for this benchmark child process, which
tests ordinary server-authenticated TLS without weakening production defaults.

A missing required check now produces `INCOMPLETE`, and the certification
command exits non-zero for every result other than a full `PASS`. TLS startup
child logs are retained as `results/tls-startup-*.log`. Automated tests cover
the test-only TLS policy, fail-closed verdict and persistent startup log.
The profile workflow captures the immediate parent of the first HyrxWASM
performance-optimisation commit (commit `160166f`), source
`0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`, and compares it with the
optimised source on the same host and RabbitMQ/Pika runtime. It overlays
identical current benchmark harness, cell helper, UDS client, runner and
rating code into the historical worktree; only target broker source/build
context differs. The comparison requires five cells, six payload sizes,
five repetitions, verified bodies, 256-byte p99 probes and matched host
identity. Run #43 met the complete contract: both captures had zero strict
completeness issues, no host mismatch, and all 28 Hyrx-gated rows passed.
The rating gate passed at R 0.983 -> 0.955 (delta -0.028, limit +/-0.10).


## AMQP/TCP TLS certification evidence — run #39

The initial TLS startup defect is resolved and empirically verified. The
broker's secure default `tls_verify_peer=true` requires mutual TLS. The
performance client has no client certificate, so the certification harness
now selects server-authenticated TLS with
`HYRXMQ_TLS_VERIFY_PEER=false` **only in the disposable benchmark child
process**. The production mTLS default and validation path are unchanged.

On source `675ba22d52782486e15a71037353e66e92ab6a04` (descendant of
HyrxWASM hot-path optimisation `5b58a86`), [performance profile run #39](https://github.com/zharia/HyrxMQ/actions/runs/53273903310)
reported **10/10 threshold checks passing**. The 1 KiB workload measured
10,790.0 messages/s plaintext and 9,730.0 messages/s over TLS:

- TLS throughput ratio: **0.9018**.
- TLS throughput overhead: **9.82%**.
- Configured acceptance: ratio at least 0.50 and overhead no greater than 60%.

This run was superseded during the independent 3,600-second soak. Therefore
the TLS cell is accepted, but run #39 does not constitute a completed fresh
one-hour soak for the newer HyrxWASM optimisation. The previous run #30 soak
passed on its earlier source revision; it must not be silently attributed to
the later fast path.

The earlier same-host comparison in run #39 used baseline
`844b86c6033c242de79135be67ecd2a3d2deddd0`. That historical broker did not
complete all Docker-published TCP cells (RabbitMQ reported channel maximum
exceeded), so the same-host rating was INCONCLUSIVE and is not used as a
regression verdict. The workflow baseline has since been corrected to
`0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`, the immediate parent of the
first optimisation commit `160166f`. The new comparison overlays the same
current benchmark harness, helpers, UDS client, runner and rating code into
the historical worktree while retaining historical broker source/build
inputs. It also checks CPU model/count, architecture, kernel, governor,
Python, Pika and RabbitMQ version/image; source revision is reported
separately. A completed run against that corrected baseline remains required.

## Separate frontend qualification

The dashboard's npm dependency lockfile was updated by the CI job only after
compatible npm audit fixes, clean installation, audit, lint and build passed.
The resulting lock includes Vite 8.4.6 and source-map-js 1.3.0; the high-severity
audit gate reported zero vulnerabilities. Dashboard lint is clean, and the
production TypeScript/Vite build passes. See the frontend README for build,
API and product-scope details.


## Workflow cancellation and recovery — 2 January 2027

Runs #41 and #42 were cancelled while long broker/transport measurements were
active. The cause was confirmed in the checked-in workflow:
`concurrency.cancel-in-progress: true` allowed every later main push to
terminate the running profile. Broad path filters also caused README and
report-only edits to launch a new full profile.

The workflow is now corrected in
[commit 20da956](https://github.com/zharia/HyrxMQ/commit/20da956a64638c28a48a3b351361bb559bec62a2):
`cancel-in-progress: false`; push filters now target runtime source,
executable benchmark/certification scripts, build manifests and the workflow
itself, not documentation-only edits. Certification regression tests and the
3,600-second certification/soak stage run independently with `always()`.
The same-runner comparison still requires a successful paired broker matrix.

A separate clean-worktree defect was fixed in
[commit d6615b9](https://github.com/zharia/HyrxMQ/commit/d6615b9cbb8063e731777f6e6fc88160f4044299):
`run_all.sh` now builds the listener with the canonical Pixi task before the
UDS readiness probe. The WSS tail similarly has an explicit canonical listener
build and runs the probe only when that build succeeds.

Run #43 was already active when commit 20da956 landed. It has since
completed all 24 steps, including the paired broker matrix, strict-complete
same-runner capture, 10/10 certification, 3,600-second soak and WSS 8/8.
Its first rating report used the pre-hardening comparator, but the saved
baseline/current JSON captures were independently checked against the final
strict validator with zero issues and no host mismatch. Strict-gate runs
#45–#47 were superseded while pending. Run [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558)
has now completed its own strict comparison step successfully; its separate
certification/soak stage is still running. Runs #41/#42 remain cancelled and
are not acceptance evidence.

### Partial exact-head measurement — run #41

The cancelled [run #41](https://github.com/zharia/HyrxMQ/actions/runs/53276953190)
retained a completed embedded WASM matrix and live WSS log in
[artifact 18456354713](https://github.com/zharia/HyrxMQ/actions/runs/53276953190/artifacts/18456354713).
The measured source was `6bdbd41e09161eecda93fccde321b43c9f740ea4`, on
Intel Xeon 6975P-C / four logical CPUs, Linux 7.0.0-1021-aws, Node 24.24.0,
Python 3.14.4 and Mojo 1.0.0. The generated module remained 54,944 bytes;
instantiate-plus-initialise was 136.605 ms.

| Payload | Raw WASM ABI ops/s | Embedded AMQP facade ops/s | Facade p50 | Facade p95 |
|---:|---:|---:|---:|---:|
| 64 B | 292,555 | 143,437 | 6.115 µs | 12.827 µs |
| 256 B | 292,445 | 139,379 | 6.251 µs | 14.339 µs |
| 1 KiB | 278,329 | 130,604 | 6.653 µs | 15.068 µs |
| 4 KiB | 253,708 | 112,577 | 7.715 µs | 17.192 µs |
| 64 KiB | 61,198 | 29,889 | 28.074 µs | 48.516 µs |

The measured facade/raw ratio was 2.04–2.25× in this runner sample. WASM
linear-memory delta was zero during every individual payload-size sample.
Fan-out at 256 B measured 97,212 / 46,028 / 13,803 / 3,400 messages/s for
1 / 4 / 16 / 64 destinations respectively; delivery rates were
97,212 / 184,112 / 220,843 / 217,581 deliveries/s.

The same artifact records **8/8 live WSS checks passing**, including TLS 1.3,
wrong-host and unrelated-trust-anchor rejection, Origin allowlisting and a
Chromium publish/get/ack round trip. The 100-cycle JavaScript WSS probe measured
2,438 round trips/s, p50 0.404 ms and p95 0.537 ms.

This is partial evidence, not a completed full profile. The broker matrix
recorded four cells as `OK` (RabbitMQ TCP, Hyrx Docker TCP, host-network TCP
and native TCP), but the UDS cell did not complete; the workflow was cancelled
before baseline/certification/soak acceptance. Its limited RabbitMQ-vs-Docker
pair showed a 0.885 geometric throughput ratio and 256 B p50 of 166.508 µs
(RabbitMQ) versus 225.505 µs (HyrxMQ). These values are from the same host but
are not a full five-cell rating and do not establish a source regression.
Do not compare them as a measured improvement over the EPYC run #30 table.


## Strict comparison-gate correction — 2 January 2027

Run #43 completed the paired broker matrix and same-runner baseline step, then
entered the independent certification/soak stage. Its comparison used the
older comparator and is provisional because that version could exit zero when
some rows were marked INCONCLUSIVE.

Commit [d0bb824](https://github.com/zharia/HyrxMQ/commit/d0bb82464b8a5a5b8a2e6f840e678769966b731b)
adds `--require-complete` and changes the default comparator exit contract:
missing cells or payload metrics produce exit 2 rather than a pass. Strict
mode requires five broker cells, six throughput payload sizes with five
repetitions each, and the 256-byte p99 latency sample per cell. This matches
the actual harness (latency is collected at 256 B only, not at all six sizes).
The regression tests explicitly cover missing cells, sizes, repetitions and
latency probes.

Strict-gate run [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558)
is the additional formal CI execution against commit `713e2c6`, which adds
required host-identity presence after the metric/body checks. Runs #45–#47
were superseded while pending by later hardening commits. Run #43 has since
completed certification and the one-hour soak. Its stored baseline/current
captures were independently rechecked against the current strict validator:
zero completeness issues, all body-verification flags true, all required host
fields present and no host-signature mismatch.


### Body-integrity gate

Strict comparison also requires the benchmark harness's `all_verified=true`
flag for every cell/payload throughput record. A cell with a body mismatch
cannot be promoted into a performance comparison even if it contains five
finite throughput samples. When capture validation fails, the comparator
writes an INCONCLUSIVE JSON report containing the precise coverage/body
verification issues and both host signatures, then exits 2.


The final completeness contract also requires both captures to carry the
machine/runtime identity fields used by the host comparator: CPU model/count,
architecture, kernel, Python, Pika version, RabbitMQ version/image and source
revision. CPU governor is compared when supplied but is not mandatory because
hosted runners may expose an empty governor value.


The strict-gate attempt [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558)
runs against commit `713e2c6`. Its validator requires core host identity and
code revision on both sides, all broker/payload measurements, body integrity
and the 256-byte latency sample. The earlier attempts #45–#47 were superseded
and are not acceptance evidence. Run #43's data has already passed those same
strict completeness checks independently; the CI run is a supplementary
re-execution.

## Latest full profile — run #43

The latest complete profile [#43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492) ran on source `cca902cc7ba1478c8a0bf1be60a8b939572f942a` and passed **24/24 workflow steps**. Raw evidence is retained in [artifact 18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204).

### HyrxWASM embedded matrix

| Payload | Raw ABI ops/s | AMQP facade ops/s | Raw ABI p50 | Facade p50 | Facade p95 |
|---:|---:|---:|---:|---:|---:|
| 64 B | 289,406 | 144,765 | 3.483 µs | 6.118 µs | 12.655 µs |
| 256 B | 292,074 | 139,895 | 3.527 µs | 6.251 µs | 14.219 µs |
| 1 KiB | 278,310 | 132,488 | 3.743 µs | 6.616 µs | 14.907 µs |
| 4 KiB | 253,389 | 115,189 | 4.381 µs | 7.684 µs | 16.642 µs |
| 64 KiB | 61,280 | 29,908 | 15.971 µs | 27.977 µs | 47.315 µs |

ABI version 1.7; module size 54,944 bytes; instantiate plus initialise 58.082 ms. Linear memory stayed constant within every individual payload sample. The facade/raw ratio is 2.00–2.20x. This is the measured semantic wrapper cost, not a correctness defect.

### Native engine and broker matrix

Native in-process HyrxMQ delivered 1,319,495 / 1,113,023 / 476,900 / 145,058 / 9,653 msg/s at 64 B / 256 B / 1 KiB / 4 KiB / 64 KiB; median cycle latency ranged from 432 ns to 535 ns.

The paired AMQP matrix captured five cells and six payload sizes with five repetitions per cell/size. All bodies were verified. Both captures passed the current strict validator with **zero issues**; required host/runtime identity matched and source revisions differed as expected (`0d1d98c` -> `cca902c`). The same-runner rating was **R=0.983 -> R=0.955**, delta **-0.028**, within the +/-0.10 non-regression limit; current 95% CI [0.9521, 0.9613]. All 28 Hyrx-gated rows passed. R below 1 means this closed-loop, one-connection fair pair remains below RabbitMQ parity.

### Certification, soak and WSS

Certification passed **10/10** checks. At 1 KiB, plaintext throughput was 9,765.3 msg/s and TLS throughput was 9,102.2 msg/s: **6.79% TLS overhead**, ratio **0.9321**. 64 KiB and 1 MiB throughput were 5,723.9 and 559.1 msg/s. The p99 latency measurements at 1 KiB / 64 KiB / 1 MiB were 0.144 / 0.2044 / 1.9882 ms. The 1 KiB p99.9 was 0.3179 ms; memory probe 32 bytes/message. Production mTLS defaults remain unchanged.

The fresh soak passed for **3,600 seconds**, 100 operations/s and 1 KiB payload: 360,000 latency operations, zero errors, broker alive at end; 721 samples; RSS 175,952 KiB at first/last sample (0% growth); file descriptors 8 to 9 (growth 1); p99 improved from 0.8898 ms to 0.8712 ms (-2.09%).

Live TLS/WSS passed **8/8** checks; the remote client completed 100 256-byte publish/get/ack cycles at 3,565 ops/s, p50 0.224 ms, p95 0.428 ms, including trust/hostname rejection, Origin policy and Chromium round-trip checks.

The supplementary strict-comparator CI run [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) completed the same-host paired comparison successfully (R 1.045 -> 1.040, delta -0.005; matching host identity), but its one-hour soak narrowly failed the p99-degradation gate at 25.272% versus 25.0%. RSS growth was 0% and FD growth was 1. The failed job has been re-run to establish repeatability. This does not supersede the accepted full profile #43, whose own 3,600-second soak passed. The accepted programme remains 8/8 for its defined #43 acceptance source; target-host capacity and subsequent facade/broker optimisation remain follow-on work.


## Broker-score attribution correction — 2 January 2027

The paired comparison at source revisions `0d1d98c` and `cca902c` produced the following composite scores from the raw captures:

| Component | Pre-optimisation | Later run | Delta |
|---|---:|---:|---:|
| Geometric throughput factor | 0.921768 | 0.904100 | -0.017668 |
| 256-byte p50 latency factor | 1.043643 | 1.005792 | -0.037851 |
| Composite `R=(G_T+G_L)/2` | 0.982706 | 0.954946 | **-0.027760** |

This is an end-to-end HyrxMQ/RabbitMQ score for Docker-published TCP, not a HyrxWASM component score or a persistence measurement. The HyrxMQ broker source is unchanged between the two compared revisions; the source diff is confined to HyrxWASM, benchmark and documentation material. Therefore the `-0.027760` movement is **not attributable to a HyrxMQ broker-source regression**. The larger contribution is the relative p50 latency factor (-0.037851), not throughput (-0.017668). The later score remains inside the defined +/-0.10 non-regression gate, and all 28 Hyrx-gated rows passed. It remains below RabbitMQ parity (`R<1`) on this closed-loop, single-connection workload, which is a product-performance opportunity rather than evidence that the broker's persistence or core engine regressed.

Do not conflate this run's `R=0.954946` with the separate run #30 current-vs-RabbitMQ score `R=1.020` recorded in the PI's later exact-source measurement; they are distinct captures and workloads, not interchangeable before/after values.
