# HyrxWASM vs HyrxMQ — performance profile

**Status:** Diagnostic profile #13 completed; optimisation tranche implemented; exact-head broker/browser/performance qualification pending.
**Current source:** `a118b8c4b9f052276c303823c4e0d80a91f07684` (ABI 1.7, 43 exports).
**Current verification:** [Performance profile run 15](https://github.com/zharia/HyrxMQ/actions/runs/53249789925), source `0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`. The broker matrix is running against the Docker working-directory correction; no pass is claimed before completion.
**Diagnostic execution:** [Performance profile workflow #13](https://github.com/zharia/HyrxMQ/actions/runs/53248760430), source `6a0ad20a2205d93579016fe7f2ad98dfbc2e3e94`.
**Diagnostic artifact:** [Raw measurements and environment](https://github.com/zharia/HyrxMQ/actions/runs/53248760430/artifacts/18445164293).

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
