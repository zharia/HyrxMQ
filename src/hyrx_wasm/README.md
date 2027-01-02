# HyrxWASM

HyrxWASM is the embedded, in-memory Hyrx messaging engine compiled to WebAssembly and exposed through a JavaScript wrapper. Its product contract provides **AMQP-compatible messaging semantics inside a web application without requiring TCP or any network connection**. AMQP 0-9-1 over WebSocket is a separate remote transport using the same protocol semantics; it is not required for embedded operation.

**PI-HW-AMQP-001 is COMPLETE (9/9 milestones, 100%) for the declared Hyrx profile.** Final main commit `b8a333c4586de693f2f05ec4f346018de8171218` passed [Hyrx fast CI #1168](https://github.com/zharia/HyrxMQ/actions/runs/53235983747), all four jobs successful; multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473 also passed. Qualification includes 80/80 canonical semantic tests, native regression, ASan/UBSan, six fuzz campaigns, package dry-run/content validation, actual-WASM smoke, 250,000-cycle soak, bounded-memory exhaustion/recovery, Chromium/Firefox/WebKit compatibility, broker-image qualification, Build/Router regression and 8/8 live WSS probes. The `hyrx-wasm` 0.2.0 package is source-prepared and unpublished pending separate release-owner approval. See [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md), [conformance assessment](../../docs/engineering/HYRXWASM_AMQP_CONFORMANCE.md), [performance baseline](../../docs/engineering/HYRXWASM_AMQP_PERFORMANCE_BASELINE.md) and [handover](../../docs/engineering/HYRXWASM_AMQP_HANDOVER.md).

Each `HyrxEngine` instance owns its own engine state. Embedded operation does not connect to a broker, another browser tab or another WASM instance. The WSS client is the separate remote mode.

## Current implementation status

HyrxWASM has passed the current stabilisation qualification tranche, including deterministic regression, native sanitizers, six seeded coverage-guided fuzz campaigns, actual-WASM lifecycle tests, allocator churn, bounded-memory exhaustion/recovery and an extended runtime soak. This is strong test evidence for the defined in-memory operating envelope; it is not a claim of formal verification, universal correctness, crash-free operation or financial-sector certification.

**Earlier stabilisation qualification checkpoint:** [run #531133 / 53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185), source commit `b26b7157fd9ca245b809746f06a0d55675db08f1`. All four jobs passed: HyrxWASM native/WASM/fuzz/soak, Chromium/Firefox/WebKit browser compatibility, production broker image and Build/Router regression. The subsequent documentation reconciliation also passed all four jobs in [CI #53113890729](https://github.com/zharia/HyrxMQ/actions/runs/53113890729). These are earlier component-stabilisation checkpoints, not the latest repository-head qualification. They cover ABI-12 zero-size allocation failure/recovery, ABI-11 allocator invalid-free guards, exact/oversized payload and header buffers, empty-topology listing and destructive queue/exchange deletion, plus ABI-10 prefetch, UINT64_MAX identity, 16/17-header boundaries and direct/routed allocation-failure sweeps.

### Current repository follow-up — 2 January 2027

The later mainline follow-up is recorded against optimisation revision
`5b58a86c4d184835c2f53859b81327aa2b550af7`. Its exact-head gates passed:

- [Fast CI](https://github.com/zharia/HyrxMQ/actions/runs/53273152336): all four jobs passed, 94/94 successful steps. The native/WASM job passed 83/83 Node semantic tests, all six seeded fuzz campaigns and the 250,000-cycle actual-WASM soak; browser compatibility passed 11/11.
- [Multi-client interoperability](https://github.com/zharia/HyrxMQ/actions/runs/53273152311): 35/35 steps passed, including Pika, Node, Java and Go AMQP/mTLS, reconnect and in-flight recovery paths.
- [Restart/reconnect churn](https://github.com/zharia/HyrxMQ/actions/runs/53273152342): 12/12 steps passed.
- [Kubernetes lifecycle](https://github.com/zharia/HyrxMQ/actions/runs/53273152345): v1.36.8 and v1.37.0 each passed 15 checks with one expected kind node-image build skip; v1.38.0 passed 16/16.
- [Semantic differential](https://github.com/zharia/HyrxMQ/actions/runs/53273152316): passed against RabbitMQ.

The 256-byte embedded AMQP smoke probe recorded 61,086 operations/s, p50
15.768 µs and p95 23.799 µs over 10,000 cycles, with zero WASM linear-memory
growth (1,376,256 bytes before and after). It is a short smoke probe, not a
replacement for the full multi-payload comparison.

The follow-up optimisation adds a guarded fast path for binary publishes to
the default exchange when Basic properties are empty. It reuses the canonical
14-byte AMQP Basic content header, bypasses redundant general-purpose message
normalisation and avoids per-publish empty metadata allocations. Non-default
exchanges, properties, mandatory returns and other options remain on the
general semantic validation path. The actual-WASM conformance tests cover the
empty header, body size and publisher-confirm sequence.

The first full-profile follow-up [run #38](https://github.com/zharia/HyrxMQ/actions/runs/53276052592)
was cancelled during the paired broker matrix before TLS certification,
same-runner comparison and the one-hour soak. Its unconditional WSS tail
step then found that the listener binary was absent. The workflow now builds
the listener explicitly before running WSS and gates that probe on successful
build. A new exact-head profile is required for the updated performance and
TLS acceptance results; the earlier matrix remains the last completed full
measurement.

### Qualification evidence

- **Native and sanitizers:** 15 native regression tests and 15 AddressSanitizer/UndefinedBehaviorSanitizer tests passed.
- **Topic matcher fuzz:** 50,000 seeded cases; 76 coverage counters, 358 feature edges.
- **Engine-state fuzz:** 50,000 seeded cases; 1,038 coverage counters, 4,968 feature edges. Generated topology, routing, ownership, prefetch, delivery, settlement, cancellation and queue/exchange deletion/recreation transitions; structural invariants were checked after each operation.
- **Independent FIFO/reference-model fuzz:** 50,000 seeded cases; 731 coverage counters, 3,256 feature edges. The independent single-queue model predicts FIFO message identity/order, per-consumer prefetch/outstanding counts, delivery ownership, ACK/reject/requeue, cancellation and aggregate accounting after every operation.
- **Independent multi-queue routing model:** 50,000 seeded cases; 829 coverage counters, 3,862 feature edges. Models two independent FIFO destinations, direct publication, atomic fan-out, per-queue delivery tags, consumers attached to separate queues, prefetch, settlement and cancellation.
- **Raw ABI metadata fuzz:** 50,000 seeded cases; 655 coverage counters, 1,057 feature edges in the latest complete CI run. Exercises truncated NUL-pair encodings, malformed UTF-8, duplicate/empty/oversized keys and values, header-count and blob limits, message-ID preservation, exact accepted-input round trips and clean recovery after rejected input.
- **Independent dynamic topology/routing model fuzz:** 50,000 seeded cases; 659 coverage counters, 3,438 feature edges and 341 corpus entries / 10,822 bytes. Models four queues, direct/topic/fanout routing, independent topic matching, mutable bindings, queue/exchange delete/recreate, deduplicated destinations and atomic capacity failure.
- **Retained corpora:** all six fuzz corpora were uploaded in [CI artifact 18391725165](https://github.com/zharia/HyrxMQ/actions/runs/53113366185/artifacts/18391725165) (30-day retention; six corpora).
- **Actual-WASM smoke and soak:** 50,000-cycle smoke passed in 352.4 ms; the 250,000-cycle soak passed in 1,835.3 ms. The soak verified exact 250,000-operation deltas for publish, delivery and acknowledgement, with no change to rejection, queue or consumer counts. Linear memory remained stable at 1,900,544 bytes after allocator warm-up.
- **Allocator qualification:** in addition to invalid/double/interior/out-of-range free checks, fragmentation, coalescing and reuse, each smoke execution performs four fixed-seed campaigns of 8,192 mixed-size allocate/free operations each (32,768 operations per smoke). Live allocation guards and overlap checks remained intact. The 16 MiB bounded module passed exhaustion and recovery (14 one-MiB allocations, 33,957 minimum-sized tail allocations, verified zero-size failure and recovery, seven reuse allocations; the bounded module reached 16,777,216 bytes at exhaustion).
- **Lifecycle:** failed HTTP fetch, malformed module bytes and injected host-side `WebAssembly.instantiate` failure leave the existing engine intact; a first-time facade remains recoverable. Repeated shutdown/reinitialisation and failed replacement are covered.
- **Reproducibility:** CI records Clang 21.1.8, LLD 21.1.8 and Node.js 22.24.0, alongside the exact source commit, fixed fuzz seeds and artifact identifiers.

### Declared boundaries and qualification limits

1. **Topology-model envelope:** the independent four-queue model now covers direct, topic and fanout routing, independent topic matching, bind/unbind, queue/exchange deletion and recreation, deduplicated destinations and atomic capacity failure. Its 50,000-run campaign passed. This is a bounded model, not exhaustive proof over the engine's 256-queue/256-exchange limits.
2. **Deployment-duration allocator evidence:** the four-seed campaign performs 32,768 mixed-size operations per smoke; guard/overlap checking, bounded exhaustion/recovery and the 250,000-cycle operation soak all passed. A longer browser-session allocator soak with free-list telemetry is conditional on a defined deployment lifetime and memory budget.
3. **Concurrency boundary:** ABI 1.x is explicitly single-threaded and per-instance. Shared-memory WASM, concurrent calls and cross-instance synchronisation are unsupported.
4. **Raw ABI boundary:** the trust-boundary review is complete. The raw C ABI is trusted-host-only; the JavaScript facade is the supported application boundary.
5. **Message identity:** the metadata contract uses string headers and an opaque caller-supplied 64-bit message ID. HyrxWASM does not enforce uniqueness, idempotency, deduplication or external ledger transaction semantics.
6. **In-memory scope:** persistence, replication, remote networking, cross-instance transport and disaster recovery remain outside this component's reliability acceptance boundary.
7. **Qualification boundary:** a green CI run is not formal verification, financial-sector certification or application-level assurance. The evidence is finite and scenario-specific; application-level financial controls remain the integrator's responsibility.
The evidence is scenario-specific and finite. It supports the tested behaviour and failure-containment envelope; it does not establish an absolute absence of defects or substitute for application-level financial controls.

### Public contract and known implementation limits

- The raw engine ABI exposes direct, fanout and topic routing primitives. The AMQP semantic facade additionally implements headers-exchange routing with typed x-match binding arguments in JavaScript over the same engine queues; the ABI does not expose a general arbitrary binding-argument table.
- The WIT file is a Component Model interface proposal only; it is not used to generate the raw WASM artifact. The operative raw ABI is declared in `src/hyrx_wasm/src/hyrx_wasm.h` and reports ABI version 1.7 at runtime.
- The low-level legacy metadata API retains caller-supplied 64-bit message IDs and up to 16 UTF-8 string headers. The separate AMQP semantic envelope supports 13 active Basic content properties plus the reserved empty field and a typed RabbitMQ field-table profile; do not confuse the legacy metadata limit with the semantic API.
- Fan-out is all-or-nothing for the bounded destination set; the 64-destination ceiling fails closed rather than silently truncating. Message clones share immutable payload/content-property buffers with reference counting while keeping independent envelope metadata; the final owner releases each buffer. Topic wildcard matching is bounded by protocol field sizes.
- Consumer ownership is enforced for payload and metadata reads as well as ACK/reject. Cancelling a consumer requeues its outstanding deliveries in their original relative order, behind messages already waiting.
- The JavaScript facade accepts safe integer Numbers or BigInts for 64-bit identifiers and preserves BigInt results above the safe Number range. Unsafe Number inputs are rejected. It retains a reusable WASM scratch allocation for synchronous input/output marshalling. `readPayload()` uses ABI 1.7's `hyrx_payload_ptr(consumerId, deliveryTag, outSizePtr)` borrowed view to obtain the address and byte length in one engine lookup, then makes one owned JavaScript copy; the returned bytes remain valid after acknowledgement. Raw callers borrowing `hyrx_payload_ptr()` must not retain or write through the pointer beyond delivery settlement, queue deletion or engine shutdown. The `outSizePtr` must point to at least four writable bytes in the same WASM linear memory.
- Payloads are limited to 16 MiB; queue capacity is limited to 65,536 messages; the engine supports up to 256 queues, 256 exchanges and 1,024 consumers. Fan-out matching is bounded to 64 destination queues.
- Consumer prefetch defaults to 256 and is configurable from 1 to 65,536. Delivery attempt counts saturate at the unsigned 32-bit maximum rather than wrapping.
- Queue deletion is destructive: ready and in-flight messages are discarded and counted; attached consumers and exchange bindings are removed; outstanding delivery tags become invalid. Recreating the queue does not restore its former bindings.
- Message fan-out clones share immutable payload and content-property buffers through single-threaded reference counts. The buffer pool drops its own reference rather than clearing or recycling a shared buffer; a buffer is eligible for reuse only when it has one remaining owner. The allocator is single-threaded, reclaims freed blocks and grows linear memory as required within the configured module maximum. Long-lived production browser sessions remain subject to the remaining soak and sign-off gates.

## Failure qualification status

The raw ABI boundary tranche now includes state-preservation tests for invalid reinitialisation, malformed metadata, null non-empty payloads, undersized/exact/oversized read buffers, empty reads, invalid/double/interior/out-of-range frees, repeated settlement, duplicate consumer removal, invalid statistics pointers, empty-topology listing and destructive queue deletion. These execute in the actual WASM/JavaScript smoke test. The qualification matrix, evidence and remaining gaps are maintained in [the HyrxWASM failure qualification record](../../docs/engineering/HYRXWASM_FAILURE_QUALIFICATION.md).

Historical baseline qualification: [run 53029285010](https://github.com/zharia/HyrxMQ/actions/runs/53029285010), source commit `b562aa9bec9288c1d5404728fcf17eafbd75a66a`. All three jobs passed, including the then-current actual-WASM smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery. Superseded by the later four-job qualification runs documented above.

## Maximum-boundary qualification passed

The actual-WASM smoke verifies exact maximum topology (256 queues, 256 total exchanges, 1,024 bindings on one exchange and 1,024 consumers), first-over-limit rejection with state-preservation checks, and a byte-for-byte 16 MiB payload round-trip. This tranche passed full CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936). The engine's 256 exchange slots include the unnamed default exchange, while the JS listing exposes 255 named exchanges. See [the failure qualification record](../../docs/engineering/HYRXWASM_FAILURE_QUALIFICATION.md).

## Build and native tests

From the repository root:

```sh
make -C src/hyrx_wasm native
make -C src/hyrx_wasm test
make -C src/hyrx_wasm wasm
make -C src/hyrx_wasm test-wasm
```

The native test binary is written to `src/hyrx_wasm/build/hyrx_test`; the raw WebAssembly module is written to `src/hyrx_wasm/dist/hyrx.wasm`. `test-wasm` builds the module and exercises the actual JavaScript/WASM ABI in Node, including empty and 96 KiB payloads, delivery ownership, consumer cancellation, repeated allocation/free cycles and reinitialisation.

The WASM build requires a Clang toolchain with the `wasm32-wasip1` target and WebAssembly linker support. The current target is a raw WASM module, not a WASM Component Model package.

## Message identity and headers

Publish operations accept optional application metadata:

```js
engine.publishToQueue("payments.created", payload, "payments", {
  messageId: 42n,
  headers: new Map([
    ["content-type", "application/json"],
    ["correlation-id", "payment-request-42"],
    ["idempotency-key", "ledger-entry-42"]
  ])
});

const tag = engine.nextMessage(consumerId);
const metadata = engine.readMetadata(consumerId, tag);
// metadata.messageId is a BigInt; metadata.headers is a Map<string, string>.
```

Message IDs are caller-supplied unsigned 64-bit values. Header keys and values are UTF-8 strings; at most 16 headers are supported, with 127-byte key and 255-byte value limits. `readMetadata` returns the message ID as a BigInt, a saturating `deliveryCount`, and headers as a Map. The ID is application-supplied and is not checked for uniqueness; an `idempotency-key` header is just a header. Duplicate publishes and re-deliveries are possible, so business-level idempotency must be enforced by the consumer at its durable transaction boundary. Consumer IDs and delivery tags are returned as Numbers while safely representable, and as BigInts above JavaScript's safe-integer range; either representation may be passed back to the API.

ABI 1.3 added opaque Basic content-header bytes to the message envelope; ABI 1.4 added queue purge; ABI 1.5 added discard settlement; ABI 1.6 added atomic multi-queue publication; ABI 1.7 adds a borrowed payload pointer for zero-intermediate-copy host reads. The JavaScript facade encodes and decodes 13 active Basic properties plus the reserved empty field and typed field-table headers, and the WASM message clone/read path preserves those bytes. Headers exchanges, mandatory returns, synchronous embedded publisher outcomes, channel-scoped delivery, basic.get, byte/count QoS, recover and reject/nack requeue/discard are implemented in the declared embedded subset. Embedded atomic transactions, no-local consumers and arbitrary queue/exchange argument tables remain explicit profile exclusions; complete normative method equivalence is not claimed.
## Consumer flow control

`consume(queueName)` retains the historical prefetch of 256. Supply an explicit bound when the workload requires tighter or looser in-flight limits:

```js
const consumerId = engine.consume('payments', 1);
```

Prefetch must be an integer from 1 to 65,536. When a consumer reaches its outstanding-delivery limit, `nextMessage()` returns zero and `getLastError()` reports `PREFETCH_LIMIT`; after a delivery is acknowledged or rejected, another may be received. `readMetadata()` includes `deliveryCount`: the first delivery is one and subsequent redeliveries increment it. The counter saturates at `2^32 - 1` rather than wrapping. The four aggregate message statistics saturate at `2^64 - 1` rather than wrapping.

## JavaScript API

The package entry point is `js/hyrx.js` and exports `HyrxEngine` as both a named and default export.

Basic embedded usage:

```js
import { HyrxEngine } from "hyrx-wasm";

const engine = new HyrxEngine();
await engine.init(1024, new URL("../dist/hyrx.wasm", import.meta.url));

engine.declareQueue("events");
engine.publishToQueue("events.created", new TextEncoder().encode("payload"), "events");

const consumerId = engine.consume("events");
const deliveryTag = engine.nextMessage(consumerId);

if (deliveryTag !== 0) {
  const payload = engine.readPayload(consumerId, deliveryTag);
  engine.acknowledge(consumerId, deliveryTag);
}

engine.shutdown();
```

Delivery tags start at one; zero is reserved to indicate that no message is available. The example demonstrates the embedded API only, not remote broker connectivity.

## Error reporting

The raw ABI retains its compatibility return values and adds a per-instance status register. Inspect `engine.getLastError()` after a failed operation; `engine.clearLastError()` explicitly clears a previous result. Status codes distinguish empty queue from missing consumer, invalid delivery, prefetch limit, capacity exhaustion, allocation failure and other contract failures.

## Raw ABI trust boundary

The raw C/WASM ABI is a host-call interface, not a memory-safe input parser for hostile callers. Functions taking C strings require valid, in-bounds pointers to NUL-terminated strings; functions taking buffers require pointers and lengths that describe valid ranges in the module's linear memory. Do not pass arbitrary external pointer values to these exports. The allocator validates its managed-heap range and rejects ordinary invalid/double frees, but this does not turn every raw pointer-taking export into a hardened hostile-pointer boundary.

The JavaScript facade is the supported application-facing interface: it validates strings, NUL characters, byte limits, uint64 values, payload lengths and header encodings before crossing the ABI. Keep raw exports behind that trusted wrapper unless the host independently validates every pointer and length. The last-error register is per WASM instance and the engine is single-threaded; it is not an atomic or thread-local concurrent error channel.

## Reliability and financial-use assurance

**The financial-use requirement is reliability and assurance, not a requirement that this embedded component provide persistence.** HyrxWASM is intentionally an in-memory, single-instance engine. Volatility is an architectural characteristic; it is not, by itself, evidence that the component is unreliable. The qualification question is whether the implementation preserves its documented invariants, avoids memory corruption and process/instance traps, and fails predictably under load, invalid input and resource exhaustion.

The intended assurance case is evidence-led and must be reported against an exact source revision and toolchain:

- **Memory safety:** native AddressSanitizer/UndefinedBehaviorSanitizer, allocator boundary and invalid-free tests, fragmentation/reuse tests, guard-byte integrity, and leak checks.
- **Message correctness:** reference-model/property tests for publish, routing, delivery, payload/metadata integrity, ACK, reject, redelivery, ordering, queue accounting and consumer ownership.
- **Failure containment:** malformed input, exhausted queue/topology/allocator resources, failed allocation and invalid state transitions must return documented errors without corrupting the engine or trapping the WASM instance.
- **Lifecycle integrity:** repeated init/shutdown, failed module load, failed replacement initialisation and subsequent recovery must leave the engine in a defined state.
- **Sustained operation:** deterministic stress and long-running soak campaigns must show no unexpected traps, state divergence, unbounded memory growth or progressive resource loss.
- **Reproducibility:** fixed seeds, retained test commands/results, exact compiler/runtime versions and CI run links.

Current evidence is bounded, not universal. Full-repository run [53016280557](https://github.com/zharia/HyrxMQ/actions/runs/53016280557) completed all three jobs successfully. Its HyrxWASM job passed 14 native and 14 ASan/UBSan tests, 50,000 coverage-guided routing fuzz inputs, actual WASM/JS runtime smoke, bounded 16 MiB memory exhaustion/recovery, 50,000-cycle operation and deterministic allocation-failure rollback. The broker-image and Core/router regression jobs also passed. The weekly/manual 250,000-cycle soak has been added but has not yet completed its first scheduled or manual execution.

A clean finite test suite cannot mathematically prove that crashes are impossible. The release objective is a defensible, repeatable assurance case: known invariants, adversarial and resource-boundary coverage, seeded fuzz/property campaigns, extended soak results, zero unexplained sanitizer findings, and no unresolved high-severity defects. Do not claim “crash-free” as an absolute; report the exact test envelope and observed results.

The component does not promise persistence, recovery after instance destruction or cross-instance communication. Those are separate product capabilities and are not acceptance criteria for the reliability of this embedded engine. Likewise, financial-sector compliance is a separate assessment; this qualification programme addresses software correctness, memory safety and operational robustness.

## Scope boundary

HyrxWASM provides local embedded messaging. Remote interconnection is a separate concern and will use HyrxMQ's supported AMQP 0-9-1 transport path after this package has passed its stabilisation gate. No simulation-specific types or policies belong in HyrxWASM.


### Qualification update — dynamic topology oracle and ABI boundary review (31 December 2026)

A further independent routing-model campaign has been added to CI. The new `tests/topology_model_fuzz.c` uses four bounded queues and an independent topic-pattern evaluator; it models direct, topic and fanout destinations, duplicate-binding semantics, bind/unbind, queue deletion/recreation (including content loss and binding cleanup), exchange deletion/recreation (including stale-binding removal), and all-or-nothing publication when any matched destination is full. It compares both queue depths and the complete binding set with the engine after every operation.

The campaign is configured for 50,000 seeded ASan/UBSan executions and its corpus is retained with the other HyrxWASM fuzz artifacts. It passed in full-repository [CI run 53026183944](https://github.com/zharia/HyrxMQ/actions/runs/53026183944), source commit `2b937bbbb344de73c54c556968a403886c71a3fa`. The HyrxWASM job completed all six fuzz campaigns, native and sanitizer tests, actual-WASM smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery. The full repository's broker-image and Build/Router jobs also passed.

The raw ABI review has also been made explicit: every exported pointer-bearing function falls into one of four classes—NUL-terminated names/keys, pointer-plus-length input buffers, pointer-plus-capacity output buffers, or fixed-width statistics output pointers. WASM linear-memory bounds checks prevent out-of-bounds memory access from silently succeeding, but an in-bounds pointer can still designate the wrong object or an unterminated string. The raw ABI therefore remains a trusted-host interface; arbitrary hostile C callers are not supported. The JavaScript facade is the supported application boundary and validates the values it marshals.

The ABI 1.x concurrency contract is now explicitly single-threaded and per-instance. Calls must not overlap; shared-memory WASM, worker-shared access and cross-instance synchronisation are unsupported. Any future concurrency support requires a separate synchronisation design and qualification, not an implicit relaxation of this contract.

The existing four-seed allocator campaign (32,768 mixed-size operations per smoke) and 250,000-cycle operational soak are retained as the current bounded evidence. A longer deployment-duration allocator soak and free-list telemetry are conditional on defining a target browser-session lifetime and memory budget; they are not represented as completed production-duration evidence in the absence of those deployment parameters.


The first CI attempt (run 53025046806) stopped before compiling HyrxWASM because the newly inserted Makefile recipes contained literal backslash-t characters instead of tab indentation. The job log confirmed GNU Make's `missing separator` at line 77; this was a build-file formatting defect, not a model finding or engine failure. The recipe indentation has been corrected in the follow-up commit, and the corrected CI result remains pending.

The first completed topology-oracle run (CI run 53025408725) passed the existing five fuzz campaigns, then found a false positive in the new oracle at its post-operation binding-set assertion. The minimized input `wCUpKQ==` bound a fanout queue; the engine correctly treats fanout's empty routing key as one binding per queue, while the oracle initially compared that same empty key against four model pattern slots. The oracle now canonicalises fanout to one slot and checks that binding once. The minimized four-byte input is retained as a committed regression seed and will be replayed by every topology campaign. This was a model defect, not evidence of an engine routing defect.

The retained regression seed is the UTF-8-safe equivalent operation sequence `00 25 29 29` (`ACUpKQ==`): its first byte has the same `action % 8 == 0` bind operation as the original minimized input, and the remaining bytes select the same queue/fanout binding. This avoids storing an invalid UTF-8 byte in a text-oriented Git blob while preserving the reproducing operation.

A second topology-oracle failure (CI run 53025860727) was likewise an oracle mismatch, not an engine defect. The fuzzer found that the direct-routing model compared a binding against `direct_keys[]` while the test publisher supplied a key from the separate topic-routing set. The model now publishes direct messages with the direct-key vocabulary it predicts. The minimized two-operation reproducer is retained as a second portable corpus seed (`AAABAQUDAAE=`).

### Qualification result — six-campaign suite complete (31 December 2026)

**Qualification: PASS.** Full-repository CI run [53026183944](https://github.com/zharia/HyrxMQ/actions/runs/53026183944) passed all three jobs on source commit `2b937bbbb344de73c54c556968a403886c71a3fa`: HyrxWASM native/module qualification, production broker image, and Build/Router regression.

- Six seeded ASan/UBSan fuzz campaigns × 50,000 executions = **300,000 seeded executions**. The new topology campaign completed with 659 coverage counters, 3,438 feature edges and 341 corpus entries / 10,822 bytes.
- All six fuzz corpora retained in [artifact 18355640740](https://github.com/zharia/HyrxMQ/actions/runs/53026183944/artifacts/18355640740), 30-day retention.
- Actual-WASM 50,000-cycle smoke: 227.9 ms; linear memory 1,638,400 bytes.
- Actual-WASM 250,000-cycle soak: 1,059.2 ms; exact operation/accounting checks passed; linear memory remained 1,638,400 bytes.
- Bounded 16 MiB exhaustion/recovery passed: 14 one-MiB allocations, seven reuse allocations, final linear memory 15,990,784 bytes.
- Native regression, ASan/UBSan, raw module build, JavaScript wrapper syntax and actual WASM/JS smoke all passed.
- Full-repository jobs: all three passed.

The topology-oracle campaign is no longer an outstanding test gate. The raw ABI trust boundary has been reviewed and documented, and ABI 1.x's single-threaded per-instance contract is an explicit design decision. Remaining deployment-specific work is to define browser-session lifetime and memory budget before deciding whether a longer allocator soak/free-list telemetry is necessary, then complete release sign-off against the invariant-to-evidence matrix. This test result is strong software qualification evidence, not formal verification or financial-sector certification.


## ABI and failure qualification tracking

The export-by-export raw C/WASM ABI inventory is maintained in [the 39-export qualification matrix](../../docs/engineering/HYRXWASM_ABI_QUALIFICATION_MATRIX.md). It distinguishes directly exercised raw exports from wrapper-only or partial evidence and enumerates the remaining ABI-01 through ABI-04 test batches. The authoritative failure-qualification status and CI evidence are in [HYRXWASM_FAILURE_QUALIFICATION.md](../../docs/engineering/HYRXWASM_FAILURE_QUALIFICATION.md).

The maximum-topology and exact 16 MiB payload tests are implemented, but remain unqualified until the corrected CI run passes. In particular, the exchange engine limit counts the unnamed default exchange while `listExchanges()` reports only named exchanges (255 visible entries at the 256-slot limit).


### Maximum-boundary qualification result

Full-repository CI [53032013895](https://github.com/zharia/HyrxMQ/actions/runs/53032013895) passed all three jobs. Maximum topology (256 queues, 256 total exchanges including the unnamed default, 1,024 bindings and 1,024 consumers), exact 16 MiB payload round-trip, 50,000-cycle smoke, 250,000-cycle soak and bounded 16 MiB memory exhaustion/recovery all passed. The six seeded fuzz campaigns, native and sanitizer suites also passed. The retained corpus artifact is [18356468338](https://github.com/zharia/HyrxMQ/actions/runs/53032013895/artifacts/18356468338). Remaining work is tracked in the [35-export ABI matrix](../../docs/engineering/HYRXWASM_ABI_QUALIFICATION_MATRIX.md) and failure qualification record; this result is not a claim of exhaustive ABI or browser qualification.


### Raw ABI implementation progress

ABI-01 through ABI-04 direct test batches now pass in full CI [53035648013](https://github.com/zharia/HyrxMQ/actions/runs/53035648013). Coverage includes status/topology, exchange and direct-queue publishing, metadata and high-bit `uint64_t` message IDs, delivery inspection/settlement, all six stats pointers, and queue/exchange output-buffer contracts. The complete 35-export evidence and remaining partitions are in [HYRXWASM_ABI_QUALIFICATION_MATRIX.md](../../docs/engineering/HYRXWASM_ABI_QUALIFICATION_MATRIX.md). This is targeted raw ABI coverage, not exhaustive qualification of every invalid argument and allocation-failure path.

The JS facade now correctly normalizes unsigned WebAssembly `i64` results while preserving `readMetadata().messageId` as a BigInt. In JavaScript, a raw `uint32_t` `UINT32_MAX` sentinel is observed as `-1`; the facade uses that signed result to detect invalid delivery.


### Bounded exhaustive state model

The first finite delivery-state model now passes in CI: 1,555 traces up to depth four across publish, consume, next, ACK, reject and cancellation, with queue/message/accounting invariants checked after every transition. Scope and follow-on increments FSM-02 through FSM-04 are documented in [HYRXWASM_EXHAUSTIVE_STATE_MODEL.md](../../docs/engineering/HYRXWASM_EXHAUSTIVE_STATE_MODEL.md).


### Browser and deployment qualification

A real browser smoke job now passes on Playwright-managed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. It covers browser-side module loading, high-bit unsigned message IDs, payload/header round-trip, ACK and stats. See [the browser matrix](../../docs/engineering/HYRXWASM_BROWSER_COMPATIBILITY.md).

The deployment envelope is documented, including tested limits and decisions that remain application-specific: maximum session duration, per-instance memory budget, concurrent instances, queue/consumer targets and minimum browser versions. These values are intentionally not guessed; see [HYRXWASM_DEPLOYMENT_ENVELOPE.md](../../docs/engineering/HYRXWASM_DEPLOYMENT_ENVELOPE.md).


FSM-02 passed in full CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209): 16,105 traces across two consumers, including cross-consumer settlement rejection and cancellation redelivery.

The Playwright browser smoke harness covers Chromium, Firefox and WebKit. Its dedicated job passed in run [53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607), although the overall workflow was cancelled in an unrelated regression job; repeat evidence is being collected in the current run.


### Latest qualification status

Full-repository CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209) passed all four jobs. This includes direct ABI-01 through ABI-04 tests, the 1,555-trace single-consumer and 16,105-trace two-consumer bounded models, the native/sanitizer/fuzz/soak suite, and Chromium/Firefox/WebKit browser qualification. Remaining items are bounded topology model FSM-03, allocation-failure state model FSM-04, residual per-export argument/error partitions and deployment-specific browser/session/memory decisions.


### Bounded topology model

FSM-03 now passes: 2,801 traces up to depth four covering queue/exchange declaration, binding, unbinding, publish, queue deletion and exchange deletion. It checks routing, capacity, cleanup and accounting against an independent model. Together with FSM-01 and FSM-02, the first three bounded state-model increments pass in full CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163). FSM-04 allocation-failure exploration and residual per-export failure partitions remain open.


### Two-queue topology and allocation-failure qualification

FSM-03B passes in full CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936): 16,105 traces up to depth four over two queues, one direct exchange, binding/unbinding, shared publish, capacity failure, queue deletion/redeclaration and exchange deletion/redeclaration. The test checks per-queue depth and atomic routing failure when either destination is full.

Raw ABI allocation-failure injection also passes: each allocation position is failed for engine replacement, queue creation, exchange creation, the allocator export, and both direct-queue and exchange-routed metadata publish. Failure preserves the existing engine and all observable queue/publication state; subsequent successful operations prove recovery. The same run checks all 35 header-declared ABI exports are present in the built WASM module. Full qualification details and remaining per-export argument partitions are in the engineering matrices.


### Raw ABI pointer-position qualification

ABI-05 passed in full CI [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414). Direct WASM tests now reject NULL at each bind/unbind string position, deletion and lookup names, prefetch queue name, invalid zero consumer identities, route/payload/destination/header pointers in both metadata publish families, and NULL payload/header output buffers for valid deliveries. The tests assert exact error codes and preserve queue depth on rejected publishes. The ABI matrix records the remaining per-export partitions.


## Current qualification records

- [Raw ABI export-by-export matrix](../../docs/engineering/HYRXWASM_ABI_QUALIFICATION_MATRIX.md)
- [Failure qualification and CI evidence](../../docs/engineering/HYRXWASM_FAILURE_QUALIFICATION.md)
- [Bounded state-model evidence](../../docs/engineering/HYRXWASM_EXHAUSTIVE_STATE_MODEL.md)
- [Browser compatibility envelope](../../docs/engineering/HYRXWASM_BROWSER_COMPATIBILITY.md)
- [Deployment envelope](../../docs/engineering/HYRXWASM_DEPLOYMENT_ENVELOPE.md)
- [Release disposition](../../docs/engineering/HYRXWASM_RELEASE_DISPOSITION.md)

**Latest source increment:** ABI-08 adds repeated zero-size allocator checks and invalid-delivery raw ABI sentinel checks; ABI-09 corrects lifecycle-first error precedence for hyrx_consume_with_prefetch; ABI-10 covers maximum prefetch, unknown nonzero consumer ownership, UINT64_MAX identity and the 16/17-header boundary. ABI-08/09 passed full CI #531081; ABI-10 passed full CI [#531091](https://github.com/zharia/HyrxMQ/actions/runs/53109131585).


**Latest ABI-10 qualification metrics:** full CI #531091 passed all four jobs. The 250,000-cycle actual-WASM soak completed in 1,282.8 ms with 1,900,544 bytes stable post-warm-up memory; bounded 16 MiB exhaustion/recovery passed with 14 allocations and 7 reuse operations.


### ABI-11 qualification — 1 January 2027

Full-repository CI [53111679232](https://github.com/zharia/HyrxMQ/actions/runs/53111679232) passed all four jobs. The actual-WASM smoke now verifies invalid frees do not corrupt live allocations, exact and oversized payload/header reads do not write beyond the reported length, empty payload/header reads succeed without output buffers, empty queue listing is a single NUL byte, oversized list buffers preserve trailing sentinels, and queue deletion destroys and counts ready/in-flight messages while removing consumers and bindings. The 250,000-cycle soak completed in 1,672.3 ms with 1,900,544 bytes stable post-warm-up memory; bounded exhaustion/recovery passed with 14 allocations, seven reuse operations and 15,990,784 bytes final linear memory.

Residual ABI cells and deployment decisions remain in the qualification matrix and deployment envelope. In particular, the CI memory figure is workload-specific and is not a per-instance production budget.


### ABI-12 qualification — 1 January 2027

Full-repository CI [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) passed all four jobs. The bounded 16 MiB module was filled with 14 one-MiB allocations plus 33,957 minimum-sized allocations. Zero-size allocation then failed with ALLOCATION_FAILED; after releasing one block it succeeded, and subsequent allocator reuse and engine recovery passed. The 250,000-cycle soak completed in 1,835.3 ms with stable post-warm-up linear memory of 1,900,544 bytes.


## AMQP semantic programme status

The embedded AMQP semantic objective is first-class product scope; no TCP or network dependency is required for embedded operation. The current ABI 1.7 API is an embedded AMQP operation facade over the Hyrx engine. It preserves Basic properties, supports typed headers-exchange routing, mandatory returns, synchronous in-process confirms, channel-scoped delivery tags, basic.get, no-ack/exclusive consumers, count/byte QoS, multi-ack, recover, queue purge and lifecycle. The package also exposes the custom AMQP 0-9-1 WSS client. Embedded transactions, no-local consumers and arbitrary queue/exchange argument tables are explicit exclusions. The 53-method/122-field inventories are fully dispositioned. The requirements matrix records 45 implemented subsets, 2 profile decisions, 1 exclusion and zero unverified rows; the predeclared-exchange deletion regression passed in CI #1148. See [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md), the [M0 source audit](../../docs/engineering/HYRXWASM_PI_M0_SOURCE_AUDIT.md) and the [requirements matrix](../../docs/engineering/HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md).


## Embedded AMQP semantic modules

The package exposes two transport-independent modules in addition to the low-level engine facade:

- `hyrx-wasm/amqp` — canonical typed field values, field tables, basic content properties, message envelope validation, AMQP reply errors and explicit capability declarations.
- `hyrx-wasm/amqp/field-codec` — AMQP 0-9-1 field-table and field-array byte encoding/decoding.

These modules do not open sockets and are suitable for an in-process browser application. They are not a complete AMQP 0-9-1 implementation. Basic content properties and typed headers are connected to the WASM message envelope; the field-table codec is not a general queue/exchange/consumer argument implementation. Do not infer durable recovery, full method equivalence, or complete broker conformance from these modules.


### Embedded AMQP API

The embedded facade is exported as `hyrx-wasm/amqp/embedded`:

```js
import { AMQPEmbeddedConnection } from 'hyrx-wasm/amqp/embedded';

const connection = await AMQPEmbeddedConnection.create();
const channel = connection.createChannel();
channel.declareQueue('jobs');
const { consumerTag } = channel.consume('jobs');
const delivery = channel.nextDelivery(consumerTag);
if (delivery) delivery.acknowledge();
connection.close();
```

This is an offline, in-process API. It implements a deliberately bounded subset over the current WASM engine. Unsupported protocol flags and operations fail with AMQP reply errors; consult PI-HW-AMQP-001 for the precise profile and remaining conformance work. In particular, this facade does not claim full AMQP 0-9-1 conformance or remote WebSocket transport.


### Hyrx AMQP 0-9-1 WebSocket binding

The transport substrate is exported as `hyrx-wasm/amqp/websocket`:

```js
import { AMQPWebSocketTransport } from 'hyrx-wasm/amqp/websocket';

const transport = new AMQPWebSocketTransport('wss://broker.example/ws');
await transport.connect();
transport.onFrame(bytes => {
  // Feed binary AMQP protocol frames to the protocol codec.
});
transport.send(new Uint8Array([/* encoded AMQP frame bytes */]));
```

The transport negotiates the custom `hyrx-amqp091` subprotocol and carries binary AMQP 0-9-1 byte-stream chunks. The protocol header, frame/method codec, connection/channel state machine, heartbeats, publisher confirms, mandatory returns and transactions are implemented by the client layer. The binding is custom—not RFC 7395 or the OASIS AMQP 1.0 WebSocket binding—and live Node and Chromium interoperability passed 8/8 probes in fast CI #1141, including TLS identity, strict Origin allowlisting, Confirm.Ack/Nack, mandatory returns and consumer delivery. See the [binding specification](../../docs/engineering/HYRXWASM_AMQP_WEBSOCKET_BINDING.md).


### AMQP product profile

The supported embedded and WebSocket capability boundaries, including explicit exclusions and non-claims, are defined in [HYRXWASM_AMQP_PROFILE.md](../../docs/engineering/HYRXWASM_AMQP_PROFILE.md). The implementation is not a blanket AMQP 0-9-1 conformance claim.

### ABI 1.6 and AMQP integration status (historical feature tranche)

At the ABI 1.6 tranche, the raw WASM ABI had 42 exports. ABI 1.7 adds `hyrx_payload_ptr` as the 43rd export; see the current ABI 1.7 qualification record below. ABI 1.5 added hyrx_discard, distinct from hyrx_reject: reject requeues an in-flight message, while discard destroys it without requeueing and releases consumer prefetch accounting. ABI 1.6 adds hyrx_publish_to_queues_with_envelope for atomic multi-queue routing; HyrxEngine exposes publishToQueues(routingKey, payload, queueNames, metadata).

The package exports:
- hyrx-wasm/amqp — typed AMQP field values/tables, Basic properties, message envelope validation, reply errors and capability declarations.
- hyrx-wasm/amqp/field-codec — AMQP field-table and field-array codec using the documented RabbitMQ interoperability field-tag profile.
- hyrx-wasm/amqp/embedded — offline in-process AMQP operation facade over HyrxEngine.
- hyrx-wasm/amqp/content-header — Basic class content-header codec for 13 active Basic properties plus the reserved empty field.
- hyrx-wasm/amqp/frame-codec — AMQP 0-9-1 protocol header, frame codec and incremental parser.
- hyrx-wasm/amqp/websocket — custom Hyrx AMQP 0-9-1 WebSocket binding binary WebSocket transport and heartbeat-capable frame stream.
- hyrx-wasm/amqp/websocket-client — AMQP 0-9-1 connection/channel client over the frame stream.

#### Embedded semantic profile

The embedded API has no TCP or WebSocket dependency. It currently implements direct/fanout/topic/default/headers routing, recursive exchange-to-exchange bindings, alternate-exchange fallback, typed x-match headers bindings, generated queue names, durable-as-volatile metadata, exclusive queue ownership, auto-delete queue/exchange lifecycle, declaration equivalence for implemented flags, if-unused/if-empty preconditions, queue purge/delete, Basic content properties, mandatory returns, synchronous publisher confirms, channel-scoped delivery tags, basic.get, consume/cancel, no-ack and exclusive consumers, count/byte per-consumer/global QoS, ack/multi-ack, nack/reject requeue or discard, basic.recover(requeue=true), and atomic multi-queue routing for headers exchanges.

This is a volatile in-process profile, not a durable broker. Durable flags are metadata only and do not survive engine/process destruction. The following remain incomplete and are not implied by the current API:
- Non-empty queue declaration arguments, non-alternate exchange arguments, exchange-binding arguments and remote exchange.bind/unbind remain unsupported. Queue-generated names, exclusive ownership, auto-delete and equivalence for implemented declaration flags are supported.
- no-local consumers, byte-based QoS, recover(requeue=false) original-recipient redelivery and dead-letter routing.
- Atomic embedded transactions and complete method-specific error/precondition choreography.
- Full normative method/field conformance.

Unsupported flags fail explicitly rather than being silently ignored. Durable flags must never be interpreted as a persistence guarantee.

#### Hyrx AMQP 0-9-1 WebSocket client profile

The remote client carries AMQP 0-9-1 bytes over the custom Hyrx WebSocket binding and negotiates the `hyrx-amqp091` subprotocol. It implements protocol header, connection.start/start-ok with SASL PLAIN, tune/tune-ok, connection.open/open-ok, channel open/close, negotiated frame/channel/heartbeat limits, heartbeat transmission and monitoring, exchange/queue declarations and bindings, Basic publish/get/consume, content-frame assembly, acknowledgements/rejections/nacks/recover, mandatory returns, publisher confirms, transactions and per-channel asynchronous event dispatch.

The remote client is a declared AMQP 0-9-1 profile, not a claim of universal broker feature parity. PLAIN is the supported SASL mechanism; additional mechanisms are excluded. Remote exchange.bind/unbind are implemented and covered by method-level protocol tests. Live Node and Chromium clients complete connection/channel negotiation, queue declaration, publish, Basic.Get, acknowledgement, conditional deletion and orderly close against the TLS-protected HyrxMQ WSS listener. The server-side byte-stream adapter accepts short reads and arbitrary WebSocket message boundaries. Production deployments must use WSS and configure an explicit Origin allow-list appropriate to the application.

#### Qualification and source records

The PI acceptance record is [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md). The [requirements matrix](../../docs/engineering/HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md), [53-method/122-field traceability inventory](../../docs/engineering/HYRXWASM_AMQP_METHOD_TRACEABILITY.md), [normative source baseline](../../docs/engineering/HYRXWASM_AMQP_SPEC_BASELINE.md) and [30-item errata crosswalk](../../docs/engineering/HYRXWASM_AMQP_ERRATA_CROSSWALK.md) are the authoritative engineering records.

ABI 1.6 and the accumulated semantic/transport changes have a passing baseline fast-CI run, live Node/Chromium WSS round-trip evidence and a selected automated RabbitMQ semantic differential suite. PI-HW-AMQP-001 is **not yet closed**: M6 is complete for the declared profile, and the predeclared-exchange deletion regression passed in CI #1148. The expanded live WSS confirms/returns/consumer/QoS/Origin tests passed in CI #1141 and #1148; the WSS repeat sample passed its guardrails. Final exact-head CI #1163, embedded repeat-sample validation and final handover remain. This does not claim full AMQP feature parity, formal verification, persistence, exactly-once delivery or financial-sector certification.


### PI-HW-AMQP-001 qualification evidence

- Fast CI: [53225948477](https://github.com/zharia/HyrxMQ/actions/runs/53225948477) — passed, including native/sanitizer/fuzz suites, actual WASM, 250,000-cycle soak, bounded-memory recovery, Chromium/Firefox/WebKit compatibility, WSS/TLS and broker/router regressions.
- RabbitMQ differential: [53225377512](https://github.com/zharia/HyrxMQ/actions/runs/53225377512) — passed direct, fanout, topic and headers routing, Basic properties, typed headers, delivery/ack and conditional queue deletion.
- Live WSS: Node and Chromium browser clients completed the AMQP 0-9-1 connect/channel/declare/publish/get/ack/delete/close round trip against the live TLS listener. Expanded tests for confirms, mandatory returns, push consumers, QoS, requeue/redelivery and strict Origin allowlisting passed 8/8 probes in fast CI #1141.
- Restart/reconnect, multi-client AMQP interoperability and Kubernetes lifecycle qualification passed on the same implementation head.

See [CHANGELOG.md](CHANGELOG.md) and [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md) for current closure status. The programme remains open until the predeclared-exchange regression passes exact-head CI and the repeat performance sample and handover are complete. Embedded mode is volatile/in-memory; WSS mode requires a TLS-protected WebSocket endpoint in production.

### Authoritative PI-HW-AMQP-001 release status — 2 January 2027

This status supersedes earlier qualification checkpoints in this README. M0–M5 are complete for the declared profile; M6 is complete for the declared profile (48/48 domain requirements dispositioned: 45 implemented subsets, 2 profile decisions, 1 exclusion, 0 unverified); M7 live WSS integration passed 8/8 probes and the WSS performance repeat sample remained within provisional guardrails. The package remains source-prepared at 0.2.0 and unpublished.

Fast CI #1148 overall failed in the native/module job because a localhost-only unit test lacked explicit credentials after its insecure-localhost opt-in was corrected. The fixture now supplies both credentials and explicitly opts into insecure localhost; the production WSS secure-URL requirement remains unchanged. Fast CI #1151 exposed the credentials omission. Fast CI #1154 is the next full qualification run on the corrected source commit; its result must be inspected before acceptance. A subsequent documentation-only commit does not invalidate source test evidence, but the final main head still requires a complete green fast-CI run if release handover is to be asserted against that exact head.

The package gate builds the WASM module, runs `npm pack --dry-run`, and asserts the Apache-2.0 licence, public JavaScript modules, changelog and compiled module are present in the distributable. This is packaging qualification, not publication approval.


Changes to the PI-HW-AMQP-001 programme record, HyrxWASM AMQP engineering evidence, changelog or CI workflow now trigger the fast-CI qualification workflow, keeping release documentation changes subject to the same regression gate.

### 2027-01-02 — latest CI failure and correction

Fast CI #1163 failed in one semantic-model test because its fixture called nonexistent `client.createChannel()`. The client exposes `openChannel(channelId)`. The fixture now calls `client.openChannel(1)` in commit [074a8f33](https://github.com/zharia/HyrxMQ/commit/074a8f33dac009d5e0cc8079d9a19179dde3a11e). This is a test-only correction; no production transport or security policy changed. The correction has not yet been run by Actions; manually dispatch `Hyrx fast CI` on this exact main commit before treating release qualification as complete. The multi-client, restart/reconnect and Kubernetes lifecycle workflows passed on the parent commit.

### 2027-01-02 — authoritative PI-HW-AMQP-001 qualification status

The Basic.Get-Empty reserved-field test defect is fixed in [074a8f33](https://github.com/zharia/HyrxMQ/commit/074a8f33dac009d5e0cc8079d9a19179dde3a11e). It now uses the supported `client.openChannel(1)` API. This is a test-only correction; production code and WSS security policy are unchanged.

Fast CI [#1164](https://github.com/zharia/HyrxMQ/actions/runs/53233771615) and [#1165](https://github.com/zharia/HyrxMQ/actions/runs/53233817543) passed all four jobs. Native/module qualification passed 80/80 canonical tests, native regression, ASan/UBSan, six seeded fuzz campaigns, package dry-run, actual-WASM smoke, 250,000-cycle soak and bounded memory exhaustion/recovery. Chromium, Firefox and WebKit compatibility passed. Broker-image and Build/Router regression passed, including live WSS integration 8/8 in each run.

Multi-client interoperability #581/#582, Kubernetes lifecycle #479/#480 and restart/reconnect #470 passed. Embedded performance repeats measured 51,306 and 48,889 ops/s with zero WASM linear-memory growth; WSS repeats measured 2,380 and 2,780 round trips/s. The initial embedded baseline was not representative of current runner samples; the performance record documents the source comparison and recalibrated provisional guardrails.

Historical qualification checkpoints above are retained as an audit trail; the authoritative current status is COMPLETE as recorded in the final main-head closure section below. The package remains source-prepared at 0.2.0 and unpublished; publication is a separate release-owner action.



### PI-HW-AMQP-001 — final main-head closure, 2 January 2027

**Status: Complete — 9/9 milestones (100%).**

The final main head `b8a333c4586de693f2f05ec4f346018de8171218` passed [Hyrx fast CI #1168](https://github.com/zharia/HyrxMQ/actions/runs/53235983747), all four jobs successful. The final-head multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473 workflows also passed.

Acceptance evidence includes 80/80 canonical semantic tests, native regression, ASan/UBSan, six seeded fuzz campaigns, package dry-run/content validation, actual-WASM API smoke, 250,000-cycle soak, bounded-memory exhaustion/recovery, Chromium/Firefox/WebKit compatibility, broker-image qualification and Build/Router regression. Live WSS integration passed 8/8 probes.

Final embedded performance measured 50,675 ops/s, p95 0.036328 ms/op and zero WASM linear-memory growth. Final WSS performance measured 1,812 round trips/s, p95 0.673756 ms/op. Both pass the documented guardrails. The full three-sample record is in [HYRXWASM_AMQP_PERFORMANCE_BASELINE.md](../../docs/engineering/HYRXWASM_AMQP_PERFORMANCE_BASELINE.md).

The declared Hyrx AMQP profile is complete; this is not blanket AMQP 0-9-1 broker conformance. Embedded persistence, no-local, arbitrary argument-table and atomic transaction exclusions remain explicit. Package version 0.2.0 is source-prepared and unpublished; publication requires separate release-owner approval.


### ABI 1.7 — borrowed payload view and copy reduction

The current raw WASM ABI is version 1.7 with 43 exports. The additive `hyrx_payload_ptr(consumerId, deliveryTag, outSizePtr)` returns a borrowed, read-only pointer and its length in one delivery lookup. The pointer is valid only until settlement, queue deletion or engine shutdown. `HyrxEngine.readPayload()` copies it once into an independently owned JavaScript `Uint8Array`, so acknowledgement does not invalidate the returned payload.

The wrapper reuses a per-instance WASM scratch allocation for synchronous marshalling and releases it on shutdown or successful instance replacement. Fan-out clones keep independent message envelopes but share immutable payload and AMQP content-property buffers through reference counting. Pool release never clears or reuses a shared buffer. The public `message()` helper still copies input by default; only the internal synchronous publish path borrows the caller's view for the duration of the call.

 
### Bounded topology and delivery indexes

The embedded engine maintains bounded open-addressed indexes for queue names, exchange names and consumer IDs. Unacknowledged deliveries are indexed by delivery tag. ACK/NACK/discard use swap-removal for constant-time physical removal; delivery-tag neighbour links preserve logical delivery order independently, so consumer cancellation and requeue retain FIFO order. Index capacity is bounded by the engine's configured maximum topology/queue sizes; tombstones support safe deletion and key reuse. The native and reference-model tests check index repair and delivery-order invariants.


## Performance profile — 2 January 2027

The latest combined embedded/broker profile records **HyrxWASM ABI 1.7 with
43 exports**, source revision `1702fad69325ca99a955b9e14a5a887494a5b03d`.
On an AMD EPYC 9V45 runner with four logical CPUs, Node 24.24.0 and Mojo
1.0.0, the raw WASM ABI delivered 267k–306k operations/s for 64 B–4 KiB
payloads and 54.1k operations/s for 64 KiB. The JavaScript AMQP semantic
facade delivered 103k–122k operations/s for 64 B–4 KiB and 35.5k operations/s
for 64 KiB. Facade p50 ranged from 7.652 µs to 23.154 µs.

The measured facade/raw ratio is 1.52–2.60×, depending on payload. This is
not a like-for-like ABI call cost: the facade includes AMQP semantic validation,
envelope/content-header encoding, JS/WASM marshalling, delivery materialisation
and settlement. Linear memory did not grow during an individual payload-size
sample. The module artifact measured 54,944 bytes; instantiate and
initialisation took 153.538 ms.

The embedded HyrxWASM benchmark is distinct from the remote WSS client probe.
The embedded instance does not open a socket or connect to a broker. The live
WSS probe used a remote HyrxMQ endpoint over TLS and measured 100 publish/get/
ack cycles at 3,535 ops/s, p50 0.291 ms and p95 0.359 ms; 8/8 WSS checks passed.
Do not compare those networked round-trip rates directly with embedded
operations/s. Full methodology and qualification boundaries are recorded in
[the combined performance profile](../../docs/engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md).

A guarded fast path now removes avoidable normalisation and empty-header
allocation from the common default-exchange binary-publish case. Its full
multi-payload effect is not yet measured in a completed profile; the earlier
1.52–2.60× ratio remains the last completed full profile, not a post-
optimisation result. AMQP/TCP TLS certification later passed 10/10 threshold
checks in run #39 (9.82% overhead; throughput ratio 0.9018), but that run was
superseded during the one-hour soak. Runs #41 and #42 were cancelled by the
old performance workflow concurrency policy; commit
[20da956](https://github.com/zharia/HyrxMQ/commit/20da956a64638c28a48a3b351361bb559bec62a2)
prevents those cancellations and removes documentation-only triggers.
Remaining facade cost includes general AMQP validation/property handling,
delivery metadata decoding and owned-body materialisation. The raw ABI is not
the recommended application interface: the supported boundary remains the
JavaScript facade, while the raw ABI is trusted-host-only.


## Partial current-source profile — run #41

[Run #41](https://github.com/zharia/HyrxMQ/actions/runs/53276953190) was
cancelled later in its broker/transport workflow, but its embedded WASM matrix
and WSS probe completed and were retained in
[artifact 18456354713](https://github.com/zharia/HyrxMQ/actions/runs/53276953190/artifacts/18456354713).
This is partial evidence for the 2 January 2027 fast-path source, not a
completed full profile.

Environment: Intel Xeon 6975P-C, four logical CPUs, Linux 7.0.0-1021-aws,
Node 24.24.0, Python 3.14.4 and Mojo 1.0.0. WASM module size remained 54,944
bytes; instantiate/initialise measured 136.605 ms.

| Payload | Raw ABI ops/s | AMQP facade ops/s | Facade p50 |
|---:|---:|---:|---:|
| 64 B | 292,555 | 143,437 | 6.115 µs |
| 256 B | 292,445 | 139,379 | 6.251 µs |
| 1 KiB | 278,329 | 130,604 | 6.653 µs |
| 4 KiB | 253,708 | 112,577 | 7.715 µs |
| 64 KiB | 61,198 | 29,889 | 28.074 µs |

Facade/raw measured ratios were 2.04–2.25×; each individual sample recorded
zero WASM linear-memory growth. The 256 B fan-out probe measured 97,212,
46,028, 13,803 and 3,400 messages/s at 1, 4, 16 and 64 destinations.

The WSS probe passed 8/8 checks and completed 100 256 B cycles at 2,438 ops/s
(p50 0.404 ms, p95 0.537 ms), including a Chromium browser round trip. These
results are not directly comparable with the previous EPYC runner's WSS or
embedded numbers. The broker matrix retained four `OK` cells but no completed
UDS cell; the full paired matrix, historical source comparison and fresh
one-hour soak are still required before accepting the overall performance
increment.


The initial baseline stage in run #43 completed, but used the previous
comparator and is provisional: a subset with INCONCLUSIVE rows could still
return exit 0. Commit [d0bb824](https://github.com/zharia/HyrxMQ/commit/d0bb82464b8a5a5b8a2e6f840e678769966b731b)
adds strict completeness validation. Run #45
(https://github.com/zharia/HyrxMQ/actions/runs/53280919581) is queued to
validate the full historical/current capture. The new rule requires all five
broker cells, six throughput sizes with five repetitions each and the single
256-byte p99 latency sample per cell. The fresh one-hour soak in run #43 is
separate evidence and remains in progress.


The strict post-optimisation broker comparison requires complete throughput
repetitions, `all_verified=true` for every measured payload, and the 256-byte
p99 latency probe for every broker cell. This prevents a body-integrity defect
from being hidden by an otherwise plausible operations/second figure.


The final strict comparison gate is in
[run #48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558), queued
against comparator commit `713e2c6`. It checks the five broker cells, six
throughput sizes and five repetitions, body verification, the single 256-byte
p99 latency probe, and the host/source identity fields. The earlier pending
strict-gate attempts #45–#47 were superseded by later completeness changes.

## Latest complete embedded profile — run #43

[Performance profile #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492), source `cca902cc7ba1478c8a0bf1be60a8b939572f942a`, completed 24/24 workflow steps. Raw bundle: [artifact 18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204).

| Payload | Raw ABI ops/s | AMQP embedded facade ops/s | Facade p50 |
|---:|---:|---:|---:|
| 64 B | 289,406 | 144,765 | 6.118 µs |
| 256 B | 292,074 | 139,895 | 6.251 µs |
| 1 KiB | 278,310 | 132,488 | 6.616 µs |
| 4 KiB | 253,389 | 115,189 | 7.684 µs |
| 64 KiB | 61,280 | 29,908 | 27.977 µs |

The module was 54,944 bytes; instantiate plus initialise was 58.082 ms. WASM linear memory did not grow within any individual payload sample. The facade/raw ratio is 2.00–2.20x. This is the measured semantic/marshalling cost; the supported JavaScript facade remains the application interface.

The full broker matrix, strict same-runner comparison, 10/10 certification, fresh one-hour soak and 8/8 WSS checks are documented in the combined performance report and PI-HW-PERF-001. The comparison rating changed from R=0.983 to R=0.955 (delta -0.028, accepted +/-0.10 non-regression threshold), but remains below RabbitMQ parity for the measured closed-loop one-connection workload.
