# HyrxWASM

HyrxWASM is the embedded, in-memory Hyrx messaging engine compiled to WebAssembly and exposed through a JavaScript wrapper.

**It is not an AMQP network client.** It does not connect to a broker, WebSocket, TCP socket, another browser tab, or another WASM instance. Each `HyrxEngine` instance owns its own engine state.

## Current implementation status

This package is undergoing a correctness and memory-safety stabilisation pass. Do not treat the current API as fully qualified for production use until the stabilisation exit criteria in [the engineering programme](../../docs/engineering/HYRXWASM_CHRONOS_AQUARIUM_COMPATIBILITY_PLAN.md) have passed.

**Latest completed full-repository CI:** [run 53019469529](https://github.com/zharia/HyrxMQ/actions/runs/53019469529), commit `f051509de4bf3cd8850bc8d431dd35cbe69cb4d3`. All three jobs passed: HyrxWASM native/module build, production broker image and Core/router regression.

- **HyrxWASM:** 14 native tests and 14 ASan/UBSan tests passed. The job completed both 50,000-run coverage-guided campaigns (topic matcher and engine state), compiled the raw WASM module, checked JavaScript syntax, ran the actual WASM/JS smoke, completed the 250,000-cycle extended soak, and passed bounded-memory exhaustion/recovery. The engine-state campaign exercised publication, direct/topic/fanout routing, metadata, consumer ownership, prefetch, delivery, ACK, reject/requeue, cancellation, invalid identifiers and topology mutation. It checked queue/consumer ownership and accounting invariants after each generated operation.
- **Fuzz evidence:** the engine-state campaign completed 50,000 runs with 943 coverage counters, 4,697 feature edges and a 314-entry corpus (10,842 bytes); no crash, invariant trap, ASan finding or UBSan finding was reported. Topic and engine corpora were retained in [CI artifact 18351217448](https://github.com/zharia/HyrxMQ/actions/runs/53018527447/artifacts/18351217448) (30-day retention).
- **Extended runtime:** 250,000 actual-WASM publish/read/ack cycles completed in 1,700.6 ms. The soak verified exact deltas of 250,000 publishes, deliveries and acknowledgements, with no change to rejection, queue or consumer counts. Linear memory remained at 1,703,936 bytes after allocator warm-up.
- **Bounded-memory failure containment:** the 16 MiB module passed exhaustion and recovery: 14 one-MiB allocations, seven subsequent reuse allocations, and final linear memory of 15,990,784 bytes. The 50,000-cycle smoke also passed with stable 1,703,936-byte linear memory.
- **Topology and lifecycle:** the engine-state campaign now covers queue deletion/recreation, stale-binding cleanup and exchange deletion/recreation. A fresh JS facade remained uninitialised after failed HTTP and malformed-module loads, recovered on a valid module, and survived repeated shutdown/reinitialisation. The existing live-engine failed-replacement test also passed.
- **Production broker image:** image build, credential rejection, authenticated AMQP, persistent-volume publication, container replacement/recovery and silent-peer heartbeat expiry passed.
- **Core/router:** all three workflow jobs passed; the Core/router job completed its regression suite, including TLS/mTLS, WSS, WAL recovery, checkpoint crash boundaries, storage failure containment and protocol regressions.

These results establish only the scenarios and operating envelope above. They do not prove crash-free operation, long-lived production readiness or financial-sector compliance.

The remaining known limitations are:

- The embedded C/WASM API currently supports direct, fanout and topic exchanges. Headers exchanges are deliberately rejected until their header-argument routing semantics are implemented.
- The WIT file is a Component Model interface proposal only; it is not used to generate the raw WASM artifact. The operative raw ABI is declared in `src/hyrx_wasm/src/hyrx_wasm.h` and reports ABI version 1.2 at runtime. It includes a per-instance last-error register.
- The JavaScript wrapper exposes an intentionally limited metadata contract: caller-supplied 64-bit message IDs and up to 16 UTF-8 string headers. It does not expose full AMQP properties or typed field tables. Message IDs and headers are opaque metadata; HyrxWASM does not enforce uniqueness, idempotency or deduplication.
- Fan-out is now all-or-nothing for the bounded destination set; the 64-destination ceiling fails closed instead of silently truncating. Topic wildcard matching is bounded by the protocol field sizes. These routing changes passed CI run 52990627615.
- Consumer ownership is enforced for payload and metadata reads as well as ACK/reject; a consumer cannot inspect another consumer's unacknowledged delivery by guessing its tag. Cancelling a consumer requeues its outstanding deliveries in their original relative order, appended behind messages already waiting in the queue.
- The JavaScript facade accepts safe integer Numbers or BigInts for 64-bit consumer/delivery identifiers and preserves BigInt results above the safe Number range. It rejects unsafe Number inputs and refuses implicit precision loss.
- The JavaScript facade rejects payloads larger than 16 MiB before allocating WASM memory; this matches the engine-side payload limit.
- Queue capacity is limited to 65,536 messages; payloads are limited to 16 MiB; the engine supports up to 256 queues, 256 exchanges and 1,024 consumers. Fan-out matching is bounded to 64 destination queues.
- Consumer prefetch defaults to 256 and is configurable per consumer from 1 to 65,536 messages. Delivery attempt counts saturate at the unsigned 32-bit maximum rather than wrapping.
- The allocator is single-threaded. It checks heap address bounds before freeing, rejects invalid/double frees, and uses 64-bit intermediate arithmetic for WASM page-growth calculations. Long-lived production browser sessions remain unqualified.
- There is no remote networking in HyrxWASM. It does not connect to AMQP, WebSocket or TCP endpoints.

The latest completed CI now covers the eight-seed reference-model suite (32,768 operations), 40,000 seeded topic-matcher differential cases, 50,000-run topic and engine-state fuzz campaigns, retained fuzz corpora, deterministic allocation-failure rollback for engine/queue/exchange construction and publish cloning, 128 C-ABI init/shutdown cycles, failed module replacement, 50,000- and 250,000-cycle actual-WASM runs, and bounded-memory exhaustion/recovery.

Stabilisation is materially advanced but not complete. Remaining gates are: an independent generated reference model for multi-queue ordering and settlement outcomes; explicit fuzz/property coverage for queue deletion/rebinding and raw ABI metadata decoding; broader host/runtime lifecycle fault injection (malformed module, instantiation failure, failed reinitialisation and recovery); and a release evidence bundle tying invariants to exact tests, seeds, compiler/runtime versions, CI runs and retained corpus artifacts. The current engine-state fuzzer checks structural invariants, but is not yet an independent oracle for every expected message-ordering outcome.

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

This is a limited embedded message envelope, not the complete AMQP 0-9-1 properties or typed field-table model. Header exchanges, arbitrary typed headers, content encoding semantics and full AMQP message-property parity remain unsupported.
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
