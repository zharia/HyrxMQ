# HyrxWASM

HyrxWASM is the embedded, in-memory Hyrx messaging engine compiled to WebAssembly and exposed through a JavaScript wrapper.

**It is not an AMQP network client.** It does not connect to a broker, WebSocket, TCP socket, another browser tab, or another WASM instance. Each `HyrxEngine` instance owns its own engine state.

## Current implementation status

This package is undergoing a correctness and memory-safety stabilisation pass. Do not treat the current API as fully qualified for production use until the stabilisation exit criteria in [the engineering programme](../../docs/engineering/HYRXWASM_CHRONOS_AQUARIUM_COMPATIBILITY_PLAN.md) have passed.

**Latest full-repository CI:** [run 53003140844](https://github.com/zharia/HyrxMQ/actions/runs/53003140844), commit `8343148145270f5c4aa52a2bac51295bfd49a118`. The HyrxWASM and production broker image jobs passed; the Core/router job was still running at the time of this update. The HyrxWASM job passed 11 native tests, 11 ASan/UBSan tests, raw WASM compilation, JavaScript syntax and actual WASM/JS smoke.

- **HyrxWASM:** native suite and public C export tests passed; AddressSanitizer and UndefinedBehaviorSanitizer suite passed; raw WASM module compiled; JavaScript syntax and actual WASM/JS runtime smoke passed. The native suite now includes a deterministic 4,096-operation reference-model test and interleaved two-consumer cancellation coverage. The runtime smoke exercises metadata round-trips, malformed input rejection, consumer ownership, configurable prefetch, delivery-attempt counts, invalid/interior/out-of-range/double-free rejection, a 256-block fragmentation/reuse campaign and 10,000 repeated publish/read/ack cycles. Linear memory ended at 1,703,936 bytes after the allocator stress campaign; the repeated-operation portion checks stability after warm-up.
- **Production broker image:** image build, credential rejection, authenticated AMQP, persistent-volume publication, container replacement/recovery and silent-peer heartbeat expiry passed.
- **Core/router:** all 39 steps passed, including TLS/mTLS, WSS handshake, WAL recovery, checkpoint crash boundaries, storage failure containment and protocol regressions.

The broker-image job also passed production credential rejection, authenticated AMQP, persistent-volume recovery and heartbeat expiry. The Core/router job was not yet complete when this status was recorded. These results establish only the specific scenarios above, not long-lived production readiness or financial-sector compliance.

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

The ABI 1.2 backpressure and delivery-count changes, deterministic 4,096-operation reference-model test and interleaved cancellation coverage passed run 53001223394. The allocator fragmentation/reuse campaign and compiler-warning cleanup passed the HyrxWASM job in run 53003140844. A further native batch now adds explicit maximum queue/exchange/consumer/binding exhaustion and 128 repeated C-ABI init/shutdown cycles; its CI result is pending. Stabilisation remains incomplete: seeded property/fuzz campaigns, controlled WASM allocator exhaustion, longer soak runs, and lifecycle fault injection through the actual JS/WASM loader remain outstanding.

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

Current evidence is bounded, not universal: run 53001223394 passed the deterministic 4,096-operation reference-model trace, interleaved-consumer cancellation, native ASan/UBSan, actual WASM/JS smoke and a 10,000-cycle publish/read/ack loop. In run 53003140844, the HyrxWASM job passed 11 native and 11 sanitizer tests, WASM compilation, JS validation, a 256-block allocator fragmentation/reuse campaign and the runtime smoke; the broker image job also passed. The Core/router job was still running. Maximum-topology and 128-cycle lifecycle tests have since been added and await CI.

A clean finite test suite cannot mathematically prove that crashes are impossible. The release objective is a defensible, repeatable assurance case: known invariants, adversarial and resource-boundary coverage, seeded fuzz/property campaigns, extended soak results, zero unexplained sanitizer findings, and no unresolved high-severity defects. Do not claim “crash-free” as an absolute; report the exact test envelope and observed results.

The component does not promise persistence, recovery after instance destruction or cross-instance communication. Those are separate product capabilities and are not acceptance criteria for the reliability of this embedded engine. Likewise, financial-sector compliance is a separate assessment; this qualification programme addresses software correctness, memory safety and operational robustness.

## Scope boundary

HyrxWASM provides local embedded messaging. Remote interconnection is a separate concern and will use HyrxMQ's supported AMQP 0-9-1 transport path after this package has passed its stabilisation gate. No simulation-specific types or policies belong in HyrxWASM.
