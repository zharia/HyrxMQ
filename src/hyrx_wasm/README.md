# HyrxWASM

HyrxWASM is the embedded, in-memory Hyrx messaging engine compiled to WebAssembly and exposed through a JavaScript wrapper.

**It is not an AMQP network client.** It does not connect to a broker, WebSocket, TCP socket, another browser tab, or another WASM instance. Each `HyrxEngine` instance owns its own engine state.

## Current implementation status

This package is undergoing a correctness and memory-safety stabilisation pass. Do not treat the current API as fully qualified for production use until the stabilisation exit criteria in [the engineering programme](../../docs/engineering/HYRXWASM_CHRONOS_AQUARIUM_COMPATIBILITY_PLAN.md) have passed.

The initial stabilisation tranche has addressed the allocator, delivery-tag, consumer-cancellation, prefetch, payload-read, publish-ownership and queue-deletion defects identified in the source audit. Native regression tests and an actual WASM/JavaScript runtime smoke test have been added. **Verified in CI on 2026-12-30:** the native regression suite passed (7 passed, 0 failed), the raw WASM module built, JavaScript syntax validation passed, and the actual WASM/JavaScript smoke test passed. The smoke test completed 10,000 repeated publish/read/ack cycles with linear memory at 1,638,400 bytes after warm-up. This verifies the current test envelope; it does not yet constitute long-lived production qualification. Follow-up changes now also enforce payload-read ownership and guard JavaScript integer/payload bounds; their CI qualification is pending.

The remaining known limitations are:

- The embedded C/WASM API currently supports direct, fanout and topic exchanges. Headers exchanges are deliberately rejected until their header-argument routing semantics are implemented.
- The WIT file is a Component Model interface proposal only; it is not used to generate the raw WASM artifact, and its declarations must not be assumed to be implemented by the C export ABI.
- The JavaScript wrapper does not yet expose the full Hyrx message metadata/header contract.
- Consumer ownership is enforced for payload reads as well as ACK/reject; a consumer cannot inspect another consumer's unacknowledged delivery by guessing its tag.
- The JavaScript facade accepts safe integer Numbers or BigInts for 64-bit consumer/delivery identifiers. It rejects unsafe Number inputs and refuses to convert 64-bit counters to Number when precision would be lost. The raw WASM ABI retains its unsigned 64-bit BigInt values.
- The JavaScript facade rejects payloads larger than 16 MiB before allocating WASM memory; this matches the engine-side payload limit.
- Queue capacity is limited to 65,536 messages; payloads are limited to 16 MiB; the engine supports up to 256 queues, 256 exchanges and 1,024 consumers. Fan-out matching is bounded to 64 destination queues.
- Consumer prefetch is currently fixed at 256; there is not yet a public per-consumer prefetch setting.
- The allocator is single-threaded and the package is not yet qualified for long-lived production browser sessions.
- There is no remote networking in HyrxWASM. It does not connect to AMQP, WebSocket or TCP endpoints.

The package remains under stabilisation. Production qualification requires the native tests, WASM build and runtime smoke test to pass in CI, followed by the remaining API/contract work and repeated-session testing.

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

## Scope boundary

HyrxWASM provides local embedded messaging. Remote interconnection is a separate concern and will use HyrxMQ's supported AMQP 0-9-1 transport path after this package has passed its stabilisation gate. No simulation-specific types or policies belong in HyrxWASM.
