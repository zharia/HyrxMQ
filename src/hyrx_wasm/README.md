# HyrxWASM

HyrxWASM is the embedded, in-memory Hyrx messaging engine compiled to WebAssembly and exposed through a JavaScript wrapper.

**It is not an AMQP network client.** It does not connect to a broker, WebSocket, TCP socket, another browser tab, or another WASM instance. Each `HyrxEngine` instance owns its own engine state.

## Current implementation status

This package is undergoing a correctness and memory-safety stabilisation pass. Do not treat the current API as fully qualified for production use until the stabilisation exit criteria in [the engineering programme](../../docs/engineering/HYRXWASM_CHRONOS_AQUARIUM_COMPATIBILITY_PLAN.md) have passed.

The initial stabilisation tranche has addressed the allocator, delivery-tag, consumer-cancellation, prefetch, payload-read, publish-ownership and queue-deletion defects identified in the source audit. Native regression tests and an actual WASM/JavaScript runtime smoke test have been added. **Verified in CI on 2026-12-31:** run [52981892291](https://github.com/zharia/HyrxMQ/actions/runs/52981892291) passed all three jobs: HyrxWASM native/module tests, the production broker image and persistence recovery tests, and the Core/router regression suite. The WASM job passed native regression tests, raw WASM compilation, JavaScript syntax validation and the actual WASM/JS smoke suite. A preceding exact test run reported 7 native tests passed and 10,000 repeated publish/read/ack cycles with stable 1,638,400-byte linear memory after warm-up. The ownership, integer-boundary and identifier-exhaustion follow-ups were included in that successful run. A subsequent routing-hardening commit [6174681](https://github.com/zharia/HyrxMQ/commit/6174681cbc083db7e16ec72aba7b762d9b875ff7) adds bounded topic matching and atomic fan-out; its CI run is pending. Passing CI is evidence for the exercised tests, not proof of long-lived production or financial-grade reliability.

The remaining known limitations are:

- The embedded C/WASM API currently supports direct, fanout and topic exchanges. Headers exchanges are deliberately rejected until their header-argument routing semantics are implemented.
- The WIT file is a Component Model interface proposal only; it is not used to generate the raw WASM artifact, and its declarations must not be assumed to be implemented by the C export ABI.
- The JavaScript wrapper does not yet expose the full Hyrx message metadata/header contract.
- Message metadata currently exists in the internal C message struct but is not fully exposed for publish/read through the public JS API. User-supplied message IDs and string header round-tripping remain outstanding.
- Fan-out is now all-or-nothing for the bounded destination set; the 64-destination ceiling fails closed instead of silently truncating. Topic wildcard matching is bounded by the protocol field sizes. These latest routing changes await CI.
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

## Financial-message suitability

**Not qualified for financial production use.** HyrxWASM is a volatile, single-instance, in-memory component. It has no durable journal, fsync boundary, replication, crash recovery, authenticated remote transport, transaction coordinator, tamper-evident audit log, encryption-at-rest facility or exactly-once processing guarantee. Destroying the WASM instance, browser tab or hosting process loses queued and unacknowledged messages. An ACK only changes in-memory delivery state; it is not a durable commit.

Do not use HyrxWASM as the sole carrier or system of record for payment instructions, settlement messages, balances, ledger postings or other financially consequential events. It may be used for ephemeral local staging or computation only where loss is explicitly acceptable and the authoritative durable message is safely committed elsewhere.

A financial deployment should use a separately qualified durable HyrxMQ broker path and application-level transactional outbox/inbox, stable idempotency keys, replay-safe consumers, authenticated TLS/mTLS, least-privilege identities, monitored backups and tested recovery. The broker's passing CI suite is useful evidence but does not, by itself, establish financial-sector compliance or production suitability. End-to-end qualification must include the actual deployment, data store, keys, identity controls, recovery objectives, audit requirements and operational procedures.

## Scope boundary

HyrxWASM provides local embedded messaging. Remote interconnection is a separate concern and will use HyrxMQ's supported AMQP 0-9-1 transport path after this package has passed its stabilisation gate. No simulation-specific types or policies belong in HyrxWASM.
