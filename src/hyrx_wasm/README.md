# HyrxWASM

HyrxWASM is the embedded, in-memory Hyrx messaging engine compiled to WebAssembly and exposed through a JavaScript wrapper.

**It is not an AMQP network client.** It does not connect to a broker, WebSocket, TCP socket, another browser tab, or another WASM instance. Each `HyrxEngine` instance owns its own engine state.

## Current implementation status

This package is undergoing a correctness and memory-safety stabilisation pass. Do not treat the current API as fully qualified for production use until the stabilisation exit criteria in [the engineering programme](../../docs/engineering/HYRXWASM_CHRONOS_AQUARIUM_COMPATIBILITY_PLAN.md) have passed.

**Verified CI baseline (2026-12-31):** run [52997139424](https://github.com/zharia/HyrxMQ/actions/runs/52997139424) passed all three jobs. The HyrxWASM job passed 8 native tests, ASan/UBSan, raw WASM compilation, JavaScript syntax validation and the actual WASM/JS smoke test. The smoke completed 10,000 repeated publish/read/ack cycles with linear memory stable at 1,638,400 bytes after warm-up. Broker-image tests passed production credential rejection, authenticated AMQP, persistent-volume restart recovery and heartbeat expiry. Core/router passed its TLS/mTLS, WSS handshake, WAL/checkpoint crash-boundary and protocol regressions. The current ABI 1.2 prefetch, delivery-count and counter-saturation tranche is implemented and awaits CI qualification. Passing CI is evidence for the exercised tests, not proof of long-lived production or financial-grade reliability.

The remaining known limitations are:

- The embedded C/WASM API currently supports direct, fanout and topic exchanges. Headers exchanges are deliberately rejected until their header-argument routing semantics are implemented.
- The WIT file is a Component Model interface proposal only; it is not used to generate the raw WASM artifact. The operative raw ABI is declared in `src/hyrx_wasm/src/hyrx_wasm.h` and reports ABI version 1.2 at runtime. It includes a per-instance last-error register.
- The JavaScript wrapper exposes an intentionally limited metadata contract: caller-supplied 64-bit message IDs and up to 16 UTF-8 string headers. It does not expose full AMQP properties or typed field tables.
- Fan-out is now all-or-nothing for the bounded destination set; the 64-destination ceiling fails closed instead of silently truncating. Topic wildcard matching is bounded by the protocol field sizes. These routing changes passed CI run 52990627615.
- Consumer ownership is enforced for payload reads as well as ACK/reject; a consumer cannot inspect another consumer's unacknowledged delivery by guessing its tag.
- The JavaScript facade accepts safe integer Numbers or BigInts for 64-bit consumer/delivery identifiers and preserves BigInt results above the safe Number range. It rejects unsafe Number inputs and refuses implicit precision loss.
- The JavaScript facade rejects payloads larger than 16 MiB before allocating WASM memory; this matches the engine-side payload limit.
- Queue capacity is limited to 65,536 messages; payloads are limited to 16 MiB; the engine supports up to 256 queues, 256 exchanges and 1,024 consumers. Fan-out matching is bounded to 64 destination queues.
- Consumer prefetch defaults to 256 and is configurable per consumer from 1 to 65,536 messages. Delivery attempt counts saturate at the unsigned 32-bit maximum rather than wrapping.
- The allocator is single-threaded. It checks heap address bounds before freeing, rejects invalid/double frees, and uses 64-bit intermediate arithmetic for WASM page-growth calculations. Long-lived production browser sessions remain unqualified.
- There is no remote networking in HyrxWASM. It does not connect to AMQP, WebSocket or TCP endpoints.

The package remains under stabilisation. The ABI 1.2 backpressure and delivery-count changes require CI qualification, followed by fuzzing, long-duration soak tests and repeated-session qualification.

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

Message IDs are caller-supplied unsigned 64-bit values. Header keys and values are UTF-8 strings; at most 16 headers are supported, with 127-byte key and 255-byte value limits. `readMetadata` returns the message ID as a BigInt, a saturating `deliveryCount`, and headers as a Map. Consumer IDs and delivery tags are returned as Numbers while safely representable, and as BigInts above JavaScript's safe-integer range; either representation may be passed back to the API.

This is a limited embedded message envelope, not the complete AMQP 0-9-1 properties or typed field-table model. Header exchanges, arbitrary typed headers, content encoding semantics and full AMQP message-property parity remain unsupported.
## Consumer flow control

`consume(queueName)` retains the historical prefetch of 256. Supply an explicit bound when the workload requires tighter or looser in-flight limits:

```js
const consumerId = engine.consume('payments', 1);
```

Prefetch must be an integer from 1 to 65,536. When a consumer reaches its outstanding-delivery limit, `nextMessage()` returns zero and `getLastError()` reports `PREFETCH_LIMIT`; after a delivery is acknowledged or rejected, another may be received. `readMetadata()` includes `deliveryCount`: the first delivery is one and subsequent redeliveries increment it. The counter saturates at `2^32 - 1` rather than wrapping.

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

## Financial-message suitability

**Not qualified for financial production use.** HyrxWASM is a volatile, single-instance, in-memory component. It has no durable journal, fsync boundary, replication, crash recovery, authenticated remote transport, transaction coordinator, tamper-evident audit log, encryption-at-rest facility or exactly-once processing guarantee. Destroying the WASM instance, browser tab or hosting process loses queued and unacknowledged messages. An ACK only changes in-memory delivery state; it is not a durable commit.

Do not use HyrxWASM as the sole carrier or system of record for payment instructions, settlement messages, balances, ledger postings or other financially consequential events. It may be used for ephemeral local staging or computation only where loss is explicitly acceptable and the authoritative durable message is safely committed elsewhere.

A financial deployment should use a separately qualified durable HyrxMQ broker path and application-level transactional outbox/inbox, stable idempotency keys, replay-safe consumers, authenticated TLS/mTLS, least-privilege identities, monitored backups and tested recovery. The broker's passing CI suite is useful evidence but does not, by itself, establish financial-sector compliance or production suitability. End-to-end qualification must include the actual deployment, data store, keys, identity controls, recovery objectives, audit requirements and operational procedures.

## Scope boundary

HyrxWASM provides local embedded messaging. Remote interconnection is a separate concern and will use HyrxMQ's supported AMQP 0-9-1 transport path after this package has passed its stabilisation gate. No simulation-specific types or policies belong in HyrxWASM.
