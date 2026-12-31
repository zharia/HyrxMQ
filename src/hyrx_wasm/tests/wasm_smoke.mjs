import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { HyrxEngine } from '../js/hyrx.js';

const wasmBytes = await readFile(new URL('../dist/hyrx.wasm', import.meta.url));
globalThis.fetch = async () => new Response(wasmBytes, { status: 200 });

const engine = new HyrxEngine();
assert.equal(await engine.init(32, 'hyrx-wasm-smoke'), true);
assert.equal(engine.ready, true);
assert.equal(engine._exports().hyrx_abi_version(), 0x00010001);
assert.equal(engine.getLastError().name, 'NONE');

// A failed replacement artifact must not destroy the currently working instance.
const workingFetch = globalThis.fetch;
globalThis.fetch = async () => new Response(new Uint8Array([0, 1, 2, 3]), { status: 200 });
await assert.rejects(engine.init(32, 'invalid-wasm'), /Unsupported HyrxWASM ABI version/);
assert.equal(engine.ready, true);
globalThis.fetch = workingFetch;

// The JS facade must never silently round a uint64 through Number.
assert.equal(engine._toUint64(Number.MAX_SAFE_INTEGER, 'id'), BigInt(Number.MAX_SAFE_INTEGER));
assert.equal(engine._toUint64(0xffffffffffffffffn, 'id'), 0xffffffffffffffffn);
assert.equal(engine._publicUint64(0x20000000000000n, 'id'), 0x20000000000000n);
assert.equal(engine._writeString('uint64', () => 0x20000000000000n), 0x20000000000000n);
assert.equal(engine._writeStrings(['uint64'], () => 0x20000000000000n), 0x20000000000000n);
assert.throws(() => engine._toUint64(Number.MAX_SAFE_INTEGER + 1, 'id'), /safe integer/);
assert.throws(() => engine._toUint64(-1, 'id'), /unsigned 64-bit range/);
assert.throws(() => engine._safeNumber(0x20000000000000n, 'counter'), /safe integer range/);
assert.equal(engine._encodePayload(new Uint8Array(16 * 1024 * 1024)).byteLength, 16 * 1024 * 1024);
assert.throws(() => engine._encodePayload(new Uint8Array(16 * 1024 * 1024 + 1)), /16 MiB/);

assert.equal(engine.declareQueue('smoke'), 1);
assert.equal(engine.getLastError().name, 'NONE');
assert.equal(engine.declareQueue('smoke'), 0);
assert.equal(engine.getLastError().name, 'ALREADY_EXISTS');
assert.equal(engine.clearLastError(), true);
assert.equal(engine.getLastError().name, 'NONE');
assert.equal(engine.hasQueue('smoke'), 1);
assert.deepEqual(engine.listQueues(), ['smoke']);
assert.equal(engine.consume('missing-queue'), 0);
assert.equal(engine.getLastError().name, 'NOT_FOUND');

const consumer = engine.consume('smoke');
assert.ok(consumer > 0);
assert.equal(engine.nextMessage(consumer), 0);
assert.equal(engine.getLastError().name, 'NO_MESSAGE');

// Delivery tags start at one; zero is reserved for an empty queue.
assert.equal(engine.publishToQueue('small', new TextEncoder().encode('hello'), 'smoke'), 1);
const firstTag = engine.nextMessage(consumer);
assert.equal(firstTag, 1);
assert.deepEqual(Buffer.from(engine.readPayload(consumer, firstTag)), Buffer.from('hello'));
assert.throws(() => engine.acknowledge(consumer, Number.MAX_SAFE_INTEGER + 1), /safe integer/);
assert.throws(() => engine.reject(consumer, Number.MAX_SAFE_INTEGER + 1), /safe integer/);
assert.equal(engine.acknowledge(BigInt(consumer), BigInt(firstTag)), 1);
assert.equal(engine.nextMessage(consumer), 0);

// Application metadata round-trips exactly, including UTF-8 and embedded equals.
assert.equal(engine.publishToQueue(
  'metadata',
  new TextEncoder().encode('financial-message-envelope'),
  'smoke',
  {
    messageId: 0x123456789abcdef0n,
    headers: new Map([
      ['content-type', 'application/json; charset=utf-8'],
      ['correlation-id', 'payment=2026-0001'],
      ['idempotency-key', 'ledger-entry-000042'],
      ['origin', 'Treasury Δ']
    ])
  }
), 1);
const metadataTag = engine.nextMessage(consumer);
const metadata = engine.readMetadata(consumer, metadataTag);
assert.equal(metadata.messageId, 0x123456789abcdef0n);
assert.equal(metadata.headers.get('content-type'), 'application/json; charset=utf-8');
assert.equal(metadata.headers.get('correlation-id'), 'payment=2026-0001');
assert.equal(metadata.headers.get('idempotency-key'), 'ledger-entry-000042');
assert.equal(metadata.headers.get('origin'), 'Treasury Δ');
assert.equal(engine.acknowledge(consumer, metadataTag), 1);
assert.throws(() => engine.publishToQueue('bad-meta', new Uint8Array(1), 'smoke', {
  headers: { '': 'empty-key' }
}), /header key\/value/);
assert.throws(() => engine.publishToQueue('bad-meta', new Uint8Array(1), 'smoke', {
  messageId: Number.MAX_SAFE_INTEGER + 1
}), /safe integer/);
assert.throws(() => engine.publishToQueue('bad-meta', new Uint8Array(1), 'smoke', {
  headers: { ['bad\0key']: 'value' }
}), /without NUL/);
assert.throws(() => engine.publishToQueue('bad-meta', new Uint8Array(1), 'smoke', {
  headers: { key: 'bad\0value' }
}), /without NUL/);

// Invalid pointers and duplicate frees must fail closed in the custom allocator.
const wasmExports = engine._exports();
wasmExports.hyrx_free(1);
wasmExports.hyrx_free(0);
const allocation = wasmExports.hyrx_alloc(96);
assert.ok(allocation > 0);
assert.equal(allocation % 8, 0);
wasmExports.hyrx_free(allocation);
wasmExports.hyrx_free(allocation);

// Empty payloads are valid messages, not failed reads.
assert.equal(engine.publishToQueue('empty', new Uint8Array(0), 'smoke'), 1);
const emptyTag = engine.nextMessage(consumer);
assert.equal(emptyTag, 3);
assert.equal(engine.readPayload(consumer, emptyTag).byteLength, 0);
assert.equal(engine.acknowledge(consumer, emptyTag), 1);

// Payloads larger than the former 64 KiB wrapper limit round-trip intact.
const largePayload = Uint8Array.from({ length: 96 * 1024 }, (_, i) => i % 251);
assert.equal(engine.publishToQueue('large', largePayload, 'smoke'), 1);
const largeTag = engine.nextMessage(consumer);
assert.equal(largeTag, 4);
assert.deepEqual(Buffer.from(engine.readPayload(consumer, largeTag)), Buffer.from(largePayload));
assert.equal(engine.acknowledge(consumer, largeTag), 1);

// Cancellation requeues the cancelled consumer's unacknowledged message.
assert.equal(engine.publishToQueue('cancelled', new TextEncoder().encode('again'), 'smoke'), 1);
const abandonedTag = engine.nextMessage(consumer);
assert.equal(abandonedTag, 5);
assert.equal(engine.unregisterConsumer(consumer), 1);
const replacement = engine.consume('smoke');
const redeliveredTag = engine.nextMessage(replacement);
assert.equal(redeliveredTag, 6);
assert.equal(Buffer.from(engine.readPayload(replacement, redeliveredTag)).toString(), 'again');
assert.equal(engine.acknowledge(replacement, redeliveredTag), 1);

// A consumer cannot inspect or settle another consumer's delivery by guessing its tag.
const otherConsumer = engine.consume('smoke');
assert.equal(engine.publishToQueue('private', new TextEncoder().encode('owned'), 'smoke'), 1);
const ownedTag = engine.nextMessage(replacement);
assert.ok(ownedTag > 0);
assert.throws(() => engine.readPayload(otherConsumer, ownedTag), /Invalid or unavailable delivery/);
assert.equal(engine.getLastError().name, 'INVALID_DELIVERY');
assert.equal(engine.acknowledge(otherConsumer, ownedTag), 0);
assert.equal(engine.getLastError().name, 'INVALID_DELIVERY');
assert.equal(engine.acknowledge(replacement, ownedTag), 1);
assert.equal(engine.unregisterConsumer(otherConsumer), 1);

// Warm the allocator, then prove repeated temporary allocations are reused.
for (let i = 0; i < 100; i++) {
  assert.equal(engine.publishToQueue('warm', largePayload.subarray(0, 1024), 'smoke'), 1);
  const tag = engine.nextMessage(replacement);
  assert.ok(tag > 0);
  assert.equal(engine.readPayload(replacement, tag).byteLength, 1024);
  assert.equal(engine.acknowledge(replacement, tag), 1);
}
const memoryAfterWarmup = engine._exports().memory.buffer.byteLength;
for (let i = 0; i < 10000; i++) {
  assert.equal(engine.publishToQueue('loop', largePayload.subarray(0, 1024), 'smoke'), 1);
  const tag = engine.nextMessage(replacement);
  assert.ok(tag > 0);
  assert.equal(engine.readPayload(replacement, tag).byteLength, 1024);
  assert.equal(engine.acknowledge(replacement, tag), 1);
}
const stableMemoryBytes = engine._exports().memory.buffer.byteLength;
assert.equal(stableMemoryBytes, memoryAfterWarmup, 'linear memory grew after allocator warm-up');
assert.equal(engine.listQueues().includes('smoke'), true);
assert.equal(engine.stats().queues, 1);

engine.shutdown();
assert.equal(engine.ready, false);
assert.throws(() => engine.stats(), /not initialized/);
assert.equal(await engine.init(32, 'hyrx-wasm-smoke'), true);
engine.shutdown();

console.log(`HYRXWASM_SMOKE=PASS memory_bytes=${stableMemoryBytes}`);
