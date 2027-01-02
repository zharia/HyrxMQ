import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { HyrxEngine } from '../js/hyrx.js';
import { encodeBasicContentHeader, decodeBasicContentHeader } from '../js/amqp_content_header.js';
import { AMQPEmbeddedConnection } from '../js/amqp_embedded.js';
import { field } from '../js/amqp_semantics.js';

const wasmBytes = await readFile(new URL('../dist/hyrx.wasm', import.meta.url));
globalThis.fetch = async () => new Response(wasmBytes, { status: 200 });

const engine = new HyrxEngine();
assert.equal(await engine.init(32, 'hyrx-wasm-smoke'), true);
assert.equal(engine.ready, true);
assert.equal(engine._exports().hyrx_abi_version(), 0x00010007);
assert.equal(engine.getLastError().name, 'NONE');

// A failed replacement artifact must not destroy the currently working instance.
const workingFetch = globalThis.fetch;
globalThis.fetch = async () => new Response('temporarily unavailable', { status: 503 });
await assert.rejects(engine.init(32, 'unavailable-wasm'), /Unable to load HyrxWASM \(503\)/);
assert.equal(engine.ready, true);
globalThis.fetch = async () => new Response(new Uint8Array([0, 1, 2, 3]), { status: 200 });
await assert.rejects(engine.init(32, 'invalid-module-wasm'));
assert.equal(engine.ready, true);
globalThis.fetch = workingFetch;

// Failed first-time loads leave a fresh facade uninitialised and recoverable.
const recoveryEngine = new HyrxEngine();
globalThis.fetch = async () => new Response('temporarily unavailable', { status: 503 });
await assert.rejects(recoveryEngine.init(32, 'initial-load-unavailable'), /Unable to load HyrxWASM \(503\)/);
assert.equal(recoveryEngine.ready, false);
globalThis.fetch = async () => new Response(new Uint8Array([0, 1, 2, 3]), { status: 200 });
await assert.rejects(recoveryEngine.init(32, 'initial-load-invalid-module'));
assert.equal(recoveryEngine.ready, false);
globalThis.fetch = workingFetch;

// A host-side WebAssembly instantiation failure must preserve the old instance
// and leave a first-time facade recoverable.
const realInstantiate = WebAssembly.instantiate;
WebAssembly.instantiate = async () => {
  throw new WebAssembly.CompileError('injected instantiation failure');
};
await assert.rejects(engine.init(32, 'injected-instantiation-failure'), /injected instantiation failure/);
assert.equal(engine.ready, true);
await assert.rejects(recoveryEngine.init(32, 'injected-first-instantiation-failure'), /injected instantiation failure/);
assert.equal(recoveryEngine.ready, false);
WebAssembly.instantiate = realInstantiate;

assert.equal(await recoveryEngine.init(32, 'initial-load-recovery'), true);
recoveryEngine._writeString('retained-scratch', () => true);
assert.ok(recoveryEngine._scratchPtr > 0);
recoveryEngine.shutdown();
assert.equal(recoveryEngine._scratchPtr, 0, 'shutdown must release retained scratch memory');
assert.equal(recoveryEngine._scratchCapacity, 0);
recoveryEngine.shutdown();
assert.equal(recoveryEngine.ready, false);
assert.equal(await recoveryEngine.init(32, 'repeated-reinitialisation'), true);
recoveryEngine.shutdown();

// The JS facade must never silently round a uint64 through Number.
assert.equal(engine._toUint64(Number.MAX_SAFE_INTEGER, 'id'), BigInt(Number.MAX_SAFE_INTEGER));
assert.equal(engine._toUint64(0xffffffffffffffffn, 'id'), 0xffffffffffffffffn);
assert.equal(engine._publicUint64(0x20000000000000n, 'id'), 0x20000000000000n);
assert.equal(engine._publicUint64(-81985529216486896n, 'id'), 0xfedcba9876543210n,
  'signed WebAssembly i64 result was not restored to uint64');
assert.equal(engine._writeString('uint64', () => 0x20000000000000n), 0x20000000000000n);
assert.equal(engine._writeStrings(['uint64'], () => 0x20000000000000n), 0x20000000000000n);
assert.throws(() => engine._toUint64(Number.MAX_SAFE_INTEGER + 1, 'id'), /safe integer/);
assert.throws(() => engine._toUint64(-1, 'id'), /unsigned 64-bit range/);
assert.throws(() => engine.consume('smoke', 0), /prefetch must be an integer/);
assert.throws(() => engine.consume('smoke', 65537), /prefetch must be an integer/);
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
const firstSnapshot = engine.readPayload(consumer, firstTag);
assert.deepEqual(Buffer.from(firstSnapshot), Buffer.from('hello'));
const initialScratchPtr = engine._scratchPtr;
const initialScratchCapacity = engine._scratchCapacity;
assert.ok(initialScratchPtr > 0 && initialScratchCapacity >= 1);
assert.equal(engine._writeString('scratch-reuse', ptr => ptr), initialScratchPtr,
  'small synchronous string operations must reuse the retained WASM scratch allocation');
assert.throws(() => engine.acknowledge(consumer, Number.MAX_SAFE_INTEGER + 1), /safe integer/);
assert.throws(() => engine.reject(consumer, Number.MAX_SAFE_INTEGER + 1), /safe integer/);
assert.equal(engine.acknowledge(BigInt(consumer), BigInt(firstTag)), 1);
assert.equal(engine._writeString('x'.repeat(initialScratchCapacity + 32), () => true), true);
assert.ok(engine._scratchCapacity > initialScratchCapacity,
  'scratch storage must grow when an operation exceeds its retained capacity');
assert.equal(Buffer.from(firstSnapshot).toString(), 'hello',
  'readPayload must return an owned snapshot that survives settlement and scratch reuse');
assert.equal(engine.nextMessage(consumer), 0);

// Headers-exchange routing uses an atomic multi-queue publish ABI.
assert.equal(engine.declareQueue('batch-smoke-a'), 1);
assert.equal(engine.declareQueue('batch-smoke-b'), 1);
assert.equal(engine.publishToQueues('headers.route', new TextEncoder().encode('batch'), [
  'batch-smoke-a', 'batch-smoke-b'
], { messageId: 0x1020304050607080n }), 2);
assert.equal(engine.getQueueDepth('batch-smoke-a'), 1);
assert.equal(engine.getQueueDepth('batch-smoke-b'), 1);
assert.equal(engine.publishToQueues('headers.route', new Uint8Array([1]), [
  'batch-smoke-a', 'missing-batch'
]), 0);
assert.equal(engine.getLastError().name, 'NOT_FOUND');
assert.equal(engine.getQueueDepth('batch-smoke-a'), 1);
assert.equal(engine.getQueueDepth('batch-smoke-b'), 1);

// AMQP reject/requeue=false discards the message and releases prefetch capacity.
assert.equal(engine.declareQueue('discard-smoke'), 1);
assert.equal(engine.publishToQueue('discard', new Uint8Array([68]), 'discard-smoke'), 1);
const discardConsumer = engine.consume('discard-smoke', 1);
const discardTag = engine.nextMessage(discardConsumer);
assert.ok(discardTag > 0);
assert.equal(engine.discard(discardConsumer, discardTag), 1);
assert.equal(engine.getQueueDepth('discard-smoke'), 0);
assert.equal(engine.discard(discardConsumer, discardTag), 0);
assert.equal(engine.getLastError().name, 'INVALID_DELIVERY');
assert.equal(engine.unregisterConsumer(discardConsumer), 1);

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
assert.equal(metadata.deliveryCount, 1);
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

// A per-consumer prefetch of one enforces backpressure and tracks redelivery.
assert.equal(engine.declareQueue('prefetch'), 1);
assert.equal(engine.publishToQueue('a', new Uint8Array([65]), 'prefetch'), 1);
assert.equal(engine.publishToQueue('b', new Uint8Array([66]), 'prefetch'), 1);
const prefetchConsumer = engine.consume('prefetch', 1);
const prefetchTag1 = engine.nextMessage(prefetchConsumer);
assert.equal(prefetchTag1, 1);
assert.equal(engine.readMetadata(prefetchConsumer, prefetchTag1).deliveryCount, 1);
assert.equal(engine.nextMessage(prefetchConsumer), 0);
assert.equal(engine.getLastError().name, 'PREFETCH_LIMIT');
assert.equal(engine.reject(prefetchConsumer, prefetchTag1), 1);
const prefetchTag2 = engine.nextMessage(prefetchConsumer);
assert.equal(prefetchTag2, 2);
assert.equal(engine.readMetadata(prefetchConsumer, prefetchTag2).deliveryCount, 1);
assert.equal(engine.acknowledge(prefetchConsumer, prefetchTag2), 1);
const prefetchRedelivery = engine.nextMessage(prefetchConsumer);
assert.equal(prefetchRedelivery, 3);
assert.equal(engine.readMetadata(prefetchConsumer, prefetchRedelivery).deliveryCount, 2);
assert.equal(engine.acknowledge(prefetchConsumer, prefetchRedelivery), 1);
assert.equal(engine.unregisterConsumer(prefetchConsumer), 1);

// Invalid pointers, duplicate frees, fragmentation and reuse must fail safely.
const wasmExports = engine._exports();

// Keep the raw WASM export surface synchronized with the authoritative public
// header and the 42-row ABI qualification matrix.
const abiHeader = await readFile(new URL('../src/hyrx_wasm.h', import.meta.url), 'utf8');
const declaredAbiExports = [...abiHeader.matchAll(/\b(hyrx_[A-Za-z0-9_]+)\s*\(/g)].map(match => match[1]);
assert.equal(declaredAbiExports.length, 42, 'Update the ABI qualification matrix when the public export inventory changes');
assert.equal(new Set(declaredAbiExports).size, declaredAbiExports.length, 'duplicate public ABI declaration');
const actualWasmExports = new Set(Object.keys(wasmExports));
for (const name of declaredAbiExports) {
  assert.ok(actualWasmExports.has(name), `public ABI declaration missing from WASM exports: ${name}`);
}

// Raw ABI boundary qualification: invalid scalar/pointer combinations must fail
// without changing queue state, and undersized output buffers must be retryable.
assert.equal(wasmExports.hyrx_init(65537), 0);
assert.equal(engine.getLastError().name, 'INVALID_ARGUMENT');
assert.equal(engine.hasQueue('smoke'), 1, 'rejected reinitialisation replaced the live engine');

const rawBytes = (bytes) => {
  const ptr = wasmExports.hyrx_alloc(bytes.byteLength);
  assert.ok(ptr > 0, 'raw ABI test allocation failed');
  new Uint8Array(wasmExports.memory.buffer, ptr, bytes.byteLength).set(bytes);
  return ptr;
};
const rawCString = (value) => rawBytes(new TextEncoder().encode(value + '\0'));

// ABI-01: the freestanding allocator deliberately normalises malloc(0) to
// one aligned byte. Lock this down at the exported ABI so hosts never depend
// on platform-specific C malloc(0) behaviour.
const zeroSizeAllocation = wasmExports.hyrx_alloc(0);
assert.ok(zeroSizeAllocation > 0, 'hyrx_alloc(0) must return a freeable allocation');
new Uint8Array(wasmExports.memory.buffer, zeroSizeAllocation, 1)[0] = 0x5a;
assert.equal(new Uint8Array(wasmExports.memory.buffer, zeroSizeAllocation, 1)[0], 0x5a);
wasmExports.hyrx_free(zeroSizeAllocation);

// Repeated zero-size requests must produce independently freeable regions;
// freeing them in reverse order must leave the allocator reusable.
const zeroSizeAllocations = Array.from({ length: 32 }, (_, index) => {
  const pointer = wasmExports.hyrx_alloc(0);
  assert.ok(pointer > 0, `repeated hyrx_alloc(0) failed at index ${index}`);
  assert.equal(pointer % 8, 0);
  new Uint8Array(wasmExports.memory.buffer, pointer, 1)[0] = index;
  return pointer;
});
assert.equal(new Set(zeroSizeAllocations).size, zeroSizeAllocations.length,
  'simultaneously live zero-size allocations must not alias');
for (let index = zeroSizeAllocations.length - 1; index >= 0; index--) {
  assert.equal(new Uint8Array(wasmExports.memory.buffer, zeroSizeAllocations[index], 1)[0], index);
  wasmExports.hyrx_free(zeroSizeAllocations[index]);
}
const zeroSizeReuse = wasmExports.hyrx_alloc(0);
assert.ok(zeroSizeReuse > 0, 'allocator did not recover after repeated zero-size allocations');
wasmExports.hyrx_free(zeroSizeReuse);

const withRawStrings = (values, callback) => {
  const pointers = values.map(rawCString);
  try {
    return callback(...pointers);
  } finally {
    for (const pointer of pointers) wasmExports.hyrx_free(pointer);
  }
};

// ABI-01: scalar status, declaration, lookup and topology lifecycle exports.
assert.equal(wasmExports.hyrx_abi_version(), 0x00010007);
assert.equal(wasmExports.hyrx_last_error(), 0);
assert.equal(wasmExports.hyrx_clear_error(), undefined);
assert.equal(wasmExports.hyrx_last_error(), 0);
// Clearing an already-clear error register is idempotent.
assert.equal(wasmExports.hyrx_clear_error(), undefined);
assert.equal(wasmExports.hyrx_last_error(), 0);
assert.equal(wasmExports.hyrx_declare_queue(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2); // INVALID_ARGUMENT
assert.equal(wasmExports.hyrx_clear_error(), undefined);
assert.equal(wasmExports.hyrx_last_error(), 0);

withRawStrings(['abi-scalar-queue'], queue => {
  assert.equal(wasmExports.hyrx_declare_queue(queue), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_declare_queue(queue), 0);
  assert.equal(wasmExports.hyrx_last_error(), 4); // ALREADY_EXISTS
  assert.equal(wasmExports.hyrx_has_queue(queue), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
});
withRawStrings(['abi-scalar-missing'], missing => {
  assert.equal(wasmExports.hyrx_has_queue(missing), 0);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_get_queue_depth(missing), 0);
  assert.equal(wasmExports.hyrx_last_error(), 3); // NOT_FOUND
});
assert.equal(wasmExports.hyrx_has_queue(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2);

withRawStrings(['abi-scalar-direct'], exchange => {
  assert.equal(wasmExports.hyrx_declare_exchange(exchange, 0), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_declare_exchange(exchange, 0), 0);
  assert.equal(wasmExports.hyrx_last_error(), 4);
  assert.equal(wasmExports.hyrx_declare_exchange(exchange, 3), 0);
  assert.equal(wasmExports.hyrx_last_error(), 9); // UNSUPPORTED headers exchange
  assert.equal(wasmExports.hyrx_declare_exchange(exchange, 99), 0);
  assert.equal(wasmExports.hyrx_last_error(), 2);
  assert.equal(wasmExports.hyrx_has_exchange(exchange), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
});
assert.equal(wasmExports.hyrx_declare_exchange(0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2);
assert.equal(wasmExports.hyrx_has_exchange(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2);

withRawStrings(['abi-scalar-queue', 'abi-scalar-direct', 'abi-scalar.route'], (queue, exchange, key) => {
  assert.equal(wasmExports.hyrx_bind_queue(queue, exchange, key), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_bind_queue(queue, exchange, key), 0);
  assert.equal(wasmExports.hyrx_last_error(), 4);
  assert.equal(wasmExports.hyrx_unbind_queue(queue, exchange, key), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_unbind_queue(queue, exchange, key), 0);
  assert.equal(wasmExports.hyrx_last_error(), 3);
  assert.equal(wasmExports.hyrx_bind_queue(0, exchange, key), 0);
  assert.equal(wasmExports.hyrx_last_error(), 2);
});
withRawStrings(['abi-scalar-missing', 'abi-scalar-direct', 'route'], (queue, exchange, key) => {
  assert.equal(wasmExports.hyrx_bind_queue(queue, exchange, key), 0);
  assert.equal(wasmExports.hyrx_last_error(), 3);
});
withRawStrings(['abi-scalar-queue', 'abi-scalar-missing', 'route'], (queue, exchange, key) => {
  assert.equal(wasmExports.hyrx_unbind_queue(queue, exchange, key), 0);
  assert.equal(wasmExports.hyrx_last_error(), 3);
});
withRawStrings(['abi-scalar-missing'], missing => {
  assert.equal(wasmExports.hyrx_delete_queue(missing), -1);
  assert.equal(wasmExports.hyrx_last_error(), 3);
  assert.equal(wasmExports.hyrx_delete_exchange(missing), -1);
  assert.equal(wasmExports.hyrx_last_error(), 3);
});
withRawStrings(['abi-scalar-queue', 'abi-scalar-direct'], (queue, exchange) => {
  assert.equal(wasmExports.hyrx_delete_queue(queue), 0);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_delete_exchange(exchange), 0);
  assert.equal(wasmExports.hyrx_last_error(), 0);
});

// Deleting a queue is destructive by contract: it returns the total number
// of ready plus in-flight messages, removes its consumers and all bindings,
// and invalidates outstanding delivery tags. Recreating the queue must not
// resurrect the old exchange binding.
withRawStrings(['abi-delete-queue', 'abi-delete-exchange', 'abi-delete.route'],
  (queue, exchange, route) => {
    assert.equal(wasmExports.hyrx_declare_queue(queue), 1);
    assert.equal(wasmExports.hyrx_declare_exchange(exchange, 0), 1);
    assert.equal(wasmExports.hyrx_bind_queue(queue, exchange, route), 1);
    const consumersBeforeDelete = engine.stats().consumers;
    const deleteConsumer = wasmExports.hyrx_consume(queue);
    assert.ok(deleteConsumer > 0n);
    const deletePayload = rawBytes(new Uint8Array([0x71, 0x72]));
    try {
      assert.equal(wasmExports.hyrx_publish_to_queue(route, deletePayload, 2, queue), 1);
      assert.equal(wasmExports.hyrx_publish_to_queue(route, deletePayload, 2, queue), 1);
      const outstandingTag = wasmExports.hyrx_next_message(deleteConsumer);
      assert.ok(outstandingTag > 0n);
      assert.equal(wasmExports.hyrx_get_queue_depth(queue), 1);
      assert.equal(wasmExports.hyrx_delete_queue(queue), 2,
        'queue deletion must report both ready and in-flight messages discarded');
      assert.equal(wasmExports.hyrx_last_error(), 0);
      assert.equal(wasmExports.hyrx_has_queue(queue), 0);
      assert.equal(wasmExports.hyrx_last_error(), 0);
      assert.equal(engine.stats().consumers, consumersBeforeDelete,
        'queue deletion left an orphaned consumer');
      assert.equal(wasmExports.hyrx_next_message(deleteConsumer), 0n);
      assert.equal(wasmExports.hyrx_last_error(), 3);
      assert.equal(wasmExports.hyrx_acknowledge(deleteConsumer, outstandingTag), 0);
      assert.equal(wasmExports.hyrx_last_error(), 8);
      assert.equal(wasmExports.hyrx_has_exchange(exchange), 1);
      assert.equal(wasmExports.hyrx_last_error(), 0);
      assert.equal(wasmExports.hyrx_publish(route, deletePayload, 2, exchange), 0);
      assert.equal(wasmExports.hyrx_last_error(), 7,
        'queue deletion retained a stale exchange binding');

      assert.equal(wasmExports.hyrx_declare_queue(queue), 1);
      assert.equal(wasmExports.hyrx_publish(route, deletePayload, 2, exchange), 0);
      assert.equal(wasmExports.hyrx_last_error(), 7,
        'queue recreation unexpectedly restored the deleted binding');
      assert.equal(wasmExports.hyrx_bind_queue(queue, exchange, route), 1);
      assert.equal(wasmExports.hyrx_publish(route, deletePayload, 2, exchange), 1);
      const replacementConsumer = wasmExports.hyrx_consume(queue);
      assert.ok(replacementConsumer > 0n);
      const replacementTag = wasmExports.hyrx_next_message(replacementConsumer);
      assert.ok(replacementTag > 0n);
      assert.equal(wasmExports.hyrx_acknowledge(replacementConsumer, replacementTag), 1);
      assert.equal(wasmExports.hyrx_unregister_consumer(replacementConsumer), 1);
      assert.equal(wasmExports.hyrx_delete_exchange(exchange), 0);
      assert.equal(wasmExports.hyrx_last_error(), 0);
      assert.equal(wasmExports.hyrx_has_exchange(exchange), 0);
      assert.equal(wasmExports.hyrx_last_error(), 0);
      assert.equal(wasmExports.hyrx_delete_queue(queue), 0);
      assert.equal(wasmExports.hyrx_last_error(), 0);
    } finally {
      wasmExports.hyrx_free(deletePayload);
    }
  });
assert.equal(wasmExports.hyrx_has_queue(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2);

const rawQueue = rawCString('abi-boundary');
const rawRouting = rawCString('abi-boundary.key');
const rawPayload = rawBytes(new Uint8Array([0x42, 0x43]));

// ABI-02: exercise both legacy and metadata-aware publish exports directly.
withRawStrings(['abi-publish-queue', 'abi-publish-direct', 'abi.publish.route'], (queue, exchange, route) => {
  assert.equal(wasmExports.hyrx_declare_queue(queue), 1);
  assert.equal(wasmExports.hyrx_declare_exchange(exchange, 0), 1);
  assert.equal(wasmExports.hyrx_bind_queue(queue, exchange, route), 1);
  const payload = rawBytes(new Uint8Array([0x41, 0x42, 0x43]));
  const headerBlob = new Uint8Array([
    0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d, 0x74, 0x79, 0x70, 0x65, 0,
    0x61, 0x70, 0x70, 0x6c, 0x69, 0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x2f, 0x6f, 0x63, 0x74, 0x65, 0x74, 0x2d, 0x73, 0x74, 0x72, 0x65, 0x61, 0x6d, 0
  ]);
  const headers = rawBytes(headerBlob);
  const contentPropertiesBytes = encodeBasicContentHeader({ contentType: 'application/octet-stream', priority: 7 }, 3n);
  const contentProperties = rawBytes(contentPropertiesBytes);
  const oversizedContentProperties = rawBytes(new Uint8Array(1024 * 1024 + 1));
  const maximumHeaderBytes = new TextEncoder().encode(
    Array.from({ length: 16 }, (_, index) => `key-${index}\0value-${index}\0`).join('')
  );
  const maximumHeaders = rawBytes(maximumHeaderBytes);
  const excessiveHeaderBytes = new TextEncoder().encode(
    Array.from({ length: 17 }, (_, index) => `key-${index}\0value-${index}\0`).join('')
  );
  const excessiveHeaders = rawBytes(excessiveHeaderBytes);
  try {
    assert.equal(wasmExports.hyrx_publish(route, payload, 3, exchange), 1);
    assert.equal(wasmExports.hyrx_publish_with_envelope(route, payload, 3, exchange,
      0x123456789abcdef0n, headers, headerBlob.byteLength, contentProperties, contentPropertiesBytes.byteLength), 1);
    assert.equal(wasmExports.hyrx_publish_to_queue(route, payload, 3, queue), 1);
    assert.equal(wasmExports.hyrx_publish_to_queue_with_envelope(route, payload, 3, queue,
      0xfedcba9876543210n, headers, headerBlob.byteLength, contentProperties, contentPropertiesBytes.byteLength), 1);
    assert.equal(wasmExports.hyrx_get_queue_depth(queue), 4);
    assert.equal(wasmExports.hyrx_publish_to_queue_with_envelope(
      route, payload, 3, queue, 0x3333333333333333n, 0, 0,
      oversizedContentProperties, 1024 * 1024 + 1
    ), 0);
    assert.equal(wasmExports.hyrx_last_error(), 10);
    assert.equal(wasmExports.hyrx_get_queue_depth(queue), 4,
      'oversized content properties partially published a message');

    for (const [routing, payloadPointer, payloadLength, exchangePointer] of [
      [0, payload, 3, exchange],
      [route, 0, 3, exchange],
      [route, payload, 3, 0]
    ]) {
      assert.equal(wasmExports.hyrx_publish(routing, payloadPointer, payloadLength, exchangePointer), 0);
      assert.equal(wasmExports.hyrx_last_error(), 2);
      assert.equal(wasmExports.hyrx_get_queue_depth(queue), 4,
        'invalid exchange publish changed destination depth');
    }
    for (const [routing, payloadPointer, payloadLength, queuePointer] of [
      [0, payload, 3, queue],
      [route, 0, 3, queue],
      [route, payload, 3, 0]
    ]) {
      assert.equal(wasmExports.hyrx_publish_to_queue(routing, payloadPointer, payloadLength, queuePointer), 0);
      assert.equal(wasmExports.hyrx_last_error(), 2);
      assert.equal(wasmExports.hyrx_get_queue_depth(queue), 4,
        'invalid direct publish changed destination depth');
    }
    assert.equal(wasmExports.hyrx_publish(route, payload, 0x01000001, exchange), 0);
    assert.equal(wasmExports.hyrx_last_error(), 10); // LIMIT_EXCEEDED
    assert.equal(wasmExports.hyrx_get_queue_depth(queue), 4);

    // The ABI accepts the exact 16-header boundary and rejects header 17
    // without partially publishing or changing destination depth.
    assert.equal(wasmExports.hyrx_publish_to_queue_with_metadata(
      route, payload, 3, queue, 0xffffffffffffffffn, maximumHeaders, maximumHeaderBytes.byteLength
    ), 1);
    assert.equal(wasmExports.hyrx_get_queue_depth(queue), 5);
    assert.equal(wasmExports.hyrx_publish_to_queue_with_metadata(
      route, payload, 3, queue, 0x1111111111111111n, excessiveHeaders, excessiveHeaderBytes.byteLength
    ), 0);
    assert.equal(wasmExports.hyrx_last_error(), 2);
    assert.equal(wasmExports.hyrx_get_queue_depth(queue), 5,
      'over-limit header count partially published a message');
  } finally {
    wasmExports.hyrx_free(payload);
    wasmExports.hyrx_free(headers);
    wasmExports.hyrx_free(contentProperties);
    wasmExports.hyrx_free(oversizedContentProperties);
    wasmExports.hyrx_free(maximumHeaders);
    wasmExports.hyrx_free(excessiveHeaders);
  }
});
const publishConsumer = engine.consume('abi-publish-queue', 1);
assert.ok(publishConsumer > 0);
const publishExpectations = [
  { messageId: 0n, headers: 0, properties: false },
  { messageId: 0x123456789abcdef0n, headers: 1, properties: true },
  { messageId: 0n, headers: 0, properties: false },
  { messageId: 0xfedcba9876543210n, headers: 1, properties: true },
  { messageId: 0xffffffffffffffffn, headers: 16, properties: false }
];
for (const expected of publishExpectations) {
  const tag = engine.nextMessage(publishConsumer);
  assert.ok(tag > 0);
  assert.deepEqual(Array.from(engine.readPayload(publishConsumer, tag)), [0x41, 0x42, 0x43]);
  const metadata = engine.readMetadata(publishConsumer, tag);
  assert.equal(metadata.messageId, expected.messageId);
  assert.equal(metadata.headers.size, expected.headers);
  assert.equal(metadata.contentProperties.length > 0, expected.properties);
  if (expected.properties) {
    const decoded = decodeBasicContentHeader(metadata.contentProperties);
    assert.equal(decoded.bodySize, 3n);
    assert.equal(decoded.properties.contentType, 'application/octet-stream');
    assert.equal(decoded.properties.priority, 7);
  }
  if (expected.headers === 16) {
    for (let index = 0; index < 16; index++) {
      assert.equal(metadata.headers.get(`key-${index}`), `value-${index}`);
    }
  }
  assert.equal(engine.acknowledge(publishConsumer, tag), 1);
}
assert.equal(engine.unregisterConsumer(publishConsumer), 1);

const malformedHeaders = rawBytes(new Uint8Array([0x6b, 0x00, 0x76])); // missing value terminator
assert.equal(wasmExports.hyrx_declare_queue(rawQueue), 1);
assert.equal(wasmExports.hyrx_publish_to_queue_with_metadata(
  rawRouting, rawPayload, 2, rawQueue, 77n, malformedHeaders, 3
), 0);
assert.equal(engine.getLastError().name, 'INVALID_ARGUMENT');
assert.equal(wasmExports.hyrx_get_queue_depth(rawQueue), 0,
  'malformed metadata partially published a message');
assert.equal(wasmExports.hyrx_publish_to_queue_with_metadata(
  rawRouting, 0, 2, rawQueue, 78n, 0, 0
), 0);
assert.equal(engine.getLastError().name, 'INVALID_ARGUMENT');
assert.equal(wasmExports.hyrx_get_queue_depth(rawQueue), 0,
  'null non-empty payload was accepted');
for (const ptr of [rawQueue, rawRouting, rawPayload, malformedHeaders]) wasmExports.hyrx_free(ptr);

// ABI-03: consumer registration and delivery inspection/settlement boundaries.
assert.equal(wasmExports.hyrx_consume(0), 0n);
assert.equal(wasmExports.hyrx_last_error(), 2);
withRawStrings(['abi-consumer-missing'], missing => {
  assert.equal(wasmExports.hyrx_consume(missing), 0n);
  assert.equal(wasmExports.hyrx_last_error(), 3);
  assert.equal(wasmExports.hyrx_consume_with_prefetch(missing, 0), 0n);
  assert.equal(wasmExports.hyrx_last_error(), 2);
});
withRawStrings(['abi-boundary'], queue => {
  const maximumPrefetchConsumer = wasmExports.hyrx_consume_with_prefetch(queue, 65536);
  assert.ok(maximumPrefetchConsumer > 0n, 'maximum legal raw prefetch must be accepted');
  assert.equal(wasmExports.hyrx_unregister_consumer(maximumPrefetchConsumer), 1);
  assert.equal(wasmExports.hyrx_last_error(), 0);
  assert.equal(wasmExports.hyrx_consume_with_prefetch(queue, 0), 0n);
  assert.equal(wasmExports.hyrx_last_error(), 2);
  assert.equal(wasmExports.hyrx_consume_with_prefetch(queue, 65537), 0n);
  assert.equal(wasmExports.hyrx_last_error(), 10);
});
assert.equal(wasmExports.hyrx_next_message(0n), 0n);
assert.equal(wasmExports.hyrx_last_error(), 3);

const abiConsumer = engine.consume('abi-boundary', 1);
assert.ok(abiConsumer > 0);
assert.equal(engine.publishToQueue('abi-boundary.key', new Uint8Array([0x42, 0x43]),
  'abi-boundary', { messageId: 79n, headers: { 'content-type': 'application/octet-stream' },
    contentProperties: encodeBasicContentHeader({ contentType: 'application/octet-stream', priority: 5 }, 2n) }), 1);
const abiTag = engine.nextMessage(abiConsumer);
assert.ok(abiTag > 0);
assert.equal(wasmExports.hyrx_payload_size(BigInt(abiConsumer), BigInt(abiTag)), 2);
const payloadSizeOutput = wasmExports.hyrx_alloc(4);
assert.ok(payloadSizeOutput > 0);
const borrowedPayloadPointer = wasmExports.hyrx_payload_ptr(BigInt(abiConsumer), BigInt(abiTag), payloadSizeOutput);
assert.ok(borrowedPayloadPointer > 0);
assert.equal(new DataView(wasmExports.memory.buffer).getUint32(payloadSizeOutput, true), 2);
assert.deepEqual([...new Uint8Array(wasmExports.memory.buffer, borrowedPayloadPointer, 2)], [0x42, 0x43]);
wasmExports.hyrx_free(payloadSizeOutput);
assert.equal(wasmExports.hyrx_payload_ptr(BigInt(abiConsumer), BigInt(abiTag), 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2, 'NULL out_size must be rejected');
assert.equal(wasmExports.hyrx_read_payload(BigInt(abiConsumer), BigInt(abiTag), 0, 2), 0);
assert.equal(wasmExports.hyrx_last_error(), 2); // NULL output with a valid non-empty delivery
assert.equal(wasmExports.hyrx_delivery_message_id(BigInt(abiConsumer), BigInt(abiTag)), 79n);
assert.equal(wasmExports.hyrx_delivery_count(BigInt(abiConsumer), BigInt(abiTag)), 1);
const abiPropertySize = wasmExports.hyrx_delivery_content_properties_size(BigInt(abiConsumer), BigInt(abiTag));
assert.ok(abiPropertySize > 0);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(
  BigInt(abiConsumer), BigInt(abiTag), 0, abiPropertySize), abiPropertySize);
assert.equal(wasmExports.hyrx_last_error(), 2);
const tooSmallProperties = wasmExports.hyrx_alloc(abiPropertySize);
assert.ok(tooSmallProperties > 0);
new Uint8Array(wasmExports.memory.buffer, tooSmallProperties, abiPropertySize).fill(0xa5);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(
  BigInt(abiConsumer), BigInt(abiTag), tooSmallProperties, abiPropertySize - 1), abiPropertySize);
assert.equal(wasmExports.hyrx_last_error(), 13);
assert.ok(new Uint8Array(wasmExports.memory.buffer, tooSmallProperties, abiPropertySize)
  .every(byte => byte === 0xa5), 'short content-property buffer must not be partially written');
wasmExports.hyrx_free(tooSmallProperties);
const abiPropertyPointer = wasmExports.hyrx_alloc(abiPropertySize);
assert.ok(abiPropertyPointer > 0);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(
  BigInt(abiConsumer), BigInt(abiTag), abiPropertyPointer, abiPropertySize), abiPropertySize);
const abiPropertyBytes = new Uint8Array(wasmExports.memory.buffer.slice(
  abiPropertyPointer, abiPropertyPointer + abiPropertySize));
const abiDecodedProperties = decodeBasicContentHeader(abiPropertyBytes);
assert.equal(abiDecodedProperties.bodySize, 2n);
assert.equal(abiDecodedProperties.properties.contentType, 'application/octet-stream');
assert.equal(abiDecodedProperties.properties.priority, 5);
assert.equal(engine.readMetadata(abiConsumer, abiTag).contentProperties.length, abiPropertySize);
assert.equal(engine.publishToQueue('purge-one', new Uint8Array([1]), 'abi-boundary'), 1);
assert.equal(engine.publishToQueue('purge-two', new Uint8Array([2]), 'abi-boundary'), 1);
assert.equal(engine.purgeQueue('abi-boundary'), 2);
assert.equal(engine.getQueueDepth('abi-boundary'), 0);
assert.deepEqual([...engine.readPayload(abiConsumer, abiTag)], [0x42, 0x43], 'queue purge must preserve in-flight delivery payload');
assert.throws(() => engine.purgeQueue('missing-purge-queue'), /does not exist/);
assert.equal(wasmExports.hyrx_last_error(), 3);
wasmExports.hyrx_free(abiPropertyPointer);

// Invalid delivery identifiers must return each accessor's documented
// sentinel and set INVALID_DELIVERY without disturbing the live delivery.
assert.equal(wasmExports.hyrx_payload_size(BigInt(abiConsumer), 0n), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
const invalidPayloadSizeOutput = wasmExports.hyrx_alloc(4);
assert.ok(invalidPayloadSizeOutput > 0);
assert.equal(wasmExports.hyrx_payload_ptr(BigInt(abiConsumer), 0n, invalidPayloadSizeOutput), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
wasmExports.hyrx_free(invalidPayloadSizeOutput);
assert.equal(wasmExports.hyrx_delivery_message_id(BigInt(abiConsumer), 0n), 0n);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_count(BigInt(abiConsumer), 0n), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_headers_size(BigInt(abiConsumer), 0n), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_content_properties_size(BigInt(abiConsumer), 0n), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(BigInt(abiConsumer), 0n, 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_read_payload(BigInt(abiConsumer), 0n, 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(abiConsumer), 0n, 0, 0), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);

// A valid tag paired with an unknown consumer is also an invalid delivery;
// neither payload nor metadata inspection may leak the owned message.
assert.equal(wasmExports.hyrx_payload_size(0xffffffffffffffffn, BigInt(abiTag)), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
const unknownPayloadSizeOutput = wasmExports.hyrx_alloc(4);
assert.ok(unknownPayloadSizeOutput > 0);
assert.equal(wasmExports.hyrx_payload_ptr(0xffffffffffffffffn, BigInt(abiTag), unknownPayloadSizeOutput), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
wasmExports.hyrx_free(unknownPayloadSizeOutput);
assert.equal(wasmExports.hyrx_read_payload(0xffffffffffffffffn, BigInt(abiTag), 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_message_id(0xffffffffffffffffn, BigInt(abiTag)), 0n);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_count(0xffffffffffffffffn, BigInt(abiTag)), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_headers_size(0xffffffffffffffffn, BigInt(abiTag)), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_content_properties_size(0xffffffffffffffffn, BigInt(abiTag)), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(0xffffffffffffffffn, BigInt(abiTag), 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_read_delivery_headers(0xffffffffffffffffn, BigInt(abiTag), 0, 0), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
const tooSmallPayload = wasmExports.hyrx_alloc(1);
assert.ok(tooSmallPayload > 0);
new Uint8Array(wasmExports.memory.buffer, tooSmallPayload, 1)[0] = 0xa5;
assert.equal(wasmExports.hyrx_read_payload(BigInt(abiConsumer), BigInt(abiTag), tooSmallPayload, 1), 0);
assert.equal(engine.getLastError().name, 'BUFFER_TOO_SMALL');
assert.equal(new Uint8Array(wasmExports.memory.buffer, tooSmallPayload, 1)[0], 0xa5,
  'undersized payload read wrote partial output');
assert.deepEqual(Array.from(engine.readPayload(abiConsumer, abiTag)), [0x42, 0x43],
  'undersized payload read consumed or corrupted the delivery');
const exactPayloadBuffer = wasmExports.hyrx_alloc(10);
assert.ok(exactPayloadBuffer > 0);
new Uint8Array(wasmExports.memory.buffer, exactPayloadBuffer, 10).fill(0xa5);
assert.equal(wasmExports.hyrx_read_payload(BigInt(abiConsumer), BigInt(abiTag), exactPayloadBuffer, 2), 2);
assert.deepEqual(Array.from(new Uint8Array(wasmExports.memory.buffer, exactPayloadBuffer, 2)), [0x42, 0x43]);
assert.ok(new Uint8Array(wasmExports.memory.buffer, exactPayloadBuffer + 2, 8)
  .every(byte => byte === 0xa5), 'exact payload read wrote beyond the payload length');
new Uint8Array(wasmExports.memory.buffer, exactPayloadBuffer, 10).fill(0xa5);
assert.equal(wasmExports.hyrx_read_payload(BigInt(abiConsumer), BigInt(abiTag), exactPayloadBuffer, 10), 2);
assert.deepEqual(Array.from(new Uint8Array(wasmExports.memory.buffer, exactPayloadBuffer, 2)), [0x42, 0x43]);
assert.ok(new Uint8Array(wasmExports.memory.buffer, exactPayloadBuffer + 2, 8)
  .every(byte => byte === 0xa5), 'oversized payload buffer was written beyond the payload length');
wasmExports.hyrx_free(exactPayloadBuffer);
const headerBytesRequired = wasmExports.hyrx_delivery_headers_size(BigInt(abiConsumer), BigInt(abiTag));
assert.ok(headerBytesRequired > 0);
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(abiConsumer), BigInt(abiTag), 0, headerBytesRequired), headerBytesRequired);
assert.equal(wasmExports.hyrx_last_error(), 13); // NULL output with non-empty headers
assert.ok(headerBytesRequired > 1);
const exactHeaderBuffer = wasmExports.hyrx_alloc(headerBytesRequired + 8);
assert.ok(exactHeaderBuffer > 0);
new Uint8Array(wasmExports.memory.buffer, exactHeaderBuffer, headerBytesRequired + 8).fill(0xa5);
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(abiConsumer), BigInt(abiTag),
  exactHeaderBuffer, headerBytesRequired), headerBytesRequired);
assert.equal(engine.getLastError().name, 'NONE');
assert.equal(Buffer.from(wasmExports.memory.buffer, exactHeaderBuffer, headerBytesRequired).toString('utf8'),
  'content-type\0application/octet-stream\0');
assert.ok(new Uint8Array(wasmExports.memory.buffer, exactHeaderBuffer + headerBytesRequired, 8)
  .every(byte => byte === 0xa5), 'exact header read wrote beyond the required length');
new Uint8Array(wasmExports.memory.buffer, exactHeaderBuffer, headerBytesRequired + 8).fill(0xa5);
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(abiConsumer), BigInt(abiTag),
  exactHeaderBuffer, headerBytesRequired + 8), headerBytesRequired);
assert.ok(new Uint8Array(wasmExports.memory.buffer, exactHeaderBuffer + headerBytesRequired, 8)
  .every(byte => byte === 0xa5), 'oversized header buffer was written beyond the required length');
wasmExports.hyrx_free(exactHeaderBuffer);
new Uint8Array(wasmExports.memory.buffer, tooSmallPayload, 1)[0] = 0xa5;
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(abiConsumer), BigInt(abiTag), tooSmallPayload, 1),
  headerBytesRequired);
assert.equal(engine.getLastError().name, 'BUFFER_TOO_SMALL');
assert.equal(new Uint8Array(wasmExports.memory.buffer, tooSmallPayload, 1)[0], 0xa5,
  'undersized header read wrote partial output');
assert.equal(engine.readMetadata(abiConsumer, abiTag).headers.get('content-type'),
  'application/octet-stream', 'undersized header read corrupted metadata');
wasmExports.hyrx_free(tooSmallPayload);
assert.equal(wasmExports.hyrx_next_message(BigInt(abiConsumer)), 0n);
assert.equal(wasmExports.hyrx_last_error(), 12); // PREFETCH_LIMIT while delivery is outstanding
assert.equal(engine.acknowledge(abiConsumer, abiTag), 1);
assert.equal(wasmExports.hyrx_payload_size(BigInt(abiConsumer), BigInt(abiTag)), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_message_id(BigInt(abiConsumer), BigInt(abiTag)), 0n);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_count(BigInt(abiConsumer), BigInt(abiTag)), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_delivery_headers_size(BigInt(abiConsumer), BigInt(abiTag)), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(abiConsumer), BigInt(abiTag), 0, 0), -1);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_next_message(BigInt(abiConsumer)), 0n);
assert.equal(wasmExports.hyrx_last_error(), 11); // NO_MESSAGE after settlement
assert.equal(wasmExports.hyrx_acknowledge(BigInt(abiConsumer), BigInt(abiTag)), 0);
assert.equal(engine.getLastError().name, 'INVALID_DELIVERY');
assert.equal(wasmExports.hyrx_reject(BigInt(abiConsumer), BigInt(abiTag)), 0);
assert.equal(engine.getLastError().name, 'INVALID_DELIVERY');
assert.equal(engine.unregisterConsumer(abiConsumer), 1);
assert.equal(wasmExports.hyrx_unregister_consumer(BigInt(abiConsumer)), 0);
assert.equal(engine.getLastError().name, 'NOT_FOUND');

// ABI-04: statistics and list APIs — independent null-pointer and buffer-capacity cases.
const statSizes = [8, 8, 8, 8, 4, 4];
const statPointers = statSizes.map(size => wasmExports.hyrx_alloc(size));
assert.ok(statPointers.every(pointer => pointer > 0));
for (let i = 0; i < statPointers.length; i++) {
  new Uint8Array(wasmExports.memory.buffer, statPointers[i], statSizes[i]).fill(0xa5);
}
for (let i = 0; i < statPointers.length; i++) {
  const args = [...statPointers];
  args[i] = 0;
  wasmExports.hyrx_stats(...args);
  assert.equal(wasmExports.hyrx_last_error(), 2);
  for (let j = 0; j < statPointers.length; j++) {
    assert.ok(new Uint8Array(wasmExports.memory.buffer, statPointers[j], statSizes[j])
      .every(byte => byte === 0xa5), `stats wrote output when pointer ${i} was NULL`);
  }
}
wasmExports.hyrx_stats(...statPointers);
assert.equal(wasmExports.hyrx_last_error(), 0);
const facadeStats = engine.stats();
const statsView = new DataView(wasmExports.memory.buffer);
assert.equal(statsView.getBigUint64(statPointers[0], true), BigInt(facadeStats.published));
assert.equal(statsView.getBigUint64(statPointers[1], true), BigInt(facadeStats.delivered));
assert.equal(statsView.getBigUint64(statPointers[2], true), BigInt(facadeStats.acknowledged));
assert.equal(statsView.getBigUint64(statPointers[3], true), BigInt(facadeStats.rejected));
assert.equal(statsView.getUint32(statPointers[4], true), facadeStats.queues);
assert.equal(statsView.getUint32(statPointers[5], true), facadeStats.consumers);
for (let i = 0; i < statPointers.length; i++) wasmExports.hyrx_free(statPointers[i]);

const requiredQueueListBytes = wasmExports.hyrx_list_queues(0, 0);
assert.ok(requiredQueueListBytes > 1);
assert.equal(wasmExports.hyrx_last_error(), 13);
const shortQueueList = wasmExports.hyrx_alloc(requiredQueueListBytes - 1);
assert.ok(shortQueueList > 0);
new Uint8Array(wasmExports.memory.buffer, shortQueueList, requiredQueueListBytes - 1).fill(0xa5);
assert.equal(wasmExports.hyrx_list_queues(shortQueueList, requiredQueueListBytes - 1), requiredQueueListBytes);
assert.equal(wasmExports.hyrx_last_error(), 13);
assert.ok(new Uint8Array(wasmExports.memory.buffer, shortQueueList, requiredQueueListBytes - 1)
  .every(byte => byte === 0xa5), 'short queue-list buffer was partially written');
wasmExports.hyrx_free(shortQueueList);
const queueListBuffer = wasmExports.hyrx_alloc(requiredQueueListBytes);
assert.ok(queueListBuffer > 0);
assert.equal(wasmExports.hyrx_list_queues(queueListBuffer, requiredQueueListBytes), requiredQueueListBytes - 1);
assert.equal(wasmExports.hyrx_last_error(), 0);
const queueListBytes = new Uint8Array(wasmExports.memory.buffer, queueListBuffer, requiredQueueListBytes);
assert.equal(queueListBytes[requiredQueueListBytes - 1], 0);
const queueNames = Buffer.from(queueListBytes).toString('utf8').split(String.fromCharCode(0)).filter(Boolean);
assert.ok(queueNames.includes('abi-boundary'));
assert.ok(queueNames.includes('abi-publish-queue'));
wasmExports.hyrx_free(queueListBuffer);

const requiredExchangeListBytes = wasmExports.hyrx_list_exchanges(0, 0);
assert.ok(requiredExchangeListBytes > 1);
assert.equal(wasmExports.hyrx_last_error(), 13);
const shortExchangeList = wasmExports.hyrx_alloc(requiredExchangeListBytes - 1);
assert.ok(shortExchangeList > 0);
new Uint8Array(wasmExports.memory.buffer, shortExchangeList, requiredExchangeListBytes - 1).fill(0xa5);
assert.equal(wasmExports.hyrx_list_exchanges(shortExchangeList, requiredExchangeListBytes - 1),
  requiredExchangeListBytes);
assert.equal(wasmExports.hyrx_last_error(), 13);
assert.ok(new Uint8Array(wasmExports.memory.buffer, shortExchangeList, requiredExchangeListBytes - 1)
  .every(byte => byte === 0xa5), 'short exchange-list buffer was partially written');
wasmExports.hyrx_free(shortExchangeList);
const exchangeListBuffer = wasmExports.hyrx_alloc(requiredExchangeListBytes);
assert.ok(exchangeListBuffer > 0);
assert.equal(wasmExports.hyrx_list_exchanges(exchangeListBuffer, requiredExchangeListBytes),
  requiredExchangeListBytes - 1);
assert.equal(wasmExports.hyrx_last_error(), 0);
const exchangeListBytes = new Uint8Array(wasmExports.memory.buffer, exchangeListBuffer, requiredExchangeListBytes);
assert.equal(exchangeListBytes[0], 0, 'raw exchange list must retain the unnamed default exchange entry');
assert.equal(exchangeListBytes[requiredExchangeListBytes - 1], 0);
const exchangeNames = Buffer.from(exchangeListBytes).toString('utf8').split(String.fromCharCode(0)).filter(Boolean);
assert.ok(exchangeNames.includes('amq.direct'));
assert.ok(exchangeNames.includes('abi-publish-direct'));
wasmExports.hyrx_free(exchangeListBuffer);

// ABI-05: raw pointer-position and invalid-identity partitions not covered
// by the facade's validated-input path. Every rejection must preserve state.
assert.equal(wasmExports.hyrx_delete_queue(0), -1);
assert.equal(wasmExports.hyrx_last_error(), 2);
assert.equal(wasmExports.hyrx_delete_exchange(0), -1);
assert.equal(wasmExports.hyrx_last_error(), 2);
assert.equal(wasmExports.hyrx_get_queue_depth(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2);
assert.equal(wasmExports.hyrx_has_exchange(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 2);
assert.equal(wasmExports.hyrx_consume_with_prefetch(0, 1), 0n);
assert.equal(wasmExports.hyrx_last_error(), 2);
assert.equal(wasmExports.hyrx_unregister_consumer(0n), 0);
assert.equal(wasmExports.hyrx_last_error(), 3);
assert.equal(wasmExports.hyrx_acknowledge(0n, 1n), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);
assert.equal(wasmExports.hyrx_reject(0n, 1n), 0);
assert.equal(wasmExports.hyrx_discard(0n, 1n), 0);
assert.equal(wasmExports.hyrx_last_error(), 8);

withRawStrings(['abi-boundary', 'abi-publish-direct', 'abi.pointer.route'], (queue, exchange, route) => {
  for (const [args, call] of [
    [[0, exchange, route], wasmExports.hyrx_bind_queue],
    [[queue, 0, route], wasmExports.hyrx_bind_queue],
    [[queue, exchange, 0], wasmExports.hyrx_bind_queue],
    [[0, exchange, route], wasmExports.hyrx_unbind_queue],
    [[queue, 0, route], wasmExports.hyrx_unbind_queue],
    [[queue, exchange, 0], wasmExports.hyrx_unbind_queue]
  ]) {
    assert.equal(call(...args), 0);
    assert.equal(wasmExports.hyrx_last_error(), 2);
  }

  const payload = rawBytes(new Uint8Array([0x51, 0x52]));
  try {
    const before = wasmExports.hyrx_get_queue_depth(queue);
    const invalidPublishCalls = [
      () => wasmExports.hyrx_publish_with_metadata(0, payload, 2, exchange, 1n, 0, 0),
      () => wasmExports.hyrx_publish_with_metadata(route, 0, 2, exchange, 1n, 0, 0),
      () => wasmExports.hyrx_publish_with_metadata(route, payload, 2, 0, 1n, 0, 0),
      () => wasmExports.hyrx_publish_with_metadata(route, payload, 2, exchange, 1n, 0, 1),
      () => wasmExports.hyrx_publish_to_queue_with_metadata(0, payload, 2, queue, 1n, 0, 0),
      () => wasmExports.hyrx_publish_to_queue_with_metadata(route, 0, 2, queue, 1n, 0, 0),
      () => wasmExports.hyrx_publish_to_queue_with_metadata(route, payload, 2, 0, 1n, 0, 0),
      () => wasmExports.hyrx_publish_to_queue_with_metadata(route, payload, 2, queue, 1n, 0, 1),
      () => wasmExports.hyrx_publish_with_envelope(0, payload, 2, exchange, 1n, 0, 0, 0, 0),
      () => wasmExports.hyrx_publish_with_envelope(route, payload, 2, exchange, 1n, 0, 0, 0, 1),
      () => wasmExports.hyrx_publish_to_queue_with_envelope(0, payload, 2, queue, 1n, 0, 0, 0, 0),
      () => wasmExports.hyrx_publish_to_queue_with_envelope(route, payload, 2, queue, 1n, 0, 0, 0, 1)
    ];
    for (const call of invalidPublishCalls) {
      const result = call();
      assert.equal(result, 0);
      assert.equal(wasmExports.hyrx_last_error(), 2);
      assert.equal(wasmExports.hyrx_get_queue_depth(queue), before,
        'invalid metadata publish changed queue depth');
    }
  } finally {
    wasmExports.hyrx_free(payload);
  }
});

// Bounded exhaustive delivery-state exploration. Enumerate every action trace
// up to depth four for one queue (capacity two), one prefetch-one consumer and
// the six state-changing operations: publish, consume, next, ACK, reject, cancel.
const modelActions = ['P', 'C', 'N', 'A', 'R', 'X'];
const modelTraces = [[]];
const extendModelTraces = (prefix, remaining) => {
  if (remaining === 0) return;
  for (const action of modelActions) {
    const trace = [...prefix, action];
    modelTraces.push(trace);
    extendModelTraces(trace, remaining - 1);
  }
};
extendModelTraces([], 4);
assert.equal(modelTraces.length, 1555);
const modelEngine = new HyrxEngine();
assert.equal(await modelEngine.init(2, 'hyrx-wasm-bounded-model'), true);
const modelExports = modelEngine._exports();
for (let traceIndex = 0; traceIndex < modelTraces.length; traceIndex++) {
  if (traceIndex > 0) {
    modelExports.hyrx_shutdown();
    assert.equal(modelExports.hyrx_init(2), 1);
  }
  assert.equal(modelEngine.declareQueue('model'), 1);
  const model = {
    ready: [],
    inFlight: null,
    consumerId: 0,
    nextMessageId: 1,
    published: 0,
    delivered: 0,
    acknowledged: 0,
    rejected: 0
  };
  for (const action of modelTraces[traceIndex]) {
    if (action === 'P') {
      const occupied = model.ready.length + (model.inFlight ? 1 : 0);
      const message = { id: model.nextMessageId, deliveryCount: 0 };
      const result = modelEngine.publishToQueue('model.route', Uint8Array.of(message.id),
        'model', { messageId: BigInt(message.id) });
      if (occupied < 2) {
        assert.equal(result, 1);
        model.ready.push(message);
        model.nextMessageId++;
        model.published++;
      } else {
        assert.equal(result, 0);
        assert.equal(modelEngine.getLastError().name, 'CAPACITY_EXCEEDED');
      }
    } else if (action === 'C') {
      if (model.consumerId === 0) {
        model.consumerId = modelEngine.consume('model', 1);
        assert.ok(model.consumerId > 0);
      }
    } else if (action === 'N') {
      if (model.consumerId !== 0) {
        const tag = modelEngine.nextMessage(model.consumerId);
        if (model.inFlight) {
          assert.equal(tag, 0);
          assert.equal(modelEngine.getLastError().name, 'PREFETCH_LIMIT');
        } else if (model.ready.length > 0) {
          const message = model.ready.shift();
          assert.ok(tag > 0);
          message.deliveryCount++;
          model.inFlight = { message, tag };
          model.delivered++;
          assert.deepEqual(Array.from(modelEngine.readPayload(model.consumerId, tag)), [message.id]);
          const metadata = modelEngine.readMetadata(model.consumerId, tag);
          assert.equal(metadata.messageId, BigInt(message.id));
          assert.equal(metadata.deliveryCount, message.deliveryCount);
        } else {
          assert.equal(tag, 0);
          assert.equal(modelEngine.getLastError().name, 'NO_MESSAGE');
        }
      }
    } else if (action === 'A') {
      if (model.consumerId !== 0) {
        if (model.inFlight) {
          assert.equal(modelEngine.acknowledge(model.consumerId, model.inFlight.tag), 1);
          model.inFlight = null;
          model.acknowledged++;
        } else {
          assert.equal(modelEngine.acknowledge(model.consumerId, 0), 0);
          assert.equal(modelEngine.getLastError().name, 'INVALID_DELIVERY');
        }
      }
    } else if (action === 'R') {
      if (model.consumerId !== 0) {
        if (model.inFlight) {
          assert.equal(modelEngine.reject(model.consumerId, model.inFlight.tag), 1);
          model.ready.push(model.inFlight.message);
          model.inFlight = null;
          model.rejected++;
        } else {
          assert.equal(modelEngine.reject(model.consumerId, 0), 0);
          assert.equal(modelEngine.getLastError().name, 'INVALID_DELIVERY');
        }
      }
    } else if (action === 'X') {
      if (model.consumerId !== 0) {
        assert.equal(modelEngine.unregisterConsumer(model.consumerId), 1);
        if (model.inFlight) model.ready.push(model.inFlight.message);
        model.inFlight = null;
        model.consumerId = 0;
      }
    }

    const actualStats = modelEngine.stats();
    assert.equal(actualStats.published, model.published, `published mismatch after ${action} in ${modelTraces[traceIndex].join('')}`);
    assert.equal(actualStats.delivered, model.delivered, `delivered mismatch after ${action} in ${modelTraces[traceIndex].join('')}`);
    assert.equal(actualStats.acknowledged, model.acknowledged, `ACK mismatch after ${action} in ${modelTraces[traceIndex].join('')}`);
    assert.equal(actualStats.rejected, model.rejected, `reject mismatch after ${action} in ${modelTraces[traceIndex].join('')}`);
    assert.equal(actualStats.queues, 1);
    assert.equal(actualStats.consumers, model.consumerId === 0 ? 0 : 1);
    assert.equal(modelEngine.getQueueDepth('model'), model.ready.length);
  }
}
modelEngine.shutdown();

// FSM-02: two-consumer bounded exhaustive exploration. Each consumer has
// prefetch one; the shared queue has capacity two. The action alphabet includes
// registration, delivery, both settlement operations and cancellation for each
// consumer. Every trace is replayed from a fresh engine state.
const multiActions = ['P', 'C1', 'C2', 'N1', 'N2', 'A1', 'A2', 'R1', 'R2', 'X1', 'X2'];
const multiTraces = [[]];
const extendMultiTraces = (prefix, remaining) => {
  if (remaining === 0) return;
  for (const action of multiActions) {
    const trace = [...prefix, action];
    multiTraces.push(trace);
    extendMultiTraces(trace, remaining - 1);
  }
};
extendMultiTraces([], 4);
assert.equal(multiTraces.length, 16105);
const multiEngine = new HyrxEngine();
assert.equal(await multiEngine.init(2, 'hyrx-wasm-two-consumer-model'), true);
const multiExports = multiEngine._exports();
for (let traceIndex = 0; traceIndex < multiTraces.length; traceIndex++) {
  if (traceIndex > 0) {
    multiExports.hyrx_shutdown();
    assert.equal(multiExports.hyrx_init(2), 1);
  }
  assert.equal(multiEngine.declareQueue('multi-model'), 1);
  const model = {
    ready: [],
    consumers: [null, null],
    nextMessageId: 1,
    nextDeliveryTag: 1,
    published: 0,
    delivered: 0,
    acknowledged: 0,
    rejected: 0
  };
  const trace = multiTraces[traceIndex];
  for (const action of trace) {
    if (action === 'P') {
      const occupied = model.ready.length + model.consumers.filter(consumer => consumer?.inFlight).length;
      const message = { id: model.nextMessageId, deliveryCount: 0 };
      const result = multiEngine.publishToQueue('multi.route', Uint8Array.of(message.id),
        'multi-model', { messageId: BigInt(message.id) });
      if (occupied < 2) {
        assert.equal(result, 1);
        model.ready.push(message);
        model.nextMessageId++;
        model.published++;
      } else {
        assert.equal(result, 0);
        assert.equal(multiEngine.getLastError().name, 'CAPACITY_EXCEEDED');
      }
    } else if (action === 'C1' || action === 'C2') {
      const index = action === 'C1' ? 0 : 1;
      if (!model.consumers[index]) {
        const id = multiEngine.consume('multi-model', 1);
        assert.ok(id > 0);
        model.consumers[index] = { id, inFlight: null };
      }
    } else if (action === 'N1' || action === 'N2') {
      const index = action === 'N1' ? 0 : 1;
      const consumer = model.consumers[index];
      if (consumer) {
        const tag = multiEngine.nextMessage(consumer.id);
        if (consumer.inFlight) {
          assert.equal(tag, 0);
          assert.equal(multiEngine.getLastError().name, 'PREFETCH_LIMIT');
        } else if (model.ready.length > 0) {
          const message = model.ready.shift();
          assert.equal(tag, model.nextDeliveryTag);
          model.nextDeliveryTag++;
          message.deliveryCount++;
          consumer.inFlight = { message, tag };
          model.delivered++;
          assert.deepEqual(Array.from(multiEngine.readPayload(consumer.id, tag)), [message.id]);
          const metadata = multiEngine.readMetadata(consumer.id, tag);
          assert.equal(metadata.messageId, BigInt(message.id));
          assert.equal(metadata.deliveryCount, message.deliveryCount);
        } else {
          assert.equal(tag, 0);
          assert.equal(multiEngine.getLastError().name, 'NO_MESSAGE');
        }
      }
    } else if (/^[AR][12]$/.test(action)) {
      const index = action.endsWith('1') ? 0 : 1;
      const consumer = model.consumers[index];
      const other = model.consumers[1 - index];
      if (consumer) {
        const reject = action[0] === 'R';
        if (consumer.inFlight) {
          const tag = consumer.inFlight.tag;
          assert.equal(reject
            ? multiEngine.reject(consumer.id, tag)
            : multiEngine.acknowledge(consumer.id, tag), 1);
          if (reject) {
            model.ready.push(consumer.inFlight.message);
            model.rejected++;
          } else {
            model.acknowledged++;
          }
          consumer.inFlight = null;
        } else {
          const foreignTag = other?.inFlight?.tag ?? 0;
          assert.equal(reject
            ? multiEngine.reject(consumer.id, foreignTag)
            : multiEngine.acknowledge(consumer.id, foreignTag), 0);
          assert.equal(multiEngine.getLastError().name, 'INVALID_DELIVERY');
        }
      }
    } else if (action === 'X1' || action === 'X2') {
      const index = action === 'X1' ? 0 : 1;
      const consumer = model.consumers[index];
      if (consumer) {
        assert.equal(multiEngine.unregisterConsumer(consumer.id), 1);
        if (consumer.inFlight) model.ready.push(consumer.inFlight.message);
        model.consumers[index] = null;
      }
    }

    const actualStats = multiEngine.stats();
    const activeConsumers = model.consumers.filter(Boolean);
    assert.equal(actualStats.published, model.published,
      `two-consumer published mismatch after ${action} in ${trace.join('')}`);
    assert.equal(actualStats.delivered, model.delivered,
      `two-consumer delivered mismatch after ${action} in ${trace.join('')}`);
    assert.equal(actualStats.acknowledged, model.acknowledged,
      `two-consumer ACK mismatch after ${action} in ${trace.join('')}`);
    assert.equal(actualStats.rejected, model.rejected,
      `two-consumer reject mismatch after ${action} in ${trace.join('')}`);
    assert.equal(actualStats.queues, 1);
    assert.equal(actualStats.consumers, activeConsumers.length);
    assert.equal(multiEngine.getQueueDepth('multi-model'), model.ready.length);
    for (let index = 0; index < 2; index++) {
      const consumer = model.consumers[index];
      const other = model.consumers[1 - index];
      if (consumer?.inFlight && other) {
        const foreignTag = consumer.inFlight.tag;
        assert.equal(multiEngine.acknowledge(other.id, foreignTag), 0,
          'consumer settled another consumer\'s delivery');
        assert.equal(multiEngine.getLastError().name, 'INVALID_DELIVERY');
      }
    }
  }
}
multiEngine.shutdown();

// FSM-03: bounded queue/exchange topology exploration. The finite domain has
// one queue, one direct exchange, one routing key and seven topology/routing
// actions. Enumerate every trace up to depth four (2,801 traces).
const topologyActions = ['Q', 'E', 'B', 'U', 'P', 'D', 'X'];
const topologyTraces = [[]];
const extendTopologyTraces = (prefix, remaining) => {
  if (remaining === 0) return;
  for (const action of topologyActions) {
    const trace = [...prefix, action];
    topologyTraces.push(trace);
    extendTopologyTraces(trace, remaining - 1);
  }
};
extendTopologyTraces([], 4);
assert.equal(topologyTraces.length, 2801);
const topologyEngine = new HyrxEngine();
assert.equal(await topologyEngine.init(2, 'hyrx-wasm-topology-model'), true);
const topologyExports = topologyEngine._exports();
for (let traceIndex = 0; traceIndex < topologyTraces.length; traceIndex++) {
  if (traceIndex > 0) {
    topologyExports.hyrx_shutdown();
    assert.equal(topologyExports.hyrx_init(2), 1);
  }
  const model = {
    queueExists: false,
    exchangeExists: false,
    bindingExists: false,
    depth: 0,
    published: 0
  };
  for (const action of topologyTraces[traceIndex]) {
    if (action === 'Q') {
      const result = topologyEngine.declareQueue('topology-queue');
      if (model.queueExists) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'ALREADY_EXISTS');
      } else {
        assert.equal(result, 1);
        model.queueExists = true;
        model.depth = 0;
      }
    } else if (action === 'E') {
      const result = topologyEngine.declareExchange('topology-direct', 'direct');
      if (model.exchangeExists) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'ALREADY_EXISTS');
      } else {
        assert.equal(result, 1);
        model.exchangeExists = true;
      }
    } else if (action === 'B') {
      const result = topologyEngine.bindQueue('topology-queue', 'topology-direct', 'topology.key');
      if (!model.queueExists || !model.exchangeExists) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'NOT_FOUND');
      } else if (model.bindingExists) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'ALREADY_EXISTS');
      } else {
        assert.equal(result, 1);
        model.bindingExists = true;
      }
    } else if (action === 'U') {
      const result = topologyEngine.unbindQueue('topology-queue', 'topology-direct', 'topology.key');
      if (model.exchangeExists && model.bindingExists) {
        assert.equal(result, 1);
        model.bindingExists = false;
      } else {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'NOT_FOUND');
      }
    } else if (action === 'P') {
      const payload = Uint8Array.of(model.published + 1);
      const result = topologyEngine.publish('topology.key', payload, 'topology-direct', {
        messageId: BigInt(model.published + 1)
      });
      if (!model.exchangeExists) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'NOT_FOUND');
      } else if (!model.bindingExists) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'UNROUTABLE');
      } else if (model.depth >= 2) {
        assert.equal(result, 0);
        assert.equal(topologyEngine.getLastError().name, 'CAPACITY_EXCEEDED');
      } else {
        assert.equal(result, 1);
        model.depth++;
        model.published++;
      }
    } else if (action === 'D') {
      const result = topologyEngine.deleteQueue('topology-queue');
      if (model.queueExists) {
        assert.equal(result, model.depth);
        model.queueExists = false;
        model.bindingExists = false;
        model.depth = 0;
      } else {
        assert.equal(result, -1);
        assert.equal(topologyEngine.getLastError().name, 'NOT_FOUND');
      }
    } else if (action === 'X') {
      const result = topologyEngine.deleteExchange('topology-direct');
      if (model.exchangeExists) {
        assert.equal(result, 0);
        model.exchangeExists = false;
        model.bindingExists = false;
      } else {
        assert.equal(result, -1);
        assert.equal(topologyEngine.getLastError().name, 'NOT_FOUND');
      }
    }

    assert.equal(topologyEngine.hasQueue('topology-queue'), model.queueExists ? 1 : 0);
    assert.equal(topologyEngine.hasExchange('topology-direct'), model.exchangeExists ? 1 : 0);
    assert.equal(topologyEngine.getQueueDepth('topology-queue'), model.queueExists ? model.depth : 0);
    assert.equal(topologyEngine.getLastError().name, model.queueExists ? 'NONE' : 'NOT_FOUND');
    const actualStats = topologyEngine.stats();
    assert.equal(actualStats.published, model.published);
    assert.equal(actualStats.queues, model.queueExists ? 1 : 0);
    assert.equal(actualStats.consumers, 0);
    assert.equal(actualStats.delivered, 0);
    assert.equal(actualStats.acknowledged, 0);
    assert.equal(actualStats.rejected, 0);
  }
}
topologyEngine.shutdown();

// FSM-03B: two-queue fan-out topology. Enumerate every depth-four trace over
// binding/unbinding for each queue, shared publication, independent queue
// deletion/redeclaration and exchange deletion/redeclaration.
const multiTopologyActions = ['B1', 'B2', 'U1', 'U2', 'P', 'D1', 'D2', 'Q1', 'Q2', 'DE', 'E'];
const multiTopologyTraces = [[]];
const extendMultiTopologyTraces = (prefix, remaining) => {
  if (remaining === 0) return;
  for (const action of multiTopologyActions) {
    const trace = [...prefix, action];
    multiTopologyTraces.push(trace);
    extendMultiTopologyTraces(trace, remaining - 1);
  }
};
extendMultiTopologyTraces([], 4);
assert.equal(multiTopologyTraces.length, 16105);
const multiTopologyEngine = new HyrxEngine();
assert.equal(await multiTopologyEngine.init(2, 'hyrx-wasm-two-queue-topology-model'), true);
for (let traceIndex = 0; traceIndex < multiTopologyTraces.length; traceIndex++) {
  if (traceIndex > 0) {
    multiTopologyEngine.shutdown();
    assert.equal(await multiTopologyEngine.init(2, 'hyrx-wasm-two-queue-topology-reset'), true);
  }
  assert.equal(multiTopologyEngine.declareQueue('fanout-a'), 1);
  assert.equal(multiTopologyEngine.declareQueue('fanout-b'), 1);
  assert.equal(multiTopologyEngine.declareExchange('fanout-direct', 'direct'), 1);
  const model = {
    queues: [
      { name: 'fanout-a', exists: true, messages: [], bound: false },
      { name: 'fanout-b', exists: true, messages: [], bound: false }
    ],
    exchangeExists: true,
    nextMessageId: 1,
    published: 0
  };
  const trace = multiTopologyTraces[traceIndex];
  for (const action of trace) {
    if (action === 'B1' || action === 'B2') {
      const index = action === 'B1' ? 0 : 1;
      const queue = model.queues[index];
      if (!queue.exists || !model.exchangeExists) {
        assert.equal(multiTopologyEngine.bindQueue(queue.name, 'fanout-direct', 'shared'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'NOT_FOUND');
      } else if (queue.bound) {
        assert.equal(multiTopologyEngine.bindQueue(queue.name, 'fanout-direct', 'shared'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'ALREADY_EXISTS');
      } else {
        assert.equal(multiTopologyEngine.bindQueue(queue.name, 'fanout-direct', 'shared'), 1);
        queue.bound = true;
      }
    } else if (action === 'U1' || action === 'U2') {
      const index = action === 'U1' ? 0 : 1;
      const queue = model.queues[index];
      if (model.exchangeExists && queue.bound) {
        assert.equal(multiTopologyEngine.unbindQueue(queue.name, 'fanout-direct', 'shared'), 1);
        queue.bound = false;
      } else {
        assert.equal(multiTopologyEngine.unbindQueue(queue.name, 'fanout-direct', 'shared'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'NOT_FOUND');
      }
    } else if (action === 'P') {
      const destinations = model.queues.filter(queue => queue.exists && queue.bound);
      if (!model.exchangeExists) {
        assert.equal(multiTopologyEngine.publish('shared', Uint8Array.of(model.nextMessageId), 'fanout-direct'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'NOT_FOUND');
      } else if (destinations.length === 0) {
        assert.equal(multiTopologyEngine.publish('shared', Uint8Array.of(model.nextMessageId), 'fanout-direct'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'UNROUTABLE');
      } else if (destinations.some(queue => queue.messages.length >= 2)) {
        assert.equal(multiTopologyEngine.publish('shared', Uint8Array.of(model.nextMessageId), 'fanout-direct'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'CAPACITY_EXCEEDED');
      } else {
        assert.equal(multiTopologyEngine.publish('shared', Uint8Array.of(model.nextMessageId), 'fanout-direct', {
          messageId: BigInt(model.nextMessageId)
        }), destinations.length);
        for (const queue of destinations) queue.messages.push(model.nextMessageId);
        model.nextMessageId++;
        model.published++;
      }
    } else if (action === 'D1' || action === 'D2') {
      const index = action === 'D1' ? 0 : 1;
      const queue = model.queues[index];
      if (queue.exists) {
        assert.equal(multiTopologyEngine.deleteQueue(queue.name), queue.messages.length);
        queue.exists = false;
        queue.messages = [];
        queue.bound = false;
      } else {
        assert.equal(multiTopologyEngine.deleteQueue(queue.name), -1);
        assert.equal(multiTopologyEngine.getLastError().name, 'NOT_FOUND');
      }
    } else if (action === 'Q1' || action === 'Q2') {
      const index = action === 'Q1' ? 0 : 1;
      const queue = model.queues[index];
      if (queue.exists) {
        assert.equal(multiTopologyEngine.declareQueue(queue.name), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'ALREADY_EXISTS');
      } else {
        assert.equal(multiTopologyEngine.declareQueue(queue.name), 1);
        queue.exists = true;
        queue.messages = [];
        queue.bound = false;
      }
    } else if (action === 'DE') {
      if (model.exchangeExists) {
        assert.equal(multiTopologyEngine.deleteExchange('fanout-direct'), 0);
        model.exchangeExists = false;
        for (const queue of model.queues) queue.bound = false;
      } else {
        assert.equal(multiTopologyEngine.deleteExchange('fanout-direct'), -1);
        assert.equal(multiTopologyEngine.getLastError().name, 'NOT_FOUND');
      }
    } else if (action === 'E') {
      if (model.exchangeExists) {
        assert.equal(multiTopologyEngine.declareExchange('fanout-direct', 'direct'), 0);
        assert.equal(multiTopologyEngine.getLastError().name, 'ALREADY_EXISTS');
      } else {
        assert.equal(multiTopologyEngine.declareExchange('fanout-direct', 'direct'), 1);
        model.exchangeExists = true;
      }
    }

    const actualStats = multiTopologyEngine.stats();
    assert.equal(actualStats.published, model.published,
      `two-queue topology published mismatch after ${action} in ${trace.join('')}`);
    assert.equal(actualStats.queues, model.queues.filter(queue => queue.exists).length);
    assert.equal(actualStats.consumers, 0);
    assert.equal(actualStats.delivered, 0);
    assert.equal(actualStats.acknowledged, 0);
    assert.equal(actualStats.rejected, 0);
    assert.equal(multiTopologyEngine.hasExchange('fanout-direct'), model.exchangeExists ? 1 : 0);
    const expectedNames = model.queues.filter(queue => queue.exists).map(queue => queue.name).sort();
    assert.deepEqual(multiTopologyEngine.listQueues().sort(), expectedNames);
    for (const queue of model.queues) {
      assert.equal(multiTopologyEngine.hasQueue(queue.name), queue.exists ? 1 : 0);
      if (queue.exists) {
        assert.equal(multiTopologyEngine.getQueueDepth(queue.name), queue.messages.length,
          `two-queue depth mismatch for ${queue.name} after ${action} in ${trace.join('')}`);
      }
    }
  }
}
multiTopologyEngine.shutdown();
wasmExports.hyrx_free(1);
wasmExports.hyrx_free(0);
const allocation = wasmExports.hyrx_alloc(96);
assert.ok(allocation > 0);
assert.equal(allocation % 8, 0);
wasmExports.hyrx_free(allocation);
wasmExports.hyrx_free(allocation);
wasmExports.hyrx_free(allocation + 8); // interior pointer
wasmExports.hyrx_free(0xffffffff);    // outside managed heap

// Invalid frees must be no-ops even when they point into a live allocation.
// A duplicate free must not corrupt the free list or prevent later reuse.
const invalidFreeGuard = wasmExports.hyrx_alloc(64);
assert.ok(invalidFreeGuard > 0);
new Uint8Array(wasmExports.memory.buffer, invalidFreeGuard, 64).fill(0x6d);
wasmExports.hyrx_free(invalidFreeGuard + 8);
wasmExports.hyrx_free(0xffffffff);
wasmExports.hyrx_free(0);
assert.ok(new Uint8Array(wasmExports.memory.buffer, invalidFreeGuard, 64)
  .every(byte => byte === 0x6d), 'invalid free modified a live allocation');
wasmExports.hyrx_free(invalidFreeGuard);
wasmExports.hyrx_free(invalidFreeGuard);
const afterInvalidFree = wasmExports.hyrx_alloc(64);
assert.ok(afterInvalidFree > 0, 'allocator failed after invalid and duplicate frees');
wasmExports.hyrx_free(afterInvalidFree);

// Deterministic fragmentation/reuse campaign with guards in every live block.
const allocatorBlocks = [];
for (let i = 0; i < 256; i++) {
  const size = 17 + ((i * 73) % 509);
  const ptr = wasmExports.hyrx_alloc(size);
  assert.ok(ptr > 0, `allocator failed at block ${i}`);
  assert.equal(ptr % 8, 0);
  new Uint8Array(wasmExports.memory.buffer, ptr, size).fill((i * 29) & 0xff);
  allocatorBlocks.push({ ptr, size, marker: (i * 29) & 0xff });
}
for (let i = 1; i < allocatorBlocks.length; i += 2) {
  wasmExports.hyrx_free(allocatorBlocks[i].ptr);
}
for (let i = 0; i < 128; i++) {
  const size = 9 + ((i * 31) % 127);
  const ptr = wasmExports.hyrx_alloc(size);
  assert.ok(ptr > 0, `allocator reuse failed at slot ${i}`);
  new Uint8Array(wasmExports.memory.buffer, ptr, size).fill(0xa5);
  wasmExports.hyrx_free(ptr);
}
for (let i = 0; i < allocatorBlocks.length; i += 2) {
  const block = allocatorBlocks[i];
  const view = new Uint8Array(wasmExports.memory.buffer, block.ptr, block.size);
  assert.ok(view.every(byte => byte === block.marker), `live block ${i} was corrupted`);
}
for (const block of allocatorBlocks) wasmExports.hyrx_free(block.ptr);

// Multi-seed mixed-size allocator churn. Each seed executes 8,192 allocation/free
// operations; live regions carry guard patterns and allocations are checked for overlap.
for (const allocatorSeed of [0x6d2b79f5, 0x243f6a88, 0xb7e15162, 0x9e3779b9]) {
  let churnState = allocatorSeed;
  const nextChurn = () => {
    churnState ^= churnState << 13;
    churnState ^= churnState >>> 17;
    churnState ^= churnState << 5;
    return churnState >>> 0;
  };
  const churnSlots = Array.from({ length: 128 }, () => null);
  for (let operation = 0; operation < 8192; operation++) {
    const slot = nextChurn() % churnSlots.length;
    const existing = churnSlots[slot];
    if (existing) {
      const view = new Uint8Array(wasmExports.memory.buffer, existing.ptr, existing.size);
      assert.ok(view.every(byte => byte === existing.marker),
        `allocator churn corruption at seed ${allocatorSeed} operation ${operation}`);
      wasmExports.hyrx_free(existing.ptr);
      churnSlots[slot] = null;
      continue;
    }
    const size = 1 + (nextChurn() % 2048);
    const ptr = wasmExports.hyrx_alloc(size);
    assert.ok(ptr > 0, `allocator churn allocation failed at seed ${allocatorSeed} operation ${operation}`);
    for (const other of churnSlots) {
      if (other) {
        assert.ok(ptr + size <= other.ptr || other.ptr + other.size <= ptr,
          `allocator returned overlapping live regions at seed ${allocatorSeed} operation ${operation}`);
      }
    }
    const marker = nextChurn() & 0xff;
    new Uint8Array(wasmExports.memory.buffer, ptr, size).fill(marker);
    churnSlots[slot] = { ptr, size, marker };
  }
  for (const block of churnSlots) {
    if (!block) continue;
    const view = new Uint8Array(wasmExports.memory.buffer, block.ptr, block.size);
    assert.ok(view.every(byte => byte === block.marker),
      `allocator churn final guard check failed for seed ${allocatorSeed}`);
    wasmExports.hyrx_free(block.ptr);
  }
}

// Reject an unrepresentable allocation size, then prove the allocator remains usable.
assert.equal(wasmExports.hyrx_alloc(0xffffffff), 0);
const afterOverflow = wasmExports.hyrx_alloc(64);
assert.ok(afterOverflow > 0);
wasmExports.hyrx_free(afterOverflow);

// Free adjacent blocks in reverse order and require the allocator to coalesce them.
const adjacentA = wasmExports.hyrx_alloc(64);
const adjacentB = wasmExports.hyrx_alloc(64);
const adjacentC = wasmExports.hyrx_alloc(64);
assert.ok(adjacentA > 0 && adjacentB > 0 && adjacentC > 0);
new Uint8Array(wasmExports.memory.buffer, adjacentC, 64).fill(0x5c);
wasmExports.hyrx_free(adjacentB);
wasmExports.hyrx_free(adjacentA);
const coalesced = wasmExports.hyrx_alloc(120);
assert.equal(coalesced, adjacentA, 'adjacent free blocks were not coalesced');
assert.ok(new Uint8Array(wasmExports.memory.buffer, adjacentC, 64).every(byte => byte === 0x5c));
wasmExports.hyrx_free(coalesced);
wasmExports.hyrx_free(adjacentC);

// Empty payloads are valid messages, not failed reads.
assert.equal(engine.publishToQueue('empty', new Uint8Array(0), 'smoke'), 1);
const emptyTag = engine.nextMessage(consumer);
assert.equal(emptyTag, 3);
assert.equal(engine.readPayload(consumer, emptyTag).byteLength, 0);
assert.equal(wasmExports.hyrx_payload_size(BigInt(consumer), BigInt(emptyTag)), 0);
assert.equal(wasmExports.hyrx_delivery_message_id(BigInt(consumer), BigInt(emptyTag)), 0n);
assert.equal(wasmExports.hyrx_delivery_count(BigInt(consumer), BigInt(emptyTag)), 1);
assert.equal(wasmExports.hyrx_delivery_headers_size(BigInt(consumer), BigInt(emptyTag)), 0);
assert.equal(wasmExports.hyrx_delivery_content_properties_size(BigInt(consumer), BigInt(emptyTag)), 0);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(BigInt(consumer), BigInt(emptyTag), 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 0);
assert.equal(wasmExports.hyrx_read_payload(BigInt(consumer), BigInt(emptyTag), 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 0,
  'a valid empty payload must succeed without requiring an output buffer');
assert.equal(wasmExports.hyrx_read_delivery_headers(BigInt(consumer), BigInt(emptyTag), 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 0,
  'a valid empty header set must succeed without requiring an output buffer');
assert.equal(engine.acknowledge(consumer, emptyTag), 1);

// Payloads larger than the former 64 KiB wrapper limit round-trip intact.
const largePayload = Uint8Array.from({ length: 96 * 1024 }, (_, i) => i % 251);
assert.equal(engine.publishToQueue('large', largePayload, 'smoke'), 1);
const largeTag = engine.nextMessage(consumer);
assert.equal(largeTag, 4);
assert.deepEqual(Buffer.from(engine.readPayload(consumer, largeTag)), Buffer.from(largePayload));
assert.equal(engine.acknowledge(consumer, largeTag), 1);

// Cancelling a consumer with several outstanding deliveries preserves their relative FIFO order.
const abandonedPayloads = ['first', 'second', 'third'];
for (const value of abandonedPayloads) {
  assert.equal(engine.publishToQueue('cancelled', new TextEncoder().encode(value), 'smoke'), 1);
}
const abandonedTags = abandonedPayloads.map(() => engine.nextMessage(consumer));
assert.deepEqual(abandonedTags, [5, 6, 7]);
assert.equal(engine.unregisterConsumer(consumer), 1);
const replacement = engine.consume('smoke');
for (let i = 0; i < abandonedPayloads.length; i++) {
  const redeliveredTag = engine.nextMessage(replacement);
  assert.equal(redeliveredTag, 8 + i);
  assert.equal(Buffer.from(engine.readPayload(replacement, redeliveredTag)).toString(), abandonedPayloads[i]);
  assert.equal(engine.readMetadata(replacement, redeliveredTag).deliveryCount, 2);
  assert.equal(engine.acknowledge(replacement, redeliveredTag), 1);
}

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
const soakCycles = Number(process.env.HYRXWASM_SOAK_CYCLES ?? 50000);
assert.ok(Number.isSafeInteger(soakCycles) && soakCycles >= 1 && soakCycles <= 2000000);
const statsBeforeSoak = engine.stats();
const soakStartedAt = performance.now();
for (let i = 0; i < soakCycles; i++) {
  assert.equal(engine.publishToQueue('loop', largePayload.subarray(0, 1024), 'smoke'), 1);
  const tag = engine.nextMessage(replacement);
  assert.ok(tag > 0);
  assert.equal(engine.readPayload(replacement, tag).byteLength, 1024);
  assert.equal(engine.acknowledge(replacement, tag), 1);
}
const soakElapsedMs = performance.now() - soakStartedAt;
const statsAfterSoak = engine.stats();
const stableMemoryBytes = engine._exports().memory.buffer.byteLength;
assert.equal(stableMemoryBytes, memoryAfterWarmup, 'linear memory grew after allocator warm-up');
assert.equal(statsAfterSoak.published - statsBeforeSoak.published, soakCycles);
assert.equal(statsAfterSoak.delivered - statsBeforeSoak.delivered, soakCycles);
assert.equal(statsAfterSoak.acknowledged - statsBeforeSoak.acknowledged, soakCycles);
assert.equal(statsAfterSoak.rejected, statsBeforeSoak.rejected);
assert.equal(statsAfterSoak.queues, statsBeforeSoak.queues);
assert.equal(statsAfterSoak.consumers, statsBeforeSoak.consumers);
assert.equal(engine.listQueues().includes('smoke'), true);
// The soak must preserve the topology captured before it began; the exact
// number of fixture queues is deliberately not hard-coded here.

// Maximum configured topology: exact queue, exchange, binding and consumer
// limits must be accepted; the first over-limit operation must fail closed.
const capacityEngine = new HyrxEngine();
assert.equal(await capacityEngine.init(1, 'hyrx-wasm-capacity'), true);
const capacityAbi = capacityEngine._exports();
const capacityCString = (value) => {
  const bytes = new TextEncoder().encode(value + '\0');
  const ptr = capacityAbi.hyrx_alloc(bytes.byteLength);
  assert.ok(ptr > 0, 'capacity test string allocation failed');
  new Uint8Array(capacityAbi.memory.buffer, ptr, bytes.byteLength).set(bytes);
  return ptr;
};
const withCapacityStrings = (values, operation) => {
  const pointers = values.map(capacityCString);
  try { return operation(...pointers); }
  finally { for (const ptr of pointers) capacityAbi.hyrx_free(ptr); }
};

for (let i = 0; i < 256; i++) {
  const name = `capacity-queue-${i}`;
  assert.equal(withCapacityStrings([name], ptr => capacityAbi.hyrx_declare_queue(ptr)), 1,
    `queue limit rejected index ${i}`);
}
assert.equal(withCapacityStrings(['capacity-queue-overflow'],
  ptr => capacityAbi.hyrx_declare_queue(ptr)), 0);
assert.equal(capacityEngine.getLastError().name, 'CAPACITY_EXCEEDED');
assert.equal(capacityEngine.listQueues().length, 256);
assert.equal(capacityEngine.hasQueue('capacity-queue-255'), 1);

for (let i = 0; i < 252; i++) {
  const name = `capacity-exchange-${i}`;
  assert.equal(withCapacityStrings([name],
    ptr => capacityAbi.hyrx_declare_exchange(ptr, 0)), 1,
    `exchange limit rejected index ${i}`);
}
assert.equal(withCapacityStrings(['capacity-exchange-overflow'],
  ptr => capacityAbi.hyrx_declare_exchange(ptr, 0)), 0);
assert.equal(capacityEngine.getLastError().name, 'CAPACITY_EXCEEDED');
assert.equal(capacityEngine.listExchanges().length, 255,
  'listExchanges intentionally omits the unnamed default exchange; the other 255 are visible');
assert.equal(capacityEngine.hasExchange('capacity-exchange-251'), 1);

// One exchange reaches its full 1,024-binding limit; the next binding must
// fail without disturbing a previously accepted route.
for (let i = 0; i < 1024; i++) {
  const routing = `capacity.route.${i}`;
  assert.equal(withCapacityStrings(['capacity-queue-0', 'capacity-exchange-0', routing],
    (queue, exchange, key) => capacityAbi.hyrx_bind_queue(queue, exchange, key)), 1,
    `binding limit rejected index ${i}`);
}
assert.equal(withCapacityStrings(['capacity-queue-0', 'capacity-exchange-0', 'capacity.route.overflow'],
  (queue, exchange, key) => capacityAbi.hyrx_bind_queue(queue, exchange, key)), 0);
assert.equal(capacityEngine.getLastError().name, 'CAPACITY_EXCEEDED');
const capacityRoute = capacityCString('capacity.route.1023');
const capacityExchange = capacityCString('capacity-exchange-0');
const capacityPayload = capacityCString('x');
try {
  assert.equal(capacityAbi.hyrx_publish(capacityRoute, capacityPayload, 1, capacityExchange), 1);
} finally {
  capacityAbi.hyrx_free(capacityRoute);
  capacityAbi.hyrx_free(capacityPayload);
  capacityAbi.hyrx_free(capacityExchange);
}
assert.equal(capacityAbi.hyrx_get_queue_depth(capacityCString('capacity-queue-0')), 1,
  'accepted binding stopped routing after rejected over-capacity bind');

// All 1,024 consumer slots are usable; the next registration is rejected.
for (let i = 0; i < 1024; i++) {
  const consumerId = withCapacityStrings(['capacity-queue-0'],
    queue => capacityAbi.hyrx_consume(queue));
  assert.ok(consumerId > 0n, `consumer limit rejected index ${i}`);
}
assert.equal(withCapacityStrings(['capacity-queue-0'],
  queue => capacityAbi.hyrx_consume(queue)), 0n);
assert.equal(capacityEngine.getLastError().name, 'CAPACITY_EXCEEDED');
assert.equal(capacityEngine.listQueues().length, 256);
assert.equal(capacityEngine.listExchanges().length, 255, 'listing excludes the unnamed default exchange');
assert.equal(capacityEngine.stats().consumers, 1024);
capacityEngine.shutdown();

// Empty-topology listing has a one-byte NUL contract for queues and retains
// the four built-in exchange entries, including the unnamed default exchange.
const emptyListEngine = new HyrxEngine();
assert.equal(await emptyListEngine.init(0, 'hyrx-wasm-empty-listing'), true);
const emptyListExports = emptyListEngine._exports();
assert.equal(emptyListExports.hyrx_list_queues(0, 0), 1);
assert.equal(emptyListExports.hyrx_last_error(), 13);
const emptyQueueList = emptyListExports.hyrx_alloc(9);
assert.ok(emptyQueueList > 0);
new Uint8Array(emptyListExports.memory.buffer, emptyQueueList, 9).fill(0xa5);
assert.equal(emptyListExports.hyrx_list_queues(emptyQueueList, 9), 0);
assert.equal(emptyListExports.hyrx_last_error(), 0);
assert.equal(new Uint8Array(emptyListExports.memory.buffer, emptyQueueList, 1)[0], 0);
assert.ok(new Uint8Array(emptyListExports.memory.buffer, emptyQueueList + 1, 8)
  .every(byte => byte === 0xa5), 'empty queue listing wrote beyond its terminator');
emptyListExports.hyrx_free(emptyQueueList);
const emptyExchangeRequired = emptyListExports.hyrx_list_exchanges(0, 0);
assert.ok(emptyExchangeRequired > 1);
const emptyExchangeList = emptyListExports.hyrx_alloc(emptyExchangeRequired + 8);
assert.ok(emptyExchangeList > 0);
new Uint8Array(emptyListExports.memory.buffer, emptyExchangeList, emptyExchangeRequired + 8).fill(0xa5);
const emptyExchangeWritten = emptyListExports.hyrx_list_exchanges(emptyExchangeList, emptyExchangeRequired + 8);
assert.equal(emptyExchangeWritten, emptyExchangeRequired - 1);
assert.equal(emptyListExports.hyrx_last_error(), 0);
const emptyExchangeBytes = new Uint8Array(emptyListExports.memory.buffer, emptyExchangeList, emptyExchangeRequired);
assert.equal(emptyExchangeBytes[0], 0, 'default exchange must remain the first empty-name entry');
assert.equal(emptyExchangeBytes[emptyExchangeRequired - 1], 0);
assert.ok(new Uint8Array(emptyListExports.memory.buffer, emptyExchangeList + emptyExchangeRequired, 8)
  .every(byte => byte === 0xa5), 'oversized exchange listing wrote beyond its terminator');
emptyListExports.hyrx_free(emptyExchangeList);
emptyListEngine.shutdown();

// Exact maximum payload round-trip, not merely wrapper acceptance. Verify every
// byte survives publish, queueing, delivery and readback.
const maxPayloadEngine = new HyrxEngine();
assert.equal(await maxPayloadEngine.init(1, 'hyrx-wasm-max-payload'), true);
assert.equal(maxPayloadEngine.declareQueue('max-payload'), 1);
const maxPayload = new Uint8Array(16 * 1024 * 1024);
for (let i = 0; i < maxPayload.length; i++) maxPayload[i] = (i * 31 + (i >>> 8)) & 0xff;
assert.equal(maxPayloadEngine.publishToQueue('max-payload', maxPayload, 'max-payload'), 1);
const maxPayloadConsumer = maxPayloadEngine.consume('max-payload', 1);
const maxPayloadTag = maxPayloadEngine.nextMessage(maxPayloadConsumer);
assert.ok(maxPayloadTag > 0);
const maxPayloadReadback = maxPayloadEngine.readPayload(maxPayloadConsumer, maxPayloadTag);
assert.equal(maxPayloadReadback.byteLength, 16 * 1024 * 1024);
assert.deepEqual(Buffer.from(maxPayloadReadback), Buffer.from(maxPayload),
  'exact 16 MiB payload changed during end-to-end round-trip');
assert.equal(maxPayloadEngine.acknowledge(maxPayloadConsumer, maxPayloadTag), 1);
maxPayloadEngine.shutdown();

engine.shutdown();
engine.shutdown();
assert.equal(engine.ready, false);
assert.throws(() => engine.stats(), /not initialized/);
assert.throws(() => engine.stats(), /not initialized/);

// ABI-06: lifecycle precedence. While the instance is shut down, engine-bound
// exports must report NOT_INITIALIZED before validating individual arguments.
withRawStrings(['abi-uninitialized-queue'], queue => {
  assert.equal(wasmExports.hyrx_declare_queue(queue), 0);
  assert.equal(wasmExports.hyrx_last_error(), 1);
  assert.equal(wasmExports.hyrx_has_queue(queue), 0);
  assert.equal(wasmExports.hyrx_last_error(), 1);
  assert.equal(wasmExports.hyrx_get_queue_depth(queue), 0);
  assert.equal(wasmExports.hyrx_last_error(), 1);
  assert.equal(wasmExports.hyrx_delete_queue(queue), -1);
  assert.equal(wasmExports.hyrx_last_error(), 1);
});
assert.equal(wasmExports.hyrx_declare_queue(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_declare_exchange(0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_has_exchange(0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_bind_queue(0, 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_unbind_queue(0, 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_delete_exchange(0), -1);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_publish(0, 0, 1, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_publish_to_queue(0, 0, 1, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_publish_with_metadata(0, 0, 1, 0, 0n, 0, 1), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_publish_to_queue_with_metadata(0, 0, 1, 0, 0n, 0, 1), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_consume(0), 0n);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_consume_with_prefetch(0, 1), 0n);
assert.equal(wasmExports.hyrx_last_error(), 1);
// Lifecycle state takes precedence over invalid prefetch values.
assert.equal(wasmExports.hyrx_consume_with_prefetch(0, 0), 0n);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_consume_with_prefetch(0, 65537), 0n);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_next_message(0n), 0n);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_payload_size(0n, 0n), -1);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_delivery_message_id(0n, 0n), 0n);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_delivery_count(0n, 0n), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_delivery_headers_size(0n, 0n), -1);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_delivery_content_properties_size(0n, 0n), -1);
assert.equal(wasmExports.hyrx_purge_queue(0), -1);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_read_delivery_content_properties(0n, 0n, 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_read_payload(0n, 0n, 0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_read_delivery_headers(0n, 0n, 0, 0), -1);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_acknowledge(0n, 0n), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_reject(0n, 0n), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_unregister_consumer(0n), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_list_queues(0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);
assert.equal(wasmExports.hyrx_list_exchanges(0, 0), 0);
assert.equal(wasmExports.hyrx_last_error(), 1);

const uninitializedStatsPointers = [8, 8, 8, 8, 4, 4].map(size => wasmExports.hyrx_alloc(size));
assert.ok(uninitializedStatsPointers.every(pointer => pointer > 0));
wasmExports.hyrx_stats(...uninitializedStatsPointers);
assert.equal(wasmExports.hyrx_last_error(), 1);
const uninitializedStatsView = new DataView(wasmExports.memory.buffer);
for (let i = 0; i < 4; i++) assert.equal(uninitializedStatsView.getBigUint64(uninitializedStatsPointers[i], true), 0n);
for (let i = 4; i < 6; i++) assert.equal(uninitializedStatsView.getUint32(uninitializedStatsPointers[i], true), 0);
for (const pointer of uninitializedStatsPointers) wasmExports.hyrx_free(pointer);

// The embedded headers exchange must not partially route when one matched
// destination is full. This exercises the JS semantic facade over real WASM.
const atomicEngine = new HyrxEngine();
assert.equal(await atomicEngine.init(1, 'hyrx-headers-atomic-smoke'), true);
const embedded = new AMQPEmbeddedConnection(atomicEngine);
const embeddedChannel = embedded.createChannel();
embeddedChannel.declareQueue('headers-atomic-a');
embeddedChannel.declareQueue('headers-atomic-b');
// Embedded publish borrows the caller's typed-array view only for the
// synchronous ABI call; the queued message must own its bytes on return.
const callerOwnedBody = new Uint8Array([0x41, 0x42, 0x43]);
assert.equal(embeddedChannel.publish('', 'headers-atomic-a', callerOwnedBody).routed, 1);
callerOwnedBody.fill(0);
const copyDelivery = embeddedChannel.get('headers-atomic-a');
assert.deepEqual([...copyDelivery.body], [0x41, 0x42, 0x43]);
assert.equal(copyDelivery.acknowledge(), true);
embeddedChannel.declareQueue('stale-metadata', { durable: true });
embeddedChannel.declareExchange('headers-atomic', 'headers');
const headerBinding = new Map([['x-match', field('longstr', 'all')], ['x-tenant', field('longstr', 'a')]]);
embeddedChannel.bindQueue('headers-atomic-a', 'headers-atomic', '', { arguments: headerBinding });
embeddedChannel.bindQueue('headers-atomic-b', 'headers-atomic', '', { arguments: headerBinding });
embeddedChannel.publish('', 'headers-atomic-b', 'occupy');
assert.throws(() => embeddedChannel.publish('headers-atomic', 'route', 'payload', {
  mandatory: true, properties: { headers: new Map([['x-tenant', field('longstr', 'a')]]) }
}), error => error.replyCode === 506);
assert.equal(atomicEngine.getQueueDepth('headers-atomic-a'), 0);
assert.equal(atomicEngine.getQueueDepth('headers-atomic-b'), 1);
embedded.close();
atomicEngine.shutdown();
assert.equal(await atomicEngine.init(1, 'hyrx-headers-atomic-reinit-smoke'), true);
const reinitialisedConnection = new AMQPEmbeddedConnection(atomicEngine);
const reinitialisedChannel = reinitialisedConnection.createChannel();
assert.equal(reinitialisedChannel.declareQueue('stale-metadata').queue, 'stale-metadata',
  'metadata from the previous WASM engine instance must not leak into the new instance');
reinitialisedConnection.close();
atomicEngine.shutdown();

const allocationWhileShutdown = wasmExports.hyrx_alloc(16);
assert.ok(allocationWhileShutdown > 0, 'host allocator remains independent of engine lifecycle');
wasmExports.hyrx_free(allocationWhileShutdown);
assert.equal(await engine.init(32, 'hyrx-wasm-smoke'), true);
engine.shutdown();
engine.shutdown();

console.log(`HYRXWASM_SMOKE=PASS soak_cycles=${soakCycles} elapsed_ms=${soakElapsedMs.toFixed(1)} published=${statsAfterSoak.published} delivered=${statsAfterSoak.delivered} acknowledged=${statsAfterSoak.acknowledged} rejected=${statsAfterSoak.rejected} memory_bytes=${stableMemoryBytes}`);
