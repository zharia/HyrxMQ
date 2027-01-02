import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { HyrxEngine } from '../js/hyrx.js';
import { AMQPEmbeddedConnection } from '../js/amqp_embedded.js';

const wasmBytes = await readFile(new URL('../dist/hyrx.wasm', import.meta.url));
globalThis.fetch = async () => new Response(wasmBytes, { status: 200 });

const initStart = performance.now();
const engine = new HyrxEngine();
assert.equal(await engine.init(1024, 'hyrx-wasm-performance-matrix'), true);
const initMs = performance.now() - initStart;
const connection = new AMQPEmbeddedConnection(engine);
const channel = connection.createChannel();

function percentile(sorted, p) {
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil(p * sorted.length) - 1))];
}
function stats(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  return {
    p50Ms: Number(percentile(sorted, 0.50).toFixed(6)),
    p95Ms: Number(percentile(sorted, 0.95).toFixed(6)),
    p99Ms: Number(percentile(sorted, 0.99).toFixed(6)),
    p999Ms: Number(percentile(sorted, 0.999).toFixed(6)),
    minMs: Number(sorted[0].toFixed(6)),
    maxMs: Number(sorted.at(-1).toFixed(6)),
    meanMs: Number((sorted.reduce((a, b) => a + b, 0) / sorted.length).toFixed(6))
  };
}
function memory() {
  const m = process.memoryUsage();
  return { heapUsedBytes: m.heapUsed, rssBytes: m.rss, wasmLinearMemoryBytes: engine._exports().memory.buffer.byteLength };
}
function emit(result) {
  process.stdout.write('HYRXWASM_PERF_MATRIX ' + JSON.stringify(result) + '\n');
}

const payloadSizes = [
  { bytes: 64, iterations: 98000 },
  { bytes: 256, iterations: 98000 },
  { bytes: 1024, iterations: 98000 },
  { bytes: 4096, iterations: 48000 },
  { bytes: 65536, iterations: 8000 }
];

try {
  emit({
    profile: 'embedded-wasm-startup',
    wasmArtifactBytes: wasmBytes.byteLength,
    instantiateAndInitializeMs: Number(initMs.toFixed(3)),
    abiVersion: engine._exports().hyrx_abi_version(),
    initialWasmLinearMemoryBytes: engine._exports().memory.buffer.byteLength
  });

  // Raw ABI baseline: buffers are allocated once outside the timed region.
  // This is the closest analogue to HyrxMQ's Mojo benchmark, which builds its
  // Message fixture before timing publish -> consume -> acknowledge.
  for (const { bytes, iterations } of payloadSizes) {
    const queue = `raw-perf-${bytes}`;
    const exchange = `raw-perf-exchange-${bytes}`;
    const routingKey = 'perf.key';
    const payload = new Uint8Array(bytes);
    payload.fill(0x5a);
    assert.equal(engine.declareExchange(exchange, 'direct'), 1);
    assert.equal(engine.declareQueue(queue), 1);
    assert.equal(engine.bindQueue(queue, exchange, routingKey), 1);
    const consumer = BigInt(engine.consume(queue, 1));
    const exports = engine._exports();
    const allocCString = value => {
      const encoded = new TextEncoder().encode(value + '\0');
      const pointer = exports.hyrx_alloc(encoded.byteLength);
      assert.ok(pointer > 0, 'raw ABI string allocation failed');
      new Uint8Array(exports.memory.buffer, pointer, encoded.byteLength).set(encoded);
      return pointer;
    };
    const exchangePointer = allocCString(exchange);
    const routingPointer = allocCString(routingKey);
    const payloadPointer = exports.hyrx_alloc(bytes);
    assert.ok(payloadPointer > 0, 'raw ABI payload allocation failed');
    new Uint8Array(exports.memory.buffer, payloadPointer, bytes).set(payload);
    const rawCycle = () => {
      assert.equal(exports.hyrx_publish(routingPointer, payloadPointer, bytes, exchangePointer), 1);
      const tag = exports.hyrx_next_message(consumer);
      assert.notEqual(tag, 0n, 'raw ABI consumer did not receive the published message');
      assert.equal(exports.hyrx_acknowledge(consumer, tag), 1);
    };
    const warmup = Math.min(2000, iterations);
    for (let i = 0; i < warmup; i++) rawCycle();
    if (globalThis.gc) globalThis.gc();
    const before = memory();
    const samples = new Array(iterations);
    const totalStart = performance.now();
    for (let i = 0; i < iterations; i++) {
      const start = performance.now();
      rawCycle();
      samples[i] = performance.now() - start;
    }
    const elapsedMs = performance.now() - totalStart;
    if (globalThis.gc) globalThis.gc();
    const after = memory();
    emit({
      profile: 'embedded-wasm-raw-abi-cycle',
      api: 'preallocated-raw-wasm-abi',
      payloadBytes: bytes,
      warmupOperations: warmup,
      operations: iterations,
      elapsedMs: Number(elapsedMs.toFixed(3)),
      operationsPerSecond: Math.round(iterations * 1000 / elapsedMs),
      payloadMiBPerSecond: Number((iterations * bytes / (elapsedMs / 1000) / 1048576).toFixed(3)),
      latency: stats(samples),
      memoryBefore: before,
      memoryAfter: after,
      heapDeltaBytes: after.heapUsedBytes - before.heapUsedBytes,
      rssDeltaBytes: after.rssBytes - before.rssBytes,
      wasmLinearMemoryDeltaBytes: after.wasmLinearMemoryBytes - before.wasmLinearMemoryBytes
    });
    assert.equal(exports.hyrx_unregister_consumer(consumer), 1);
    assert.equal(engine.deleteQueue(queue), 0);
    assert.equal(engine.hasQueue(queue), 0);
    assert.equal(engine.deleteExchange(exchange), 0);
    assert.equal(engine.hasExchange(exchange), 0);
    exports.hyrx_free(payloadPointer);
    exports.hyrx_free(routingPointer);
    exports.hyrx_free(exchangePointer);
  }

  for (const { bytes, iterations } of payloadSizes) {
    const queue = `perf-${bytes}`;
    const payload = new Uint8Array(bytes);
    payload.fill(0x5a);
    assert.equal(channel.declareQueue(queue).queue, queue);
    const { consumerTag } = channel.consume(queue, { prefetch: 1 });
    assert.ok(consumerTag);

    const warmup = Math.min(2000, iterations);
    for (let i = 0; i < warmup; i++) {
      const result = channel.publish('', queue, payload);
      assert.equal(result.routed, 1);
      const delivery = channel.nextDelivery(consumerTag);
      assert.ok(delivery);
      assert.equal(delivery.body.byteLength, bytes);
      assert.equal(channel.acknowledge(delivery.deliveryTag), true);
    }

    if (globalThis.gc) globalThis.gc();
    const before = memory();
    const samples = new Array(iterations);
    const totalStart = performance.now();
    for (let i = 0; i < iterations; i++) {
      const start = performance.now();
      const result = channel.publish('', queue, payload);
      assert.equal(result.routed, 1);
      const delivery = channel.nextDelivery(consumerTag);
      assert.ok(delivery);
      assert.equal(delivery.body.byteLength, bytes);
      assert.equal(channel.acknowledge(delivery.deliveryTag), true);
      samples[i] = performance.now() - start;
    }
    const elapsedMs = performance.now() - totalStart;
    if (globalThis.gc) globalThis.gc();
    const after = memory();
    const totalBytes = iterations * bytes;
    emit({
      profile: 'embedded-wasm-amqp-facade-cycle',
      api: 'AMQPEmbeddedConnection',
      payloadBytes: bytes,
      warmupOperations: warmup,
      operations: iterations,
      elapsedMs: Number(elapsedMs.toFixed(3)),
      operationsPerSecond: Math.round(iterations * 1000 / elapsedMs),
      payloadMiBPerSecond: Number((totalBytes / (elapsedMs / 1000) / 1048576).toFixed(3)),
      latency: stats(samples),
      memoryBefore: before,
      memoryAfter: after,
      heapDeltaBytes: after.heapUsedBytes - before.heapUsedBytes,
      rssDeltaBytes: after.rssBytes - before.rssBytes,
      wasmLinearMemoryDeltaBytes: after.wasmLinearMemoryBytes - before.wasmLinearMemoryBytes
    });
    assert.equal(channel.cancel(consumerTag), true);
    assert.equal(channel.deleteQueue(queue).messageCount, 0);
  }

  // Fan-out scales the same message through 1/4/16/64 destination queues.
  for (const fanout of [1, 4, 16, 64]) {
    const exchange = `perf-fanout-${fanout}`;
    const payload = new Uint8Array(256);
    payload.fill(0x33);
    channel.declareExchange(exchange, 'fanout');
    const consumers = [];
    for (let i = 0; i < fanout; i++) {
      const queue = `${exchange}-q${i}`;
      channel.declareQueue(queue);
      channel.bindQueue(queue, exchange, '');
      consumers.push({ queue, consumerTag: channel.consume(queue, { prefetch: 1 }).consumerTag });
    }
    const warmup = 100;
    const iterations = 1000;
    for (let i = 0; i < warmup; i++) {
      assert.equal(channel.publish(exchange, '', payload).routed, fanout);
      for (const item of consumers) {
        const delivery = channel.nextDelivery(item.consumerTag);
        assert.ok(delivery);
        assert.equal(channel.acknowledge(delivery.deliveryTag), true);
      }
    }
    const samples = new Array(iterations);
    const startAll = performance.now();
    for (let i = 0; i < iterations; i++) {
      const start = performance.now();
      assert.equal(channel.publish(exchange, '', payload).routed, fanout);
      for (const item of consumers) {
        const delivery = channel.nextDelivery(item.consumerTag);
        assert.ok(delivery);
        assert.equal(channel.acknowledge(delivery.deliveryTag), true);
      }
      samples[i] = performance.now() - start;
    }
    const elapsedMs = performance.now() - startAll;
    emit({
      profile: 'embedded-wasm-fanout',
      payloadBytes: 256,
      destinations: fanout,
      warmupOperations: warmup,
      operations: iterations,
      deliveries: iterations * fanout,
      elapsedMs: Number(elapsedMs.toFixed(3)),
      messagesPerSecond: Math.round(iterations * 1000 / elapsedMs),
      deliveriesPerSecond: Math.round(iterations * fanout * 1000 / elapsedMs),
      latency: stats(samples)
    });
    for (const item of consumers) {
      assert.equal(channel.cancel(item.consumerTag), true);
      assert.equal(channel.deleteQueue(item.queue).messageCount, 0);
    }
    assert.equal(channel.deleteExchange(exchange), true);
  }

  emit({
    profile: 'embedded-wasm-final-memory',
    wasmArtifactBytes: wasmBytes.byteLength,
    memory: memory()
  });
} finally {
  connection.close();
  engine.shutdown();
}
