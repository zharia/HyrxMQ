import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { HyrxEngine } from '../js/hyrx.js';
import { AMQPEmbeddedConnection } from '../js/amqp_embedded.js';

const wasmBytes = await readFile(new URL('../dist/hyrx.wasm', import.meta.url));
globalThis.fetch = async () => new Response(wasmBytes, { status: 200 });

const engine = new HyrxEngine();
assert.equal(await engine.init(32, 'hyrx-wasm-amqp-performance'), true);
const connection = new AMQPEmbeddedConnection(engine);
const channel = connection.createChannel();
const queue = 'amqp-perf';
const payload = new Uint8Array(256);
payload.fill(0x5a);
const batchCount = 10;
const operationsPerBatch = 1000;
const samplesMs = [];

try {
  channel.declareQueue(queue);
  const { consumerTag } = channel.consume(queue, { prefetch: 1 });
  assert.ok(consumerTag);

  // Warm the WASM/JS path before collecting the measured batches.
  for (let i = 0; i < 1000; i++) {
    const published = channel.publish('', queue, payload);
    assert.equal(published.routed, 1);
    const delivery = channel.nextDelivery(consumerTag);
    assert.ok(delivery);
    assert.equal(channel.acknowledge(delivery.deliveryTag), true);
  }

  if (globalThis.gc) globalThis.gc();
  const memoryBefore = process.memoryUsage();
  const wasmBytesBefore = engine._exports().memory.buffer.byteLength;
  const totalStart = performance.now();

  for (let batch = 0; batch < batchCount; batch++) {
    const start = performance.now();
    for (let i = 0; i < operationsPerBatch; i++) {
      const published = channel.publish('', queue, payload);
      assert.equal(published.routed, 1);
      const delivery = channel.nextDelivery(consumerTag);
      assert.ok(delivery);
      assert.equal(delivery.body.byteLength, payload.byteLength);
      assert.equal(channel.acknowledge(delivery.deliveryTag), true);
    }
    samplesMs.push(performance.now() - start);
  }

  const elapsedMs = performance.now() - totalStart;
  const memoryAfter = process.memoryUsage();
  const wasmBytesAfter = engine._exports().memory.buffer.byteLength;
  const operations = batchCount * operationsPerBatch;
  const sorted = samplesMs.map(value => value / operationsPerBatch).sort((a, b) => a - b);
  const percentile = p => sorted[Math.min(sorted.length - 1, Math.ceil(p * sorted.length) - 1)];
  const result = {
    profile: 'embedded-wasm',
    operations,
    payloadBytes: payload.byteLength,
    elapsedMs: Number(elapsedMs.toFixed(3)),
    operationsPerSecond: Math.round(operations * 1000 / elapsedMs),
    batchLatencyMsPerOperation: {
      p50: Number(percentile(0.50).toFixed(6)),
      p95: Number(percentile(0.95).toFixed(6))
    },
    wasmLinearMemoryBytesBefore: wasmBytesBefore,
    wasmLinearMemoryBytesAfter: wasmBytesAfter,
    wasmLinearMemoryDeltaBytes: wasmBytesAfter - wasmBytesBefore,
    heapUsedDeltaBytes: memoryAfter.heapUsed - memoryBefore.heapUsed,
    rssDeltaBytes: memoryAfter.rss - memoryBefore.rss
  };
  process.stdout.write('HYRXWASM_AMQP_PERFORMANCE ' + JSON.stringify(result) + '\n');
} finally {
  channel.close();
  connection.close();
  engine.shutdown();
}

