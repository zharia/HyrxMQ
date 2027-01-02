import assert from 'node:assert/strict';
import { AMQPWebSocketTransport } from '../js/amqp_websocket.js';
import { AMQPWebSocketClient } from '../js/amqp_websocket_client.js';
import { field } from '../js/amqp_semantics.js';

const url = process.env.HYRX_WSS_URL ?? 'wss://localhost:5699/ws';
const username = process.env.HYRX_WSS_USERNAME ?? 'admin';
const password = process.env.HYRX_WSS_PASSWORD ?? 'ci-test-only-credential';
const queue = `hyrxwasm-wss-${process.pid}-${Date.now()}`;
const payload = new TextEncoder().encode('HyrxWASM AMQP 0-9-1 over real WSS');

const transport = new AMQPWebSocketTransport(url);
const client = new AMQPWebSocketClient(transport, {
  username,
  password,
  virtualHost: '/',
  heartbeat: 5,
  timeoutMs: 10000,
  maxMessageBytes: 1024 * 1024
});

let channel;
try {
  const connection = await client.connect();
  assert.equal(client.state, 'open');
  assert.ok(connection.frameMax >= 4096 || connection.frameMax === 0);

  channel = await client.openChannel(1);
  assert.equal(channel.state, 'open');

  const declared = await channel.declareQueue(queue, {
    exclusive: true,
    autoDelete: true
  });
  assert.equal(declared.queue, queue);

  const published = channel.publish('', queue, payload, {
    properties: {
      contentType: 'text/plain',
      messageId: 'hyrxwasm-wss-integration',
      priority: 4,
      headers: new Map([['x-transport', field('longstr', 'wss')]])
    }
  });
  assert.equal(published.sent, true);
  assert.equal(published.bytes, payload.byteLength);

  const delivery = await channel.get(queue);
  assert.ok(delivery, 'the broker must return the published message');
  assert.equal(delivery.redelivered, false);
  assert.equal(delivery.properties.contentType, 'text/plain');
  assert.equal(delivery.properties.messageId, 'hyrxwasm-wss-integration');
  assert.equal(delivery.properties.priority, 4);
  assert.equal(delivery.properties.headers.get('x-transport').value, 'wss');
  assert.deepEqual([...delivery.body], [...payload]);

  channel.acknowledge(delivery.deliveryTag);

  // Measure a bounded request/response workload over the live WSS byte stream.
  // This is a reproducible CI baseline, not a production capacity claim.
  const performancePayload = new Uint8Array(256);
  performancePayload.fill(0x5a);
  const batchCount = 5;
  const operationsPerBatch = 20;
  const samplesMs = [];
  const memoryBefore = process.memoryUsage();
  const totalStart = performance.now();
  for (let batch = 0; batch < batchCount; batch++) {
    const start = performance.now();
    for (let i = 0; i < operationsPerBatch; i++) {
      channel.publish('', queue, performancePayload);
      const item = await channel.get(queue);
      assert.ok(item, 'WSS benchmark Basic.Get must return the published message');
      assert.equal(item.body.byteLength, performancePayload.byteLength);
      channel.acknowledge(item.deliveryTag);
    }
    samplesMs.push(performance.now() - start);
  }
  const elapsedMs = performance.now() - totalStart;
  const memoryAfter = process.memoryUsage();
  const operations = batchCount * operationsPerBatch;
  const sorted = samplesMs.map(value => value / operationsPerBatch).sort((a, b) => a - b);
  const percentile = p => sorted[Math.min(sorted.length - 1, Math.ceil(p * sorted.length) - 1)];
  process.stdout.write('HYRXWASM_AMQP_PERFORMANCE ' + JSON.stringify({
    profile: 'remote-wss',
    operations,
    payloadBytes: performancePayload.byteLength,
    elapsedMs: Number(elapsedMs.toFixed(3)),
    operationsPerSecond: Math.round(operations * 1000 / elapsedMs),
    batchLatencyMsPerOperation: {
      p50: Number(percentile(0.50).toFixed(6)),
      p95: Number(percentile(0.95).toFixed(6))
    },
    heapUsedDeltaBytes: memoryAfter.heapUsed - memoryBefore.heapUsed,
    rssDeltaBytes: memoryAfter.rss - memoryBefore.rss
  }) + '\n');

  const deleted = await channel.deleteQueue(queue, { ifEmpty: true });
  assert.equal(deleted.messageCount, 0);

  await channel.close();
  channel = undefined;
  await client.close();
  assert.equal(client.state, 'closed');
  process.stdout.write('WSS AMQP 0-9-1 round trip passed\\n');
} catch (error) {
  try { if (channel?.state === 'open') await channel.close(); } catch {}
  try { await client.close(); } catch {}
  throw error;
}
