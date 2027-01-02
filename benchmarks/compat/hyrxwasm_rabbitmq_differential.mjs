import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { HyrxEngine } from '../../src/hyrx_wasm/js/hyrx.js';
import { AMQPEmbeddedConnection } from '../../src/hyrx_wasm/js/amqp_embedded.js';
import { field } from '../../src/hyrx_wasm/js/amqp_semantics.js';

const require = createRequire(import.meta.url);
const amqp = require('/tmp/hyrxwasm-differential/node_modules/amqplib');
const url = process.env.AMQP_DIFFERENTIAL_URL ??
  'amqp://hyrx_ci:hyrx_ci_password@127.0.0.1:5672/%2F';
const wasmBytes = await readFile(new URL('../../src/hyrx_wasm/dist/hyrx.wasm', import.meta.url));
globalThis.fetch = async () => new Response(wasmBytes, { status: 200 });

const engine = new HyrxEngine();
assert.equal(await engine.init(256, 'hyrxwasm-rabbitmq-differential'), true);
const embeddedConnection = new AMQPEmbeddedConnection(engine);
const embeddedChannel = embeddedConnection.createChannel();
const rabbitConnection = await amqp.connect(url);
const rabbitChannel = await rabbitConnection.createConfirmChannel();
const prefix = `hyrxwasm-diff-${process.pid}-${Date.now()}`;

async function compareScenario({ name, type, route, bindings, embeddedHeaders = new Map(), rabbitHeaders = {} }) {
  const exchange = `${prefix}.${name}`;
  const payload = new TextEncoder().encode(`differential-payload:${name}`);
  const messageId = `differential-message:${name}`;

  embeddedChannel.declareExchange(exchange, type);
  await rabbitChannel.assertExchange(exchange, type, { durable: false, autoDelete: false });

  for (const binding of bindings) {
    embeddedChannel.declareQueue(binding.queue);
    embeddedChannel.bindQueue(binding.queue, exchange, binding.pattern, {
      arguments: binding.embeddedArguments ?? new Map()
    });
    await rabbitChannel.assertQueue(binding.queue, {
      durable: false,
      exclusive: false,
      autoDelete: false
    });
    await rabbitChannel.bindQueue(binding.queue, exchange, binding.pattern, binding.rabbitArguments ?? {});
  }

  const embeddedPublish = embeddedChannel.publish(exchange, route, payload, {
    properties: {
      contentType: 'application/octet-stream',
      messageId,
      priority: 7,
      headers: embeddedHeaders
    }
  });
  assert.equal(embeddedPublish.routed, bindings.length, `${name}: embedded route count`);

  rabbitChannel.publish(exchange, route, Buffer.from(payload), {
    contentType: 'application/octet-stream',
    messageId,
    priority: 7,
    headers: rabbitHeaders
  });
  await rabbitChannel.waitForConfirms();

  for (const binding of bindings) {
    const embeddedDelivery = embeddedChannel.get(binding.queue);
    const rabbitDelivery = await rabbitChannel.get(binding.queue, { noAck: false });
    assert.ok(embeddedDelivery, `${name}: embedded delivery missing from ${binding.queue}`);
    assert.ok(rabbitDelivery, `${name}: RabbitMQ delivery missing from ${binding.queue}`);
    assert.deepEqual([...embeddedDelivery.body], [...rabbitDelivery.content], `${name}: body`);
    assert.equal(embeddedDelivery.properties.contentType, rabbitDelivery.properties.contentType, `${name}: content-type`);
    assert.equal(embeddedDelivery.properties.messageId, rabbitDelivery.properties.messageId, `${name}: message-id`);
    assert.equal(embeddedDelivery.properties.priority, rabbitDelivery.properties.priority, `${name}: priority`);

    for (const [key, expected] of Object.entries(rabbitHeaders)) {
      assert.equal(embeddedDelivery.properties.headers.get(key)?.value, expected, `${name}: embedded header ${key}`);
      assert.equal(rabbitDelivery.properties.headers[key], expected, `${name}: RabbitMQ header ${key}`);
    }

    embeddedDelivery.acknowledge();
    rabbitChannel.ack(rabbitDelivery);
    const embeddedDelete = embeddedChannel.deleteQueue(binding.queue, { ifEmpty: true });
    const rabbitDelete = await rabbitChannel.deleteQueue(binding.queue, { ifEmpty: true });
    assert.equal(embeddedDelete.messageCount, 0, `${name}: embedded queue delete count`);
    assert.equal(rabbitDelete.messageCount, 0, `${name}: RabbitMQ queue delete count`);
  }

  embeddedChannel.deleteExchange(exchange);
  await rabbitChannel.deleteExchange(exchange);
  process.stdout.write(`PASS ${name}: ${type}, ${bindings.length} destination(s)\\n`);
}

try {
  await compareScenario({
    name: 'direct',
    type: 'direct',
    route: 'orders.created',
    bindings: [{ queue: `${prefix}.direct.q`, pattern: 'orders.created' }]
  });
  await compareScenario({
    name: 'fanout',
    type: 'fanout',
    route: 'broadcast',
    bindings: [
      { queue: `${prefix}.fanout.a`, pattern: '' },
      { queue: `${prefix}.fanout.b`, pattern: '' }
    ]
  });
  await compareScenario({
    name: 'topic',
    type: 'topic',
    route: 'orders.created',
    bindings: [{ queue: `${prefix}.topic.q`, pattern: 'orders.*' }]
  });
  const embeddedHeaders = new Map([
    ['region', field('longstr', 'eu')],
    ['format', field('longstr', 'json')]
  ]);
  await compareScenario({
    name: 'headers',
    type: 'headers',
    route: '',
    bindings: [{
      queue: `${prefix}.headers.q`,
      pattern: '',
      embeddedArguments: new Map([
        ['x-match', field('longstr', 'all')],
        ['region', field('longstr', 'eu')],
        ['format', field('longstr', 'json')]
      ]),
      rabbitArguments: { 'x-match': 'all', region: 'eu', format: 'json' }
    }],
    embeddedHeaders,
    rabbitHeaders: { region: 'eu', format: 'json' }
  });
  process.stdout.write('HYRXWASM_RABBITMQ_DIFFERENTIAL=PASS\\n');
} finally {
  try { await rabbitChannel.close(); } catch {}
  try { await rabbitConnection.close(); } catch {}
  embeddedConnection.close();
  engine.shutdown();
}
