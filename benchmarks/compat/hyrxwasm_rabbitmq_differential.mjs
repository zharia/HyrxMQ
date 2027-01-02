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

  await compareScenario({
    name: 'headers-any',
    type: 'headers',
    route: '',
    bindings: [{
      queue: `${prefix}.headers.any.q`,
      pattern: '',
      embeddedArguments: new Map([
        ['x-match', field('longstr', 'any')],
        ['region', field('longstr', 'eu')],
        ['format', field('longstr', 'json')]
      ]),
      rabbitArguments: { 'x-match': 'any', region: 'eu', format: 'json' }
    }],
    embeddedHeaders: new Map([['format', field('longstr', 'json')]]),
    rabbitHeaders: { format: 'json' }
  });

  {
    const queue = `${prefix}.default.q`;
    const payload = new TextEncoder().encode('default-exchange-payload');
    embeddedChannel.declareQueue(queue);
    await rabbitChannel.assertQueue(queue, { durable: false, exclusive: false, autoDelete: false });
    assert.equal(embeddedChannel.publish('', queue, payload).routed, 1);
    rabbitChannel.publish('', queue, Buffer.from(payload));
    await rabbitChannel.waitForConfirms();
    const embeddedDelivery = embeddedChannel.get(queue);
    const rabbitDelivery = await rabbitChannel.get(queue, { noAck: false });
    assert.ok(embeddedDelivery);
    assert.ok(rabbitDelivery);
    assert.deepEqual([...embeddedDelivery.body], [...rabbitDelivery.content]);
    embeddedDelivery.acknowledge();
    rabbitChannel.ack(rabbitDelivery);
    assert.equal(embeddedChannel.deleteQueue(queue, { ifEmpty: true }).messageCount, 0);
    assert.equal((await rabbitChannel.deleteQueue(queue, { ifEmpty: true })).messageCount, 0);
    process.stdout.write('PASS default-exchange: queue-name routing\\n');
  }

  {
    const queue = `${prefix}.properties.q`;
    const payload = new TextEncoder().encode('all-basic-properties');
    const headers = new Map([
      ['attempt', field('uint8', 3)],
      ['region', field('longstr', 'eu-west')],
      ['tags', field('array', [field('longstr', 'alpha'), field('longstr', 'beta')])],
      ['meta', field('table', new Map([['count', field('uint16', 7)]]))]
    ]);
    const properties = {
      contentType: 'application/json',
      contentEncoding: 'utf-8',
      headers,
      deliveryMode: 2,
      priority: 5,
      correlationId: 'corr-17',
      replyTo: 'reply.queue',
      expiration: '60000',
      messageId: 'msg-17',
      timestamp: 1700000000n,
      type: 'invoice.created',
      userId: 'hyrx_ci',
      appId: 'hyrxwasm-differential',
      reserved: ''
    };
    embeddedChannel.declareQueue(queue);
    await rabbitChannel.assertQueue(queue, { durable: false, exclusive: false, autoDelete: false });
    embeddedChannel.publish('', queue, payload, { properties });
    rabbitChannel.publish('', queue, Buffer.from(payload), {
      ...properties, timestamp: Number(properties.timestamp), headers: {
        attempt: 3, region: 'eu-west', tags: ['alpha', 'beta'], meta: { count: 7 }
      }
    });
    await rabbitChannel.waitForConfirms();
    const embeddedDelivery = embeddedChannel.get(queue);
    const rabbitDelivery = await rabbitChannel.get(queue, { noAck: false });
    assert.ok(embeddedDelivery);
    assert.ok(rabbitDelivery);
    assert.deepEqual([...embeddedDelivery.body], [...rabbitDelivery.content]);
    for (const key of ['contentType', 'contentEncoding', 'deliveryMode', 'priority', 'correlationId',
      'replyTo', 'expiration', 'messageId', 'timestamp', 'type', 'userId', 'appId']) {
      if (key === 'timestamp') {
        assert.equal(BigInt(embeddedDelivery.properties[key]), BigInt(rabbitDelivery.properties[key]), key);
      } else {
        assert.equal(embeddedDelivery.properties[key], rabbitDelivery.properties[key], key);
      }
    }
    assert.equal(embeddedDelivery.properties.headers.get('attempt')?.value, rabbitDelivery.properties.headers.attempt);
    assert.equal(embeddedDelivery.properties.headers.get('region')?.value, rabbitDelivery.properties.headers.region);
    assert.deepEqual(
      embeddedDelivery.properties.headers.get('tags')?.value.map(item => item.value),
      rabbitDelivery.properties.headers.tags
    );
    assert.equal(
      embeddedDelivery.properties.headers.get('meta')?.value.get('count')?.value,
      rabbitDelivery.properties.headers.meta.count
    );
    embeddedDelivery.acknowledge();
    rabbitChannel.ack(rabbitDelivery);
    await embeddedChannel.deleteQueue(queue, { ifEmpty: true });
    await rabbitChannel.deleteQueue(queue, { ifEmpty: true });
    // AMQP 0-9-1 calls the final Basic property 'reserved' and requires it
    // to be empty. amqplib retains the legacy clusterId API name; RabbitMQ
    // does not expose the reserved slot on delivery, so compare its empty form.
    assert.equal(embeddedDelivery.properties.reserved, '');
    assert.equal(rabbitDelivery.properties.clusterId ?? '', '');
    process.stdout.write('PASS basic-properties: 13 active properties + reserved-empty field\\n');
  }

  {
    const exchange = `${prefix}.mandatory`;
    const payload = new TextEncoder().encode('mandatory-return-payload');
    embeddedChannel.declareExchange(exchange, 'direct');
    await rabbitChannel.assertExchange(exchange, 'direct', { durable: false, autoDelete: false });
    const embeddedResult = embeddedChannel.publish(exchange, 'no-binding', payload, { mandatory: true });
    const rabbitReturnPromise = new Promise(resolve => rabbitChannel.once('return', resolve));
    rabbitChannel.publish(exchange, 'no-binding', Buffer.from(payload), { mandatory: true });
    await rabbitChannel.waitForConfirms();
    const rabbitReturn = await rabbitReturnPromise;
    assert.equal(embeddedResult.returned.replyCode, rabbitReturn.fields.replyCode);
    assert.deepEqual([...embeddedResult.returned.body], [...rabbitReturn.content]);
    await embeddedChannel.deleteExchange(exchange);
    await rabbitChannel.deleteExchange(exchange);
    process.stdout.write('PASS mandatory-return: reply code and body\\n');
  }

  {
    const queue = `${prefix}.purge.q`;
    embeddedChannel.declareQueue(queue);
    await rabbitChannel.assertQueue(queue, { durable: false, exclusive: false, autoDelete: false });
    for (let i = 0; i < 3; i++) {
      embeddedChannel.publish('', queue, new Uint8Array([i]));
      rabbitChannel.publish('', queue, Buffer.from([i]));
    }
    await rabbitChannel.waitForConfirms();
    const embeddedPurged = embeddedChannel.purgeQueue(queue).messageCount;
    const rabbitPurged = (await rabbitChannel.purgeQueue(queue)).messageCount;
    assert.equal(embeddedPurged, rabbitPurged);
    await embeddedChannel.deleteQueue(queue);
    await rabbitChannel.deleteQueue(queue);
    process.stdout.write(`PASS queue-purge: ${embeddedPurged} ready messages\\n`);
  }


  // Compare asynchronous delivery, prefetch-count flow control, settlement,
  // reject/requeue redelivery and cancellation against RabbitMQ.
  {
    const queue = `${prefix}.consumer.q`;
    embeddedChannel.declareQueue(queue);
    await rabbitChannel.assertQueue(queue, { durable: false, exclusive: false, autoDelete: false });
    embeddedChannel.qos({ prefetchCount: 1, global: false });
    await rabbitChannel.prefetch(1, false);
    const { consumerTag } = embeddedChannel.consume(queue, { noAck: false });
    let resolveNextRabbit;
    const nextRabbitDelivery = () => new Promise(resolve => { resolveNextRabbit = resolve; });
    const rabbitConsumer = await rabbitChannel.consume(queue, message => {
      if (message && resolveNextRabbit) {
        const resolve = resolveNextRabbit;
        resolveNextRabbit = undefined;
        resolve(message);
      }
    }, { noAck: false });

    const firstRabbitPromise = nextRabbitDelivery();
    for (const body of ['consumer-one', 'consumer-two']) {
      const payload = new TextEncoder().encode(body);
      embeddedChannel.publish('', queue, payload);
      rabbitChannel.publish('', queue, Buffer.from(payload));
    }
    await rabbitChannel.waitForConfirms();
    const firstEmbedded = embeddedChannel.nextDelivery(consumerTag);
    const firstRabbit = await firstRabbitPromise;
    assert.ok(firstEmbedded);
    assert.equal(new TextDecoder().decode(firstEmbedded.body), firstRabbit.content.toString());
    assert.equal(embeddedChannel.nextDelivery(consumerTag), null, 'prefetch=1 must hold second embedded delivery');

    const secondRabbitPromise = nextRabbitDelivery();
    embeddedChannel.acknowledge(firstEmbedded.deliveryTag);
    rabbitChannel.ack(firstRabbit);
    const secondEmbedded = embeddedChannel.nextDelivery(consumerTag);
    const secondRabbit = await secondRabbitPromise;
    assert.ok(secondEmbedded);
    assert.equal(new TextDecoder().decode(secondEmbedded.body), secondRabbit.content.toString());

    const redeliveryRabbitPromise = nextRabbitDelivery();
    embeddedChannel.reject(secondEmbedded.deliveryTag, true);
    rabbitChannel.nack(secondRabbit, false, true);
    const redeliveredEmbedded = embeddedChannel.nextDelivery(consumerTag);
    const redeliveredRabbit = await redeliveryRabbitPromise;
    assert.ok(redeliveredEmbedded);
    assert.equal(redeliveredEmbedded.redelivered, true);
    assert.equal(redeliveredRabbit.fields.redelivered, true);
    assert.equal(new TextDecoder().decode(redeliveredEmbedded.body), redeliveredRabbit.content.toString());

    embeddedChannel.acknowledge(redeliveredEmbedded.deliveryTag);
    rabbitChannel.ack(redeliveredRabbit);
    embeddedChannel.cancel(consumerTag);
    await rabbitChannel.cancel(rabbitConsumer.consumerTag);
    await embeddedChannel.deleteQueue(queue, { ifEmpty: true });
    await rabbitChannel.deleteQueue(queue, { ifEmpty: true });
    process.stdout.write('PASS consumer-qos-settlement: prefetch, ack, reject/requeue, redelivery, cancel\\n');
  }


  {
    const queue = `${prefix}.noack.q`;
    embeddedChannel.declareQueue(queue);
    await rabbitChannel.assertQueue(queue, { durable: false, exclusive: false, autoDelete: false });
    assert.equal(embeddedChannel.get(queue), null, 'empty Basic.Get returns no delivery');
    assert.equal(await rabbitChannel.get(queue, { noAck: false }), false, 'empty RabbitMQ Basic.Get returns false');
    const { consumerTag } = embeddedChannel.consume(queue, { noAck: true });
    let resolveRabbit;
    const rabbitDeliveryPromise = new Promise(resolve => { resolveRabbit = resolve; });
    const rabbitConsumer = await rabbitChannel.consume(queue, message => {
      if (message) resolveRabbit(message);
    }, { noAck: true });
    const payload = new TextEncoder().encode('no-ack-delivery');
    embeddedChannel.publish('', queue, payload);
    rabbitChannel.publish('', queue, Buffer.from(payload));
    await rabbitChannel.waitForConfirms();
    const embeddedDelivery = embeddedChannel.nextDelivery(consumerTag);
    const rabbitDelivery = await rabbitDeliveryPromise;
    assert.ok(embeddedDelivery);
    assert.equal(new TextDecoder().decode(embeddedDelivery.body), rabbitDelivery.content.toString());
    assert.equal(embeddedChannel.purgeQueue(queue).messageCount, 0, 'embedded no-ack auto-settles');
    assert.equal((await rabbitChannel.purgeQueue(queue)).messageCount, 0, 'RabbitMQ no-ack auto-settles');
    embeddedChannel.cancel(consumerTag);
    await rabbitChannel.cancel(rabbitConsumer.consumerTag);
    await embeddedChannel.deleteQueue(queue, { ifEmpty: true });
    await rabbitChannel.deleteQueue(queue, { ifEmpty: true });
    process.stdout.write('PASS no-ack-and-get-empty: auto-settlement and empty-get semantics\\n');
  }


  // Final channel-isolation vector: same-connection channels must not share tags.
  // Fresh channels on the same connections must maintain independent delivery
  // tag sequences, as AMQP delivery tags are channel-scoped.
  {
    const embeddedA = embeddedConnection.createChannel();
    const embeddedB = embeddedConnection.createChannel();
    const rabbitA = await rabbitConnection.createConfirmChannel();
    const rabbitB = await rabbitConnection.createConfirmChannel();
    const queueA = `${prefix}.channel-a.q`;
    const queueB = `${prefix}.channel-b.q`;
    embeddedA.declareQueue(queueA);
    embeddedB.declareQueue(queueB);
    await rabbitA.assertQueue(queueA, { durable: false, exclusive: false, autoDelete: false });
    await rabbitB.assertQueue(queueB, { durable: false, exclusive: false, autoDelete: false });
    const payloadA = new TextEncoder().encode('channel-a');
    const payloadB = new TextEncoder().encode('channel-b');
    embeddedA.publish('', queueA, payloadA);
    embeddedB.publish('', queueB, payloadB);
    rabbitA.publish('', queueA, Buffer.from(payloadA));
    rabbitB.publish('', queueB, Buffer.from(payloadB));
    await Promise.all([rabbitA.waitForConfirms(), rabbitB.waitForConfirms()]);
    const embeddedDeliveryA = embeddedA.get(queueA);
    const embeddedDeliveryB = embeddedB.get(queueB);
    const rabbitDeliveryA = await rabbitA.get(queueA, { noAck: false });
    const rabbitDeliveryB = await rabbitB.get(queueB, { noAck: false });
    assert.ok(embeddedDeliveryA && embeddedDeliveryB && rabbitDeliveryA && rabbitDeliveryB);
    assert.equal(Number(embeddedDeliveryA.deliveryTag), 1);
    assert.equal(Number(embeddedDeliveryB.deliveryTag), 1);
    assert.equal(rabbitDeliveryA.fields.deliveryTag, 1);
    assert.equal(rabbitDeliveryB.fields.deliveryTag, 1);
    embeddedDeliveryA.acknowledge();
    embeddedDeliveryB.acknowledge();
    rabbitA.ack(rabbitDeliveryA);
    rabbitB.ack(rabbitDeliveryB);
    await embeddedA.deleteQueue(queueA, { ifEmpty: true });
    await embeddedB.deleteQueue(queueB, { ifEmpty: true });
    await rabbitA.deleteQueue(queueA, { ifEmpty: true });
    await rabbitB.deleteQueue(queueB, { ifEmpty: true });
    await embeddedA.close();
    await embeddedB.close();
    await rabbitA.close();
    await rabbitB.close();
    process.stdout.write('PASS channel-scope: independent delivery tags on two channels\\n');
  }

  // Predeclared exchanges are protected with ACCESS_REFUSED (403).
  {
    let embeddedError = null;
    try { embeddedChannel.deleteExchange('amq.direct'); } catch (error) { embeddedError = error; }
    assert.equal(embeddedError?.replyCode, 403, 'embedded built-in exchange deletion reply code');
    assert.equal(embeddedError?.classId, 40, 'embedded built-in exchange deletion class');
    assert.equal(embeddedError?.methodId, 20, 'embedded built-in exchange deletion method');

    // amqplib emits the channel exception as well as rejecting the promise.
    // Consume the event explicitly so the expected ACCESS_REFUSED is test data.
    rabbitChannel.on('error', () => {});
    const rabbitError = await rabbitChannel.deleteExchange('amq.direct').then(
      () => null,
      error => error
    );
    assert.ok(rabbitError, 'RabbitMQ must refuse deletion of its predeclared exchange');
    assert.ok(
      rabbitError.replyCode === 403 || rabbitError.code === 403 ||
        /403|ACCESS_REFUSED/i.test(String(rabbitError.message)),
      `RabbitMQ built-in exchange deletion must return ACCESS_REFUSED: ${rabbitError}`
    );
    process.stdout.write('PASS predeclared-exchange-delete: 403 ACCESS_REFUSED on both implementations\\n');
  }

  process.stdout.write('HYRXWASM_RABBITMQ_DIFFERENTIAL=PASS\\n');
} finally {
  try { await rabbitChannel.close(); } catch {}
  try { await rabbitConnection.close(); } catch {}
  embeddedConnection.close();
  engine.shutdown();
}
