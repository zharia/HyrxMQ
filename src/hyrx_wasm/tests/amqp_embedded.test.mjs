import test from 'node:test';
import assert from 'node:assert/strict';
import { AMQPEmbeddedConnection } from '../js/amqp_embedded.js';
import { decodeBasicContentHeader } from '../js/amqp_content_header.js';
import { field } from '../js/amqp_semantics.js';

function fakeEngine() {
  const queues = new Set();
  const exchanges = new Set(['', 'amq.direct', 'amq.fanout', 'amq.topic', 'amq.headers']);
  const consumers = new Map();
  let nextConsumer = 1;
  let nextDelivery = 1;
  const deliveries = new Map();
  const publishCalls = new Map();
  let contentProperties = new Uint8Array(0);
  return {
    ready: true, queues, exchanges, consumers, deliveries, publishCalls,
    hasQueue: n => queues.has(n), hasExchange: n => exchanges.has(n),
    declareQueue: n => (queues.add(n), true),
    declareExchange: n => (exchanges.add(n), true),
    bindQueue: () => true, unbindQueue: () => true,
    deleteQueue: n => queues.delete(n) ? 0 : -1,
    deleteExchange: n => exchanges.delete(n) ? 0 : -1,
    getQueueDepth: () => 0,
    publish: (_routingKey, _body, _exchange, metadata = {}) => (contentProperties = metadata.contentProperties?.slice() ?? new Uint8Array(0), 1),
    publishToQueue: (_routingKey, _body, queue, metadata = {}) => {
      publishCalls.set(queue, (publishCalls.get(queue) ?? 0) + 1);
      contentProperties = metadata.contentProperties?.slice() ?? new Uint8Array(0);
      return 1;
    },
    publishToQueues(routingKey, body, names, metadata = {}) {
      if (!names.every(name => queues.has(name))) return 0;
      for (const name of names) this.publishToQueue(routingKey, body, name, metadata);
      return new Set(names).size;
    },
    consume: q => { const id = nextConsumer++; consumers.set(id, q); return id; },
    nextMessage: id => {
      if (!consumers.has(id)) return 0;
      const tag = nextDelivery++;
      deliveries.set(tag, true);
      return tag;
    },
    readPayload: () => new Uint8Array([1, 2]),
    readMetadata: () => ({ messageId: 0n, deliveryCount: 1, headers: new Map(), contentProperties: contentProperties.slice() }),
    acknowledge: (id, tag) => consumers.has(id) && deliveries.delete(tag),
    reject: (id, tag) => consumers.has(id) && deliveries.delete(tag),
    discard: (id, tag) => consumers.has(id) && deliveries.delete(tag),
    discard: (id, tag) => consumers.has(id) && deliveries.delete(tag),
    unregisterConsumer: id => consumers.delete(id),
    shutdown() {}
  };
}

test('embedded connection exposes offline channels and core topology operations', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  assert.equal(connection.capabilities.embedded, true);
  assert.equal(connection.capabilities.tcp, false);
  assert.equal(connection.capabilities.websocket, false);
  assert.equal(connection.capabilities.qosPrefetchSize, true);
  assert.equal(connection.capabilities.noLocal, false);
  assert.equal(connection.capabilities.transactions, false);
  assert.equal(channel.declareExchange('events', 'topic').exchange, 'events');
  assert.equal(channel.declareQueue('orders').queue, 'orders');
  assert.equal(channel.bindQueue('orders', 'events', 'orders.*'), true);
  assert.deepEqual(channel.publish('events', 'orders.created', 'body'), { routed: 1, returned: null, confirm: null });
  channel.close();
  connection.close();
  assert.equal(connection.closed, true);
});

test('predeclared AMQP exchanges cannot be deleted', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  for (const name of ['', 'amq.direct', 'amq.fanout', 'amq.topic', 'amq.headers']) {
    // A channel-scoped 403 closes that channel; use a fresh channel for each
    // predeclared exchange so every assertion observes the original error.
    const channel = connection.createChannel();
    assert.throws(() => channel.deleteExchange(name), error =>
      error.replyCode === 403 && error.classId === 40 && error.methodId === 20
    );
    assert.equal(channel.closed, true, 'channel-scoped access refusal closes only the offending channel');
    assert.equal(engine.hasExchange(name), true, `${name || '(default)'} remains present`);
  }
  connection.close();
});

test('embedded queue.purge removes ready messages and reports the purged count', () => {
  const engine = fakeEngine();
  engine.purgeQueue = () => 3;
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  assert.deepEqual(channel.purgeQueue('jobs'), { messageCount: 3 });
  engine.purgeQueue = () => -1;
  assert.throws(() => channel.purgeQueue('missing'), error => error.replyCode === 404);
  connection.close();
});


test('default-exchange binary publish uses the empty Basic header and confirm sequence', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('fast-default-route');
  const payload = new Uint8Array([1, 2]);
  channel.confirmSelect();
  const first = channel.publish('', 'fast-default-route', payload);
  const second = channel.publish('', 'fast-default-route', payload);
  assert.deepEqual(first, { routed: 1, returned: null, confirm: { sequence: 1n, ack: true } });
  assert.deepEqual(second, { routed: 1, returned: null, confirm: { sequence: 2n, ack: true } });
  const consumer = channel.consume('fast-default-route', { prefetch: 1 });
  const delivery = channel.nextDelivery(consumer.consumerTag);
  assert.ok(delivery);
  const content = decodeBasicContentHeader(delivery.metadata.contentProperties);
  assert.equal(content.bodySize, 2n);
  assert.deepEqual(content.properties, {});
  assert.equal(channel.acknowledge(delivery.deliveryTag), true);
  connection.close();
});

test('embedded default exchange is publish-only', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareQueue('default-route');
  assert.deepEqual(channel.publish('', 'default-route', 'body'), {
    routed: 1, returned: null, confirm: null
  });
  const declareError = connection.createChannel();
  assert.throws(() => declareError.declareExchange('', 'direct'), error => error.replyCode === 403);
  const bindError = connection.createChannel();
  assert.throws(() => bindError.bindQueue('default-route', '', 'default-route'), error => error.replyCode === 403);
  const unbindError = connection.createChannel();
  assert.throws(() => unbindError.unbindQueue('default-route', '', 'default-route'), error => error.replyCode === 403);
  connection.close();
});

test('embedded headers exchanges match typed field-table binding arguments', () => {
  const engine = fakeEngine();
  const routed = [];
  engine.publishToQueue = (_routingKey, _body, queue, metadata = {}) => {
    routed.push(queue);
    return 1;
  };
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('q-all');
  channel.declareQueue('q-any');
  channel.declareExchange('headers.events', 'headers');
  const allArgs = new Map([
    ['x-match', field('longstr', 'all')],
    ['format', field('longstr', 'json')],
    ['priority', field('uint8', 5)]
  ]);
  const anyArgs = new Map([
    ['x-match', field('longstr', 'any')],
    ['format', field('longstr', 'xml')],
    ['priority', field('uint8', 5)]
  ]);
  assert.equal(channel.bindQueue('q-all', 'headers.events', '', { arguments: allArgs }), true);
  assert.equal(channel.bindQueue('q-any', 'headers.events', '', { arguments: anyArgs }), true);
  assert.equal(channel.bindQueue('q-any', 'headers.events', '', { arguments: anyArgs }), true);
  assert.equal(channel.bindQueue('q-all', 'headers.events', '', { arguments: new Map([['x-match', field('longstr', 'any')], ['format', field('longstr', 'json')]]) }), true);
  const matched = channel.publish('headers.events', 'ignored', 'body', {
    properties: { headers: { format: field('longstr', 'json'), priority: field('uint8', 5) } }
  });
  assert.equal(matched.routed, 2);
  assert.deepEqual(routed, ['q-all', 'q-any']);
  routed.length = 0;
  const returned = channel.publish('headers.events', 'ignored', 'body', {
    mandatory: true,
    properties: { headers: { format: field('longstr', 'yaml'), priority: field('uint8', 3) } }
  });
  assert.equal(returned.routed, 0);
  assert.equal(returned.returned.replyCode, 312);
  assert.deepEqual(routed, []);
  assert.equal(channel.unbindQueue('q-any', 'headers.events', '', { arguments: anyArgs }), true);
  assert.throws(() => channel.unbindExchange('missing-destination', 'headers.events', '', {
    arguments: new Map([['x-match', field('longstr', 'all')]])
  }), error => error.replyCode === 540);
  connection.close();
});

test('embedded mandatory publish returns unroutable messages and publisher confirms ack synchronously', () => {
  const engine = fakeEngine();
  engine.publish = () => 0;
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareExchange('events', 'direct');
  channel.confirmSelect();
  const result = channel.publish('events', 'missing.route', 'payload', {
    mandatory: true,
    properties: { contentType: 'text/plain' }
  });
  assert.equal(result.routed, 0);
  assert.equal(result.returned.replyCode, 312);
  assert.equal(result.returned.exchange, 'events');
  assert.equal(new TextDecoder().decode(result.returned.body), 'payload');
  assert.deepEqual(result.confirm, { sequence: 1n, ack: true });
  assert.equal(channel.waitForConfirms(), true);
  connection.close();
});

test('non-mandatory unroutable publish is silently discarded', () => {
  const engine = fakeEngine();
  engine.publish = () => 0;
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareExchange('events', 'direct');
  assert.deepEqual(channel.publish('events', 'unroutable.key', 'body'), { routed: 0, returned: null, confirm: null });
  assert.equal(channel.closed, false);
  connection.close();
});

test('AMQP Basic content properties and typed headers survive embedded publish and delivery', () => {
  const engine = fakeEngine();
  engine.readPayload = () => new TextEncoder().encode('payload');
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('property-q');
  const { consumerTag } = channel.consume('property-q');
  channel.declareExchange('events', 'direct');
  channel.bindQueue('property-q', 'events', 'property.created');
  channel.publish('events', 'property.created', 'payload', {
    properties: {
      contentType: 'application/json',
      deliveryMode: 2,
      priority: 7,
      messageId: 'message-42',
      headers: { retry: field('uint8', 3), source: field('longstr', 'worker-a') }
    }
  });
  const delivery = channel.nextDelivery(consumerTag);
  assert.equal(delivery.properties.contentType, 'application/json');
  assert.equal(delivery.properties.deliveryMode, 2);
  assert.equal(delivery.properties.priority, 7);
  assert.equal(delivery.properties.messageId, 'message-42');
  assert.equal(delivery.properties.headers.get('retry').value, 3);
  assert.equal(delivery.properties.headers.get('source').value, 'worker-a');
  connection.close();
});


test('embedded basic.recover(false) redelivers to the original consumer with a new tag', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('recover-q');
  const { consumerTag } = channel.consume('recover-q');
  const first = channel.nextDelivery(consumerTag);
  assert.equal(first.redelivered, false);
  assert.equal(channel.recover(false), true);
  assert.equal(channel.pendingDeliveries.has(first.deliveryTag), false,
    'recover(false) invalidates the prior delivery tag before redelivery');
  const second = channel.nextDelivery(consumerTag);
  assert.equal(second.redelivered, true);
  assert.notEqual(second.deliveryTag, first.deliveryTag);
  assert.equal(channel.acknowledge(second.deliveryTag), true);
  connection.close();
});



test('embedded transaction methods fail closed and match the advertised capability', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  assert.equal(connection.capabilities.transactions, false);
  const channel = connection.createChannel();
  assert.throws(() => channel.txSelect(), error =>
    error.replyCode === 540 && error.classId === 90 && error.methodId === 10);
  assert.equal(channel.closed, true);
  connection.close();
});

test('embedded no-local is explicitly rejected instead of silently ignored', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareQueue('no-local-q');
  assert.throws(() => channel.consume('no-local-q', { noLocal: true }),
    error => error.replyCode === 540);
  assert.equal(channel.closed, true);
  connection.close();
});

test('basic.recover(false) requeues basic.get deliveries because there is no consumer recipient', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('get-recover-q');
  const first = channel.get('get-recover-q');
  assert.ok(first);
  assert.equal(channel.recover(false), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  assert.equal(engine.deliveries.size, 0);
  connection.close();
});

test('embedded byte-based QoS defers additional deliveries while outstanding bytes exceed the limit', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('qos-size-q');
  channel.qos({ prefetchSize: 3, prefetchCount: 0 });
  const { consumerTag } = channel.consume('qos-size-q');
  const first = channel.nextDelivery(consumerTag);
  assert.ok(first);
  assert.equal(first.body.byteLength, 2);
  assert.equal(channel.nextDelivery(consumerTag), null,
    'a second two-byte message must be deferred while two bytes remain outstanding under a three-byte limit');
  assert.equal(channel.pendingDeliveries.size, 1);
  channel.acknowledge(first.deliveryTag);
  const next = channel.nextDelivery(consumerTag);
  assert.ok(next);
  connection.close();
});

test('embedded durable flags are accepted as volatile metadata, not persistence guarantees', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  assert.equal(channel.declareExchange('durable-x', 'direct', { durable: true }).exchange, 'durable-x');
  assert.equal(channel.declareQueue('durable-q', { durable: true }).queue, 'durable-q');
  assert.equal(engine.hasQueue('durable-q'), true);
  assert.equal(channel.closed, false);
  connection.close();
});



test('embedded exchange equivalence, if-unused deletion and auto-delete lifecycle', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('exchange-q');
  channel.declareExchange('volatile-auto', 'direct', { durable: true, autoDelete: true });
  assert.equal(channel.declareExchange('volatile-auto', 'direct', { durable: true, autoDelete: true }).exchange, 'volatile-auto');
  assert.throws(() => channel.declareExchange('volatile-auto', 'direct', { durable: false, autoDelete: true }),
    error => error.replyCode === 406);
  assert.equal(channel.closed, true);

  const active = connection.createChannel();
  active.declareQueue('exchange-q');
  active.declareExchange('used-exchange', 'direct');
  active.bindQueue('exchange-q', 'used-exchange', 'key');
  assert.throws(() => active.deleteExchange('used-exchange', { ifUnused: true }),
    error => error.replyCode === 406);
  assert.equal(active.closed, true);

  const lifecycle = connection.createChannel();
  lifecycle.declareQueue('auto-exchange-q');
  lifecycle.declareExchange('auto-exchange', 'topic', { autoDelete: true, internal: true });
  lifecycle.bindQueue('auto-exchange-q', 'auto-exchange', 'key.*');
  assert.throws(() => lifecycle.publish('auto-exchange', 'key.one', 'blocked'),
    error => error.replyCode === 403);
  assert.equal(lifecycle.closed, true);

  const finalChannel = connection.createChannel();
  finalChannel.declareQueue('auto-exchange-q');
  finalChannel.declareExchange('auto-exchange', 'topic', { autoDelete: true, internal: true });
  finalChannel.unbindQueue('auto-exchange-q', 'auto-exchange', 'key.*');
  assert.equal(engine.hasExchange('auto-exchange'), false);
  connection.close();
});


test('queue deletion unregisters engine consumers and clears cross-channel deliveries', () => {
  const engine = fakeEngine();
  const ownerConnection = new AMQPEmbeddedConnection(engine);
  const owner = ownerConnection.createChannel();
  owner.declareQueue('shared-delete');
  const consumerChannel = ownerConnection.createChannel();
  const tag = consumerChannel.consume('shared-delete').consumerTag;
  assert.equal(engine.consumers.size, 1);

  const delivery = consumerChannel.nextDelivery(tag);
  assert.ok(delivery);
  assert.equal(consumerChannel.pendingDeliveries.size, 1);

  const deletingConnection = new AMQPEmbeddedConnection(engine);
  const deletingChannel = deletingConnection.createChannel();
  deletingChannel.deleteQueue('shared-delete');
  assert.equal(engine.queues.has('shared-delete'), false);
  assert.equal(engine.consumers.size, 0);
  assert.equal(consumerChannel.consumers.size, 0);
  assert.equal(consumerChannel.pendingDeliveries.size, 0);
  assert.throws(() => consumerChannel.nextDelivery(tag), error => error.replyCode === 404);
  deletingConnection.close();
  ownerConnection.close();
});

test('embedded generated queues, exclusive ownership and connection cleanup', () => {
  const engine = fakeEngine();
  const ownerConnection = new AMQPEmbeddedConnection(engine);
  const owner = ownerConnection.createChannel();
  const generated = owner.declareQueue();
  assert.match(generated.queue, /^hyrx\.gen-/);
  assert.equal(engine.hasQueue(generated.queue), true);
  owner.declareQueue('exclusive-owned', { exclusive: true });

  const otherConnection = new AMQPEmbeddedConnection(engine);
  const other = otherConnection.createChannel();
  assert.throws(() => other.declareQueue('exclusive-owned', { passive: true }),
    error => error.replyCode === 405);
  assert.equal(other.closed, true);
  otherConnection.close();
  ownerConnection.close();
  assert.equal(engine.hasQueue('exclusive-owned'), false);
  assert.equal(engine.hasQueue(generated.queue), true,
    'non-exclusive generated queues remain until explicitly deleted');
});



test('embedded exchange-to-exchange and alternate-exchange routing are recursive and cycle-safe', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('e2e-q');
  channel.declareExchange('source', 'direct');
  channel.declareExchange('destination', 'fanout');
  channel.bindQueue('e2e-q', 'destination', '');
  assert.equal(channel.bindExchange('destination', 'source', 'route'), true);
  assert.equal(channel.publish('source', 'route', 'through-e2e').routed, 1);
  assert.throws(() => channel.bindExchange('source', 'destination', ''),
    error => error.replyCode === 406);
  const deleteCheck = connection.createChannel();
  assert.throws(() => deleteCheck.deleteExchange('destination', { ifUnused: true }),
    error => error.replyCode === 406);

  const fallback = connection.createChannel();
  fallback.declareQueue('alternate-q');
  fallback.declareExchange('fallback', 'direct');
  fallback.bindQueue('alternate-q', 'fallback', 'unmatched.key');
  fallback.declareExchange('primary', 'topic', {
    arguments: new Map([['alternate-exchange', field('longstr', 'fallback')]])
  });
  const routed = fallback.publish('primary', 'unmatched.key', 'via-alternate', { mandatory: true });
  assert.equal(routed.routed, 1);
  assert.equal(routed.returned, null);
  connection.close();
});

test('exclusive queue access is restricted to its declaring logical connection', () => {
  const engine = fakeEngine();
  const ownerConnection = new AMQPEmbeddedConnection(engine);
  const owner = ownerConnection.createChannel();
  owner.declareQueue('locked-q', { exclusive: true });
  owner.declareExchange('events', 'direct');
  owner.bindQueue('locked-q', 'events', 'locked');

  const contenderConnection = new AMQPEmbeddedConnection(engine);
  const attempts = [
    channel => channel.declareQueue('locked-q', { passive: true }),
    channel => channel.bindQueue('locked-q', 'events', 'other'),
    channel => channel.unbindQueue('locked-q', 'events', 'locked'),
    channel => channel.purgeQueue('locked-q'),
    channel => channel.deleteQueue('locked-q'),
    channel => channel.consume('locked-q'),
    channel => channel.get('locked-q'),
    channel => channel.publish('', 'locked-q', 'blocked')
  ];
  for (const attempt of attempts) {
    const channel = contenderConnection.createChannel();
    assert.throws(() => attempt(channel), error => error.replyCode === 405);
    assert.equal(channel.closed, true);
  }
  assert.equal(engine.hasQueue('locked-q'), true);
  contenderConnection.close();
  ownerConnection.close();
  assert.equal(engine.hasQueue('locked-q'), false);
});

test('embedded auto-delete queues are removed after their last consumer leaves', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('auto-q', { autoDelete: true });
  assert.equal(engine.hasQueue('auto-q'), true);
  const { consumerTag } = channel.consume('auto-q');
  assert.equal(channel.cancel(consumerTag), true);
  assert.equal(engine.hasQueue('auto-q'), false);
  connection.close();
});

test('embedded queue declaration equivalence and delete preconditions are enforced', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const declare = connection.createChannel();
  declare.declareQueue('equivalent', { durable: true });
  assert.equal(declare.declareQueue('equivalent', { durable: true }).queue, 'equivalent');
  assert.throws(() => declare.declareQueue('equivalent', { durable: false }),
    error => error.replyCode === 406);
  assert.equal(declare.closed, true);

  const unused = connection.createChannel();
  unused.declareQueue('unused-check');
  const consumer = unused.consume('unused-check').consumerTag;
  assert.throws(() => unused.deleteQueue('unused-check', { ifUnused: true }),
    error => error.replyCode === 406);
  assert.equal(engine.hasQueue('unused-check'), true);
  assert.equal(unused.closed, true);

  const empty = connection.createChannel();
  empty.declareQueue('empty-check');
  const emptyConsumer = empty.consume('empty-check').consumerTag;
  empty.nextDelivery(emptyConsumer);
  assert.throws(() => empty.deleteQueue('empty-check', { ifEmpty: true }),
    error => error.replyCode === 406);
  assert.equal(engine.hasQueue('empty-check'), true);
  assert.equal(empty.closed, true);
  connection.close();
});

test('typed field-table arguments are rejected rather than silently ignored', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  assert.throws(() => channel.declareQueue('arg-q', {
    arguments: new Map([['x-max-length', { type: 'uint32', value: 10 }]])
  }), error => error.replyCode === 540);
  assert.equal(channel.closed, true);
  connection.close();
});

test('embedded no-ack deliveries settle automatically and exclusive consumers are enforced', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareQueue('jobs');
  const { consumerTag } = channel.consume('jobs', { noAck: true });
  const delivery = channel.nextDelivery(consumerTag);
  assert.equal(delivery.deliveryTag, 1n);
  assert.equal(channel.pendingDeliveries.size, 0);
  assert.throws(() => delivery.acknowledge(), error => error.replyCode === 406);
  const exclusiveConnection = new AMQPEmbeddedConnection(fakeEngine());
  const owner = exclusiveConnection.createChannel();
  const contender = exclusiveConnection.createChannel();
  owner.declareQueue('exclusive-q');
  owner.consume('exclusive-q', { exclusive: true });
  assert.throws(() => contender.consume('exclusive-q'), error => error.replyCode === 405);
  assert.equal(owner.closed, false);
  owner.cancel([...owner.consumers.keys()][0]);
  const next = exclusiveConnection.createChannel();
  assert.ok(next.consume('exclusive-q').consumerTag);
  exclusiveConnection.close();
  connection.close();
});

test('embedded delivery tags are channel-scoped and multiple acknowledgement spans consumers', () => {
  const engine = fakeEngine();
  engine.nextMessage = (() => { let tag = 100n; return consumerId => {
    const value = tag++;
    engine.deliveries.set(value, true);
    return value;
  }; })();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('one');
  channel.declareQueue('two');
  const one = channel.consume('one').consumerTag;
  const two = channel.consume('two').consumerTag;
  const d1 = channel.nextDelivery(one);
  const d2 = channel.nextDelivery(two);
  assert.equal(d1.deliveryTag, 1n);
  assert.equal(d2.deliveryTag, 2n);
  assert.equal(channel.acknowledge(2n, { multiple: true }), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  channel.nextDelivery(one);
  channel.nextDelivery(two);
  assert.equal(channel.negativeAcknowledge(4n, { multiple: true, requeue: true }), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  channel.nextDelivery(one);
  assert.equal(channel.recover(true), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  channel.nextDelivery(one);
  channel.nextDelivery(two);
  assert.equal(channel.acknowledge(0n, { multiple: true }), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  connection.close();
});

test('embedded reject and basic.nack support discard without requeue', () => {
  const engine = fakeEngine();
  let discarded = 0;
  engine.discard = () => { discarded++; return true; };
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('discard-q');
  const consumerTag = channel.consume('discard-q').consumerTag;
  const first = channel.nextDelivery(consumerTag);
  assert.equal(channel.reject(consumerTag, first.deliveryTag, false), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  channel.nextDelivery(consumerTag);
  channel.nextDelivery(consumerTag);
  assert.equal(channel.negativeAcknowledge(0n, { multiple: true, requeue: false }), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  assert.equal(discarded, 3);
  connection.close();
});

test('embedded QoS enforces per-consumer and channel-global prefetch counts', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareQueue('q1');
  channel.declareQueue('q2');
  channel.qos({ prefetchCount: 1 });
  const c1 = channel.consume('q1').consumerTag;
  const c2 = channel.consume('q2').consumerTag;
  const first = channel.nextDelivery(c1);
  assert.ok(first);
  assert.equal(channel.nextDelivery(c1), null);
  assert.ok(channel.nextDelivery(c2));
  channel.acknowledge(first.deliveryTag);
  assert.ok(channel.nextDelivery(c1));

  const globalConnection = new AMQPEmbeddedConnection(fakeEngine());
  const globalChannel = globalConnection.createChannel();
  globalChannel.declareQueue('g1');
  globalChannel.declareQueue('g2');
  globalChannel.qos({ prefetchCount: 1, global: true });
  const g1 = globalChannel.consume('g1').consumerTag;
  const g2 = globalChannel.consume('g2').consumerTag;
  const outstanding = globalChannel.nextDelivery(g1);
  assert.equal(globalChannel.nextDelivery(g2), null);
  globalChannel.acknowledge(outstanding.deliveryTag);
  assert.ok(globalChannel.nextDelivery(g2));
  globalConnection.close();
  connection.close();
});

test('embedded basic.get returns a delivery and settles its temporary consumer', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('get-q');
  const delivery = channel.get('get-q');
  assert.equal(delivery.deliveryTag, 1n);
  assert.deepEqual([...delivery.body], [1, 2]);
  assert.equal(channel.pendingDeliveries.size, 1);
  assert.equal(channel.acknowledge(delivery.deliveryTag), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  assert.equal(channel.temporaryConsumers.size, 0);
  const noAckDelivery = channel.get('get-q', { noAck: true });
  assert.equal(noAckDelivery.deliveryTag, 2n);
  assert.equal(channel.pendingDeliveries.size, 0);
  engine.nextMessage = () => 0;
  assert.equal(channel.get('get-q'), null);
  connection.close();
});

test('consumer delivery settlement is scoped to its registered consumer', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareQueue('jobs');
  const { consumerTag } = channel.consume('jobs');
  const delivery = channel.nextDelivery(consumerTag);
  assert.deepEqual([...delivery.body], [1, 2]);
  assert.equal(delivery.acknowledge(), true);
  assert.equal(channel.nextDelivery(consumerTag).deliveryTag, 2n);
  assert.equal(channel.cancel(consumerTag), true);
  assert.throws(() => channel.nextDelivery(consumerTag), error => error.replyCode === 404);
  connection.close();
});


test('embedded Basic.Reject and RabbitMQ Basic.Nack discard when requeue is false', () => {
  const engine = fakeEngine();
  let discarded = 0;
  engine.discard = (id, tag) => {
    if (!engine.consumers.has(id) || !engine.deliveries.delete(tag)) return false;
    discarded++;
    return true;
  };
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareQueue('discard-q');
  const consumerTag = channel.consume('discard-q').consumerTag;
  const rejected = channel.nextDelivery(consumerTag);
  assert.equal(channel.reject(rejected.deliveryTag, false), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  const nacked = channel.nextDelivery(consumerTag);
  assert.equal(channel.negativeAcknowledge(nacked.deliveryTag, { requeue: false }), true);
  assert.equal(channel.pendingDeliveries.size, 0);
  assert.equal(discarded, 2);
  connection.close();
});

test('exchange redeclaration rejects inequivalent or unknown topology', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareExchange('events', 'topic');
  assert.equal(channel.declareExchange('events', 'topic').exchange, 'events');
  const second = connection.createChannel();
  assert.equal(second.declareExchange('events', 'topic').exchange, 'events');
  assert.throws(() => second.declareExchange('events', 'fanout'),
    error => error.replyCode === 406);
  assert.equal(second.closed, true);
  assert.equal(channel.closed, false);
  connection.close();
});

test('empty queue deletion and zero-valued exchange deletion are successful', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  channel.declareQueue('empty');
  channel.declareExchange('temporary');
  assert.deepEqual(channel.deleteQueue('empty'), { messageCount: 0 });
  assert.equal(channel.deleteExchange('temporary'), true);
  assert.throws(() => channel.deleteExchange('amq.headers'), error => error.replyCode === 403);
  connection.close();
});

test('embedded AMQP error contract preserves reply scope and failing method identity', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const expectError = (operation, replyCode, classId, methodId, scope = 'channel') => {
    assert.throws(operation, error => {
      assert.equal(error.name, 'AMQPError');
      assert.equal(error.replyCode, replyCode);
      assert.equal(error.classId, classId);
      assert.equal(error.methodId, methodId);
      assert.equal(error.scope, scope);
      return true;
    });
  };
  const passive = connection.createChannel();
  expectError(() => passive.declareQueue('missing', { passive: true }), 404, 50, 10);
  assert.equal(passive.closed, true);
  const argumentsChannel = connection.createChannel();
  expectError(() => argumentsChannel.declareQueue('arg-q', {
    arguments: new Map([['x-custom', field('longstr', 'unsupported')]])
  }), 540, 50, 10);
  assert.equal(argumentsChannel.closed, true);
  const equivalent = connection.createChannel();
  equivalent.declareQueue('equivalent-error-q');
  expectError(() => equivalent.declareQueue('equivalent-error-q', { durable: true }), 406, 50, 10);
  assert.equal(equivalent.closed, true);
  const defaultBinding = connection.createChannel();
  defaultBinding.declareQueue('default-binding-error-q');
  expectError(() => defaultBinding.bindQueue('default-binding-error-q', '', 'key'), 403, 50, 20);
  assert.equal(defaultBinding.closed, true);
  const qos = connection.createChannel();
  expectError(() => qos.qos({ prefetchCount: 65536 }), 406, 60, 10);
  assert.equal(qos.closed, true);
  const cancel = connection.createChannel();
  expectError(() => cancel.cancel('unknown-consumer'), 404, 60, 30);
  assert.equal(cancel.closed, true);
  const acknowledgement = connection.createChannel();
  expectError(() => acknowledgement.acknowledge(999), 406, 60, 80);
  assert.equal(acknowledgement.closed, true);
  const transaction = connection.createChannel();
  expectError(() => transaction.txSelect(), 540, 90, 10);
  assert.equal(transaction.closed, true);
  const localValidation = connection.createChannel();
  assert.throws(() => localValidation.publish('', 'missing', new Uint8Array([1]), {
    properties: { priority: 256 }
  }), RangeError);
  assert.equal(localValidation.closed, false,
    'host-language value validation is not a broker channel exception');
  connection.close();
  expectError(() => connection.createChannel(), 320, 0, 0, 'connection');
});


test('fanout routing deduplicates bindings and commits the full destination set', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  const exchange = 'fanout-conformance';
  channel.declareExchange(exchange, 'fanout');
  const queues = Array.from({ length: 64 }, (_, index) => `fanout-q-${index}`);
  for (const queue of queues) {
    channel.declareQueue(queue);
    channel.bindQueue(queue, exchange, '');
  }
  // A repeated binding to the same queue must not create a duplicate route.
  channel.bindQueue(queues[0], exchange, '');
  const result = channel.publish(exchange, 'ignored', new Uint8Array([1, 2, 3]));
  assert.equal(result.routed, queues.length);
  for (const queue of queues) assert.equal(engine.publishCalls.get(queue), 1, queue);
  connection.close();
});

test('multi-queue publish preflights every destination before mutating any queue', () => {
  const engine = fakeEngine();
  const connection = new AMQPEmbeddedConnection(engine);
  const channel = connection.createChannel();
  channel.declareExchange('atomic-fanout', 'fanout');
  channel.declareQueue('atomic-a');
  channel.declareQueue('atomic-b');
  channel.bindQueue('atomic-a', 'atomic-fanout', '');
  channel.bindQueue('atomic-b', 'atomic-fanout', '');
  engine.queues.delete('atomic-b');
  const result = channel.publish('atomic-fanout', '', new Uint8Array([7]));
  assert.equal(result.routed, 0);
  assert.equal(engine.publishCalls.get('atomic-a') ?? 0, 0);
  connection.close();
});


test('predeclared exchange deletion fails with AMQP ACCESS_REFUSED and preserves the exchange', () => {
  const connection = new AMQPEmbeddedConnection(fakeEngine());
  const channel = connection.createChannel();
  assert.throws(() => channel.deleteExchange('amq.direct'), error =>
    error.replyCode === 403 && error.classId === 40 && error.methodId === 20);
  assert.equal(channel.exchangeTypes.get('amq.direct'), 'direct');
  const missingChannel = connection.createChannel();
  assert.throws(() => missingChannel.deleteExchange('missing.exchange'), error =>
    error.replyCode === 404 && error.classId === 40 && error.methodId === 20);
  connection.close();
});
