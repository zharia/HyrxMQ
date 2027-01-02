import test from 'node:test';
import assert from 'node:assert/strict';
import {
  field, fieldTable, basicProperties, message, AMQPError, AMQP_REPLY,
  AMQPCapabilities
} from '../js/amqp_semantics.js';

test('field values preserve explicit AMQP numeric widths and signedness', () => {
  assert.deepEqual(field('int8', -128), { type: 'int8', value: -128 });
  assert.deepEqual(field('uint32', 0xffffffff), { type: 'uint32', value: 0xffffffff });
  assert.deepEqual(field('int64', -(1n << 63n)), { type: 'int64', value: -(1n << 63n) });
  assert.throws(() => field('uint8', -1), RangeError);
  assert.throws(() => field('int16', 32768), RangeError);
  assert.throws(() => field('uint64', 1), TypeError);
});

test('nested field tables and arrays retain typed values', () => {
  const nested = fieldTable({ enabled: field('bool', true) });
  const table = fieldTable({
    count: field('uint16', 7),
    nested: field('table', nested),
    values: field('array', [field('longstr', 'x'), field('void', null)])
  });
  assert.equal(table.get('count').type, 'uint16');
  assert.equal(table.get('nested').value.get('enabled').value, true);
  assert.equal(table.get('values').value[0].value, 'x');
  assert.throws(() => fieldTable({ count: 7 }), TypeError);
  assert.throws(() => field('array', [7]), TypeError);
});

test('basic properties validate protocol domains and retain typed headers', () => {
  const props = basicProperties({
    contentType: 'application/octet-stream',
    deliveryMode: 2,
    priority: 255,
    timestamp: 1700000000n,
    headers: { attempts: field('uint8', 3) }
  });
  assert.equal(props.deliveryMode, 2);
  assert.equal(props.headers.get('attempts').value, 3);
  assert.throws(() => basicProperties({ deliveryMode: 3 }), RangeError);
  assert.throws(() => basicProperties({ madeUp: true }), TypeError);
  assert.throws(() => basicProperties({ timestamp: 1 }), TypeError);
  assert.equal(basicProperties({ reserved: '' }).reserved, '');
  assert.throws(() => basicProperties({ reserved: 'cluster-a' }), /reserved Basic property must be empty/);
  assert.throws(() => basicProperties({ clusterId: 'cluster-a' }), /Unknown AMQP basic property/);
});

test('canonical messages defensively copy body bytes', () => {
  const source = new Uint8Array([1, 2, 3]);
  const msg = message({ body: source, routingKey: 'orders.created' });
  source[0] = 9;
  assert.deepEqual([...msg.body], [1, 2, 3]);
  assert.equal(msg.routingKey, 'orders.created');
  assert.throws(() => message({ body: 42 }), TypeError);
});

test('internal synchronous message construction can borrow a body view without changing the safe public default', () => {
  const source = new Uint8Array([4, 5, 6]);
  const borrowed = message({ body: source }, { copyBody: false });
  assert.equal(borrowed.body.buffer, source.buffer);
  assert.equal(borrowed.body.byteOffset, source.byteOffset);
  source[0] = 9;
  assert.deepEqual([...borrowed.body], [9, 5, 6]);
  const snapshot = message({ body: source });
  source[0] = 1;
  assert.deepEqual([...snapshot.body], [9, 5, 6]);
  assert.throws(() => message({ body: source }, { copyBody: 'false' }), TypeError);
});

test('AMQP errors preserve reply and scope metadata', () => {
  const error = new AMQPError(AMQP_REPLY.NOT_FOUND, 'queue not found', 50, 10);
  assert.equal(error.replyCode, 404);
  assert.equal(error.classId, 50);
  assert.equal(error.scope, 'channel');
  assert.equal(error.name, 'AMQPError');
});

test('capabilities default to embedded and fail closed for remote-only features', () => {
  const caps = new AMQPCapabilities();
  assert.equal(caps.embedded, true);
  assert.equal(caps.tcp, false);
  assert.equal(caps.websocket, false);
  assert.equal(caps.publisherConfirms, false);
  assert.equal(caps.mandatoryReturns, false);
  assert.equal(caps.typedFieldTables, false);
  assert.equal(caps.fieldTableCodec, true);
  assert.equal(caps.messageProperties, false);
  assert.equal(caps.headersExchange, false);
  assert.throws(() => { caps.websocket = true; }, TypeError);
});
