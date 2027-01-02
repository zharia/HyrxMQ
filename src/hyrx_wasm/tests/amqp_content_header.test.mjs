import test from 'node:test';
import assert from 'node:assert/strict';
import { field } from '../js/amqp_semantics.js';
import { encodeBasicContentHeader, decodeBasicContentHeader } from '../js/amqp_content_header.js';

test('Basic content header encodes the AMQP class, weight, body size and property flags', () => {
  assert.deepEqual([...encodeBasicContentHeader({}, 0n)],
    [0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
  const bytes = encodeBasicContentHeader({ contentType: 'text/plain' }, 0x0102030405060708n);
  assert.equal(bytes[0], 0);
  assert.equal(bytes[1], 60);
  assert.equal(bytes[12], 0x80);
  assert.deepEqual(decodeBasicContentHeader(bytes), {
    bodySize: 0x0102030405060708n,
    properties: { contentType: 'text/plain' }
  });
});

test('Basic content properties round-trip strings, field tables, numeric flags and timestamps', () => {
  const properties = {
    contentType: 'application/octet-stream',
    contentEncoding: 'identity',
    headers: { retry: field('uint8', 3), origin: field('longstr', 'worker-a') },
    deliveryMode: 2,
    priority: 9,
    correlationId: 'corr-1',
    replyTo: 'reply-q',
    expiration: '30000',
    messageId: 'msg-1',
    timestamp: 1700000000n,
    type: 'job',
    userId: 'service',
    appId: 'hyrx',
    reserved: ''
  };
  const decoded = decodeBasicContentHeader(encodeBasicContentHeader(properties, 123n));
  assert.equal(decoded.bodySize, 123n);
  assert.equal(decoded.properties.contentType, properties.contentType);
  assert.equal(decoded.properties.deliveryMode, 2);
  assert.equal(decoded.properties.priority, 9);
  assert.equal(decoded.properties.timestamp, 1700000000n);
  assert.equal(decoded.properties.headers.get('retry').value, 3);
  assert.equal(decoded.properties.headers.get('origin').value, 'worker-a');
  assert.equal(decoded.properties.reserved, '');
});

test('empty Basic content headers decode compactly from offset views', () => {
  const bytes = encodeBasicContentHeader({}, 0x0102030405060708n);
  assert.equal(bytes.byteLength, 14);
  const padded = new Uint8Array(16);
  padded.set(bytes, 1);
  const decoded = decodeBasicContentHeader(padded.subarray(1, 15));
  assert.equal(decoded.bodySize, 0x0102030405060708n);
  assert.deepEqual(decoded.properties, {});
  assert.equal(Object.isFrozen(decoded.properties), true);
});

test('Basic content header rejects wrong class, nonzero weight, continuation flags and truncation', () => {
  const base = encodeBasicContentHeader({}, 0n);
  const wrongClass = base.slice(); wrongClass[1] = 61;
  assert.throws(() => decodeBasicContentHeader(wrongClass), /class 60/);
  const wrongWeight = base.slice(); wrongWeight[3] = 1;
  assert.throws(() => decodeBasicContentHeader(wrongWeight), /weight/);
  const continuation = base.slice(); continuation[13] = 1;
  assert.throws(() => decodeBasicContentHeader(continuation), /continuation/);
  assert.throws(() => decodeBasicContentHeader(base.subarray(0, 8)), /Truncated/);
});
