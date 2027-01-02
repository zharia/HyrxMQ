import test from 'node:test';
import assert from 'node:assert/strict';
import { field, fieldTable } from '../js/amqp_semantics.js';
import { encodeFieldTable, decodeFieldTable, encodeFieldArray, decodeFieldArray } from '../js/amqp_field_codec.js';

test('field-table wire codec round-trips AMQP scalar and compound types', () => {
  const source = fieldTable({
    signedByte: field('int8', -128),
    unsignedByte: field('uint8', 255),
    unsignedShort: field('uint16', 65535),
    signedLong: field('int64', -(1n << 63n)),
    singlePrecision: field('float32', 1.25),
    signed: field('int32', -2147483648),
    shortSigned: field('int16', -32768),
    unsigned: field('uint32', 0xffffffff),
    decimal: field('decimal', { scale: 2, value: -12345 }),
    ratio: field('float64', 3.141592653589793),
    enabled: field('bool', true),
    text: field('longstr', 'héllo'),
    binary: field('bytes', new Uint8Array([0, 255, 17])),
    instant: field('timestamp', 1700000000n),
    absent: field('void', null),
    list: field('array', [field('uint8', 4), field('longstr', 'v')]),
    nested: field('table', fieldTable({ ok: field('bool', true) }))
  });
  const decoded = decodeFieldTable(encodeFieldTable(source));
  assert.equal(decoded.get('signedByte').value, -128);
  assert.equal(decoded.get('unsignedByte').value, 255);
  assert.equal(decoded.get('unsignedShort').value, 65535);
  assert.equal(decoded.get('signedLong').value, -(1n << 63n));
  assert.equal(decoded.get('singlePrecision').value, 1.25);
  assert.equal(decoded.get('signed').value, -2147483648);
  assert.equal(decoded.get('shortSigned').value, -32768);
  assert.equal(decoded.get('unsigned').value, 0xffffffff);
  assert.deepEqual(decoded.get('decimal').value, { scale: 2, value: -12345 });
  assert.equal(decoded.get('ratio').value, 3.141592653589793);
  assert.equal(decoded.get('enabled').value, true);
  assert.equal(decoded.get('text').value, 'héllo');
  assert.deepEqual([...decoded.get('binary').value], [0, 255, 17]);
  assert.equal(decoded.get('instant').value, 1700000000n);
  assert.equal(decoded.get('absent').value, null);
  assert.equal(decoded.get('list').value[1].value, 'v');
  assert.equal(decoded.get('nested').value.get('ok').value, true);
});


test('nested AMQP field tables use one length prefix at each table level', () => {
  const nested = fieldTable({ ok: field('bool', true) });
  const outer = encodeFieldTable(new Map([['nested', field('table', nested)]]));
  // key length/key/tag, then exactly one nested table length and its entry.
  assert.deepEqual([...outer], [
    0, 0, 0, 17,
    6, 110, 101, 115, 116, 101, 100, 70,
    0, 0, 0, 5, 2, 111, 107, 116, 1
  ]);
  const decoded = decodeFieldTable(outer);
  assert.equal(decoded.get('nested').value.get('ok').value, true);
});

test('AMQP long-string field values preserve arbitrary binary octets', () => {
  const bytes = new Uint8Array([0, 255, 128, 65]);
  const table = new Map([['opaque', field('longstr', bytes)]]);
  const decoded = decodeFieldTable(encodeFieldTable(table));
  assert.deepEqual([...decoded.get('opaque').value], [0, 255, 128, 65]);
});

test('field arrays round-trip and reject unknown or malformed types', () => {
  const values = [field('int8', -2), field('float32', 1.25), field('longstr', 'payload')];
  const decoded = decodeFieldArray(encodeFieldArray(values));
  assert.deepEqual(decoded.map(v => v.value), [-2, 1.25, 'payload']);
  assert.throws(() => decodeFieldTable(new Uint8Array([0, 0, 0, 2, 1, 97])), /Truncated/);
  assert.throws(() => decodeFieldTable(new Uint8Array([0, 0, 0, 3, 1, 97, 0xff])), /Unknown AMQP field type/);
  assert.throws(() => decodeFieldTable(new Uint8Array([0, 0, 0, 6, 1, 120, 83, 0, 0, 0])), /Truncated/);
  assert.equal(decodeFieldTable(new Uint8Array([0, 0, 0, 10, 7, 98, 97, 100, 45, 107, 101, 121, 116, 1])).get('bad-key').value, true);
});


test('field-array encoding validates types and integer ranges before wire coercion', () => {
  assert.throws(() => encodeFieldArray([{ type: 'uint8', value: 256 }]), RangeError);
  assert.throws(() => encodeFieldArray([{ type: 'int8', value: 1.5 }]), RangeError);
  assert.throws(() => encodeFieldArray([{ type: 'bool', value: 1 }]), TypeError);
  assert.throws(() => encodeFieldArray([{ type: 'unknown', value: 1 }]), TypeError);
  assert.throws(() => encodeFieldArray([{ type: 'uint8' }]), TypeError);
  assert.throws(() => encodeFieldArray([{ type: 'array', value: [{ type: 'uint16', value: 65536 }] }]), RangeError);
});

test('RabbitMQ field tags use signed short s, signed long l, and long-string S', () => {
  const vector = encodeFieldTable(new Map([['a', field('int16', -1)]]));
  assert.deepEqual([...vector], [0, 0, 0, 5, 1, 97, 115, 255, 255]);
  const stringVector = encodeFieldTable(new Map([['b', field('longstr', 'x')]]));
  assert.deepEqual([...stringVector], [0, 0, 0, 8, 1, 98, 83, 0, 0, 0, 1, 120]);
  assert.equal(decodeFieldTable(encodeFieldTable(new Map([['bad-key', field('bool', true)]]))).get('bad-key').value, true);
});

test('field-table keys use AMQP short-string length and preserve NUL octets', () => {
  const maxKey = 'x'.repeat(255);
  assert.equal(decodeFieldTable(encodeFieldTable(new Map([[maxKey, field('bool', true)]]))).get(maxKey).value, true);
  assert.throws(() => encodeFieldTable(new Map([['x'.repeat(256), field('bool', true)]])), RangeError);
  assert.equal(decodeFieldTable(encodeFieldTable(new Map([[String.fromCharCode(0) + 'key', field('bool', true)]]))).get(String.fromCharCode(0) + 'key').value, true);
  const malformed = encodeFieldTable(new Map([['x', field('bool', true)]]));
  malformed[5] = 0xff;
  assert.throws(() => decodeFieldTable(malformed), /encoded data|UTF-8/i);
});
