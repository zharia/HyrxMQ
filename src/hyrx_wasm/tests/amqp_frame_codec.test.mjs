import test from 'node:test';
import assert from 'node:assert/strict';
import {
  AMQP_FRAME, AMQPFrameParser, encodeFrame, decodeFrame,
  encodeProtocolHeader, validateProtocolHeader
} from '../js/amqp_frame_codec.js';

test('AMQP 0-9-1 protocol header uses the correct protocol identifier and version', () => {
  const header = encodeProtocolHeader();
  assert.deepEqual([...header], [0x41, 0x4d, 0x51, 0x50, 0, 0, 9, 1]);
  assert.equal(validateProtocolHeader(header), true);
  assert.throws(() => validateProtocolHeader(new Uint8Array(8)), /protocol header/);
});

test('AMQP frame codec encodes and decodes network-order frame headers', () => {
  const frame = encodeFrame(AMQP_FRAME.METHOD, 0x1234, new Uint8Array([1, 2, 3]));
  assert.deepEqual([...frame], [1, 0x12, 0x34, 0, 0, 0, 3, 1, 2, 3, 0xce]);
  const decoded = decodeFrame(frame);
  assert.equal(decoded.type, AMQP_FRAME.METHOD);
  assert.equal(decoded.channel, 0x1234);
  assert.deepEqual([...decoded.payload], [1, 2, 3]);
});

test('incremental parser handles fragmentation and multiple coalesced frames', () => {
  const first = encodeFrame(AMQP_FRAME.METHOD, 1, new Uint8Array([10, 11]));
  const second = encodeFrame(AMQP_FRAME.HEARTBEAT, 0);
  const joined = new Uint8Array(first.length + second.length);
  joined.set(first); joined.set(second, first.length);
  const parser = new AMQPFrameParser();
  assert.deepEqual(parser.push(joined.subarray(0, 4)), []);
  const frames = parser.push(joined.subarray(4));
  assert.equal(frames.length, 2);
  assert.deepEqual([...frames[0].payload], [10, 11]);
  assert.equal(frames[1].type, AMQP_FRAME.HEARTBEAT);
  assert.equal(parser.push(new Uint8Array(0)).length, 0);
});

test('frame codec rejects invalid types, terminators, heartbeat shape and oversize frames', () => {
  assert.throws(() => encodeFrame(7, 0), /frame type/);
  assert.throws(() => encodeFrame(AMQP_FRAME.HEARTBEAT, 1), /heartbeat/);
  const badEnd = encodeFrame(AMQP_FRAME.BODY, 1, new Uint8Array([1]));
  badEnd[badEnd.length - 1] = 0;
  assert.throws(() => decodeFrame(badEnd), /frame-end/);
  assert.throws(() => encodeFrame(AMQP_FRAME.BODY, 1, new Uint8Array(9), 16), /frame-max/);
  const parser = new AMQPFrameParser({ frameMax: 16 });
  assert.throws(() => parser.push(new Uint8Array([3, 0, 1, 0, 0, 0, 20])), /frame-max/);
});
