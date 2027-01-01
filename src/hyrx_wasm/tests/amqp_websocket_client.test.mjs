import test from 'node:test';
import assert from 'node:assert/strict';
import { AMQPWebSocketTransport } from '../js/amqp_websocket.js';
import { AMQPWebSocketClient } from '../js/amqp_websocket_client.js';
import { AMQP_FRAME, encodeFrame, decodeFrame } from '../js/amqp_frame_codec.js';
import { encodeFieldTable } from '../js/amqp_field_codec.js';

class Writer {
  constructor() { this.bytes = []; }
  u8(v) { this.bytes.push(v & 255); }
  u16(v) { this.u8(v >>> 8); this.u8(v); }
  u32(v) { this.u8(v >>> 24); this.u8(v >>> 16); this.u8(v >>> 8); this.u8(v); }
  shortstr(s) { const b = new TextEncoder().encode(s); this.u8(b.length); this.bytes.push(...b); }
  longstr(s) { const b = new TextEncoder().encode(s); this.u32(b.length); this.bytes.push(...b); }
  raw(b) { this.bytes.push(...b); }
  result() { return Uint8Array.from(this.bytes); }
}
function method(classId, methodId, fields) {
  const w = new Writer(); w.u16(classId); w.u16(methodId); fields?.(w); return w.result();
}

class BrokerSocket {
  static latest;
  constructor(url, protocols, { mechanisms = 'PLAIN AMQPLAIN' } = {}) {
    this.url = url; this.protocols = protocols; this.protocol = '';
    this.readyState = 0; this.sent = []; this.mechanisms = mechanisms;
    BrokerSocket.latest = this;
  }
  open() { this.protocol = 'amqp'; this.readyState = 1; this.onopen?.(); }
  serverSend(frame) { this.onmessage?.({ data: frame.buffer.slice(frame.byteOffset, frame.byteOffset + frame.byteLength) }); }
  send(data) {
    const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
    this.sent.push(bytes.slice());
    if (bytes.length === 8 && bytes[0] === 0x41) {
      const start = method(10, 10, w => {
        w.u8(0); w.u8(9); w.raw(encodeFieldTable(new Map()));
        w.longstr(this.mechanisms); w.longstr('en_US en_GB');
      });
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, start));
      return;
    }
    const frame = decodeFrame(bytes);
    if (frame.type !== AMQP_FRAME.METHOD) return;
    const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
    const classId = view.getUint16(0, false);
    const methodId = view.getUint16(2, false);
    if (classId === 10 && methodId === 11) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, method(10, 30, w => {
        w.u16(16); w.u32(131072); w.u16(30);
      })));
    } else if (classId === 10 && methodId === 40) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, method(10, 41, w => w.shortstr('localhost'))));
    } else if (classId === 20 && methodId === 10) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(20, 11, w => w.longstr(''))));
    } else if (classId === 10 && methodId === 50) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, method(10, 51)));
    }
  }
  close(code = 1000, reason = '') {
    this.readyState = 3;
    this.onclose?.({ code, reason, wasClean: true });
  }
}

test('WebSocket client negotiates AMQP 0-9-1 connection and opens a channel', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, {
    username: 'guest', password: 'guest', virtualHost: '/', heartbeat: 30
  });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  const result = await connecting;
  assert.equal(client.state, 'open');
  assert.equal(result.channelMax, 16);
  assert.equal(result.frameMax, 131072);
  assert.equal(result.heartbeat, 30);
  assert.equal(result.knownHosts, 'localhost');
  assert.equal(await client.openChannel(1), 1);
  assert.equal(client.channels.has(1), true);
  await client.close();
  assert.equal(client.state, 'closed');

  const methods = socket.sent.slice(1).map(bytes => {
    const frame = decodeFrame(bytes);
    return [new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(0, false),
      new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(2, false)];
  });
  assert.deepEqual(methods, [[10, 11], [10, 31], [10, 40], [20, 10], [10, 50]]);
});

test('WebSocket client refuses a server without SASL PLAIN', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { mechanisms: 'AMQPLAIN' }); }
  }});
  const client = new AMQPWebSocketClient(transport, { username: 'u', password: 'p' });
  const connecting = client.connect();
  BrokerSocket.latest.open();
  await assert.rejects(connecting, /does not offer SASL PLAIN/);
  assert.equal(client.state, 'failed');
});
