import test from 'node:test';
import assert from 'node:assert/strict';
import { AMQPWebSocketTransport, AMQPWebSocketFrameStream, HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL } from '../js/amqp_websocket.js';
import { AMQP_FRAME, decodeFrame, encodeFrame, encodeProtocolHeader } from '../js/amqp_frame_codec.js';

class FakeWebSocket {
  static latest;
  constructor(url, protocols) {
    this.url = url;
    this.protocols = protocols;
    this.protocol = '';
    this.readyState = 0;
    this.sent = [];
    this.closeCode = null;
    FakeWebSocket.latest = this;
  }
  send(bytes) { this.sent.push(bytes); }
  close(code = 1000, reason = '') {
    this.closeCode = code;
    this.readyState = 3;
    this.onclose?.({ code, reason, wasClean: true });
  }
  open(protocol = HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL) {
    this.protocol = protocol;
    this.readyState = 1;
    this.onopen?.();
  }
  receive(data) { this.onmessage?.({ data }); }
}


test('Hyrx AMQP 0-9-1 WebSocket frame stream sends protocol header and exposes complete AMQP frames', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const stream = new AMQPWebSocketFrameStream(transport);
  const connected = stream.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connected;
  assert.deepEqual([...socket.sent[0]], [...encodeProtocolHeader()]);
  const outboundPayload = new Uint8Array([0, 10, 0, 10]);
  stream.sendFrame(AMQP_FRAME.METHOD, 0, outboundPayload);
  assert.deepEqual(decodeFrame(socket.sent[1]).payload, outboundPayload);
  let received;
  stream.onFrame(frame => { received = frame; });
  const inbound = encodeFrame(AMQP_FRAME.HEARTBEAT, 0);
  socket.receive(inbound.buffer);
  assert.equal(received.type, AMQP_FRAME.HEARTBEAT);
  stream.close();
  assert.equal(stream.state, 'closed');
});


test('AMQP frame stream schedules heartbeat frames at half the negotiated interval', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const stream = new AMQPWebSocketFrameStream(transport);
  const connected = stream.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connected;
  stream.startHeartbeat(1);
  await new Promise(resolve => setTimeout(resolve, 550));
  const heartbeat = decodeFrame(socket.sent.at(-1));
  assert.equal(heartbeat.type, AMQP_FRAME.HEARTBEAT);
  assert.equal(heartbeat.channel, 0);
  stream.close();
  assert.equal(stream.heartbeatTimer, null);

  const transport2 = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const stream2 = new AMQPWebSocketFrameStream(transport2);
  const connecting2 = stream2.connect();
  const socket2 = FakeWebSocket.latest;
  socket2.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connecting2;
  stream2.startHeartbeat(1);
  socket2.close();
  assert.equal(stream2.heartbeatTimer, null);
});



test('custom binding treats WebSocket message boundaries as arbitrary AMQP byte chunks', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const stream = new AMQPWebSocketFrameStream(transport);
  const connected = stream.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connected;
  const received = [];
  stream.onFrame(frame => received.push(frame));
  const first = encodeFrame(AMQP_FRAME.METHOD, 1, new Uint8Array([0, 10, 0, 10]));
  const second = encodeFrame(AMQP_FRAME.HEARTBEAT, 0);
  socket.receive(first.slice(0, 3).buffer);
  socket.receive(first.slice(3).buffer);
  const combined = new Uint8Array(second.length + first.length);
  combined.set(second, 0);
  combined.set(first, second.length);
  socket.receive(combined.buffer);
  assert.equal(received.length, 3);
  assert.equal(received[0].type, AMQP_FRAME.METHOD);
  assert.equal(received[1].type, AMQP_FRAME.HEARTBEAT);
  assert.equal(received[2].type, AMQP_FRAME.METHOD);
  assert.deepEqual([...received[2].payload], [0, 10, 0, 10]);
  stream.close();
});

test('AMQP heartbeat monitoring begins only after connection.open-ok', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const stream = new AMQPWebSocketFrameStream(transport);
  const connecting = stream.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connecting;
  stream.startHeartbeat(1);
  await new Promise(resolve => setTimeout(resolve, 2200));
  assert.equal(stream.state, 'open', 'monitoring must not time out before connection.open-ok');
  stream.startHeartbeatMonitoring();
  await new Promise(resolve => setTimeout(resolve, 2200));
  assert.equal(stream.state, 'closed', 'missing inbound heartbeats must time out after monitoring begins');
});

test('Hyrx AMQP 0-9-1 WebSocket transport requires secure URL and AMQP subprotocol', () => {
  assert.throws(() => new AMQPWebSocketTransport('ws://broker.example/ws', { WebSocketImpl: FakeWebSocket }), /requires wss/);
  assert.throws(() => new AMQPWebSocketTransport('wss://broker.example/ws', {
    WebSocketImpl: FakeWebSocket, protocols: ['json']
  }), /hyrx-amqp091/);
  assert.doesNotThrow(() => new AMQPWebSocketTransport('ws://localhost:8765/ws', {
    WebSocketImpl: FakeWebSocket, allowInsecureLocalhost: true
  }));
});

test('transport sends and receives binary AMQP payloads without JSON wrapping', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const connected = transport.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connected;
  const received = [];
  transport.onFrame(frame => received.push(frame));
  const payload = new Uint8Array([65, 77, 81, 80, 0, 0, 9, 1]);
  transport.send(payload);
  assert.equal(socket.sent[0], payload);
  socket.receive(payload.buffer);
  assert.deepEqual([...received[0]], [...payload]);
  assert.throws(() => transport.send('{"method":"publish"}'), /binary frames only/);
  transport.close();
  assert.equal(transport.state, 'closed');
});


test('transport maps reserved protocol close codes into the WebSocket application range', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const connecting = transport.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connecting;
  transport.close(1002, 'invalid AMQP frame stream');
  assert.equal(socket.closeCode, 4002);
});

test('transport rejects a server that does not negotiate hyrx-amqp091', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const connected = transport.connect();
  FakeWebSocket.latest.open('json');
  await assert.rejects(connected);
  assert.equal(transport.state, 'closed');
});

test('AMQP 1.0 amqp subprotocol is not accepted for the 0-9-1 binding', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const connected = transport.connect();
  FakeWebSocket.latest.open('amqp');
  await assert.rejects(connected);
  assert.equal(transport.state, 'closed');
  assert.throws(() => new AMQPWebSocketTransport('wss://broker.example/ws', {
    WebSocketImpl: FakeWebSocket, protocols: ['amqp']
  }), /hyrx-amqp091/);
});

test('text WebSocket messages are rejected as non-AMQP frames', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: FakeWebSocket });
  const connected = transport.connect();
  const socket = FakeWebSocket.latest;
  socket.open(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL);
  await connected;
  let error;
  transport.onFrame((frame, detail) => { if (detail?.error) error = detail.error; });
  socket.receive('not an AMQP frame');
  assert.ok(error instanceof TypeError);
  assert.equal(transport.state, 'closed');
});
