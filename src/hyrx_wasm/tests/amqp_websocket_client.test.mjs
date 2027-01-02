import test from 'node:test';
import assert from 'node:assert/strict';
import { AMQPWebSocketTransport, HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL } from '../js/amqp_websocket.js';
import { AMQPWebSocketClient } from '../js/amqp_websocket_client.js';
import { AMQP_FRAME, encodeFrame, decodeFrame } from '../js/amqp_frame_codec.js';
import { encodeFieldTable } from '../js/amqp_field_codec.js';
import { encodeBasicContentHeader, decodeBasicContentHeader } from '../js/amqp_content_header.js';

class Writer {
  constructor() { this.bytes = []; }
  u8(v) { this.bytes.push(v & 255); }
  u16(v) { this.u8(v >>> 8); this.u8(v); }
  u32(v) { this.u8(v >>> 24); this.u8(v >>> 16); this.u8(v >>> 8); this.u8(v); }
  u64(v) { const n = BigInt(v); for (let i = 7; i >= 0; i--) this.u8(Number(n >> BigInt(i * 8) & 255n)); }
  shortstr(s) { const b = new TextEncoder().encode(s); this.u8(b.length); this.bytes.push(...b); }
  longstr(s) { const b = new TextEncoder().encode(s); this.u32(b.length); this.bytes.push(...b); }
  raw(b) { this.bytes.push(...b); }
  result() { return Uint8Array.from(this.bytes); }
}
function method(classId, methodId, fields) {
  const w = new Writer(); w.u16(classId); w.u16(methodId); fields?.(w); return w.result();
}
function sentMethod(socket, classId, methodId) {
  return socket.sent.slice(1).map(bytes => decodeFrame(bytes)).find(frame => {
    if (frame.type !== AMQP_FRAME.METHOD || frame.payload.length < 4) return false;
    const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
    return view.getUint16(0, false) === classId && view.getUint16(2, false) === methodId;
  });
}
function methodNoWait(payload, classId, methodId) {
  let offset = 4;
  const skipShort = () => { const length = payload[offset++]; offset += length; };
  if (classId === 40 && methodId === 10) { offset += 2; skipShort(); skipShort(); return (payload[offset] & 16) !== 0; }
  if (classId === 40 && methodId === 20) { offset += 2; skipShort(); return (payload[offset] & 2) !== 0; }
  if (classId === 40 && (methodId === 30 || methodId === 40)) { offset += 2; skipShort(); skipShort(); skipShort(); return (payload[offset] & 1) !== 0; }
  if (classId === 50 && methodId === 10) { offset += 2; skipShort(); return (payload[offset] & 16) !== 0; }
  if (classId === 50 && methodId === 20) { offset += 2; skipShort(); skipShort(); skipShort(); return (payload[offset] & 1) !== 0; }
  if (classId === 50 && methodId === 30) { offset += 2; skipShort(); return (payload[offset] & 1) !== 0; }
  if (classId === 50 && methodId === 40) { offset += 2; skipShort(); return (payload[offset] & 4) !== 0; }
  return false;
}

class BrokerSocket {
  static latest;
  constructor(url, protocols, { mechanisms = 'PLAIN AMQPLAIN', getEmpty = false, getEmptyReserved = '', closeOnQueueDeclare = false, dispatchToChannel2 = false, sendCancelOnConsume = false, malformedStartTable = false, ignoreNoWait = false } = {}) {
    this.url = url; this.protocols = protocols; this.protocol = '';
    this.readyState = 0; this.sent = []; this.serverFrames = []; this.mechanisms = mechanisms; this.getEmpty = getEmpty; this.getEmptyReserved = getEmptyReserved; this.closeOnQueueDeclare = closeOnQueueDeclare; this.dispatchToChannel2 = dispatchToChannel2; this.sendCancelOnConsume = sendCancelOnConsume; this.malformedStartTable = malformedStartTable; this.ignoreNoWait = ignoreNoWait; this.pendingConfirm = false; this.confirmMode = false; this.pendingReturn = null; this.pendingHeader = null;
    BrokerSocket.latest = this;
  }
  open() { this.protocol = HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL; this.readyState = 1; this.onopen?.(); }
  serverSend(frame) { this.serverFrames.push(frame.slice()); this.onmessage?.({ data: frame.buffer.slice(frame.byteOffset, frame.byteOffset + frame.byteLength) }); }
  send(data) {
    const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
    this.sent.push(bytes.slice());
    if (bytes.length === 8 && bytes[0] === 0x41) {
      const start = method(10, 10, w => {
        w.u8(0); w.u8(9);
        if (this.malformedStartTable) w.u32(0xffffffff);
        else w.raw(encodeFieldTable(new Map()));
        w.longstr(this.mechanisms); w.longstr('en_US en_GB');
      });
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, start));
      return;
    }
    const frame = decodeFrame(bytes);
    if (frame.type === AMQP_FRAME.HEADER) { this.pendingHeader = frame.payload.slice(); return; }
    if (frame.type === AMQP_FRAME.BODY) {
      if (this.pendingReturn) {
        const returned = this.pendingReturn; this.pendingReturn = null;
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 50, w => {
          w.u16(312); w.shortstr('NO_ROUTE'); w.shortstr(returned.exchange); w.shortstr(returned.routingKey);
        })));
        this.serverSend(encodeFrame(AMQP_FRAME.HEADER, frame.channel, this.pendingHeader));
        this.serverSend(encodeFrame(AMQP_FRAME.BODY, frame.channel, frame.payload));
      }
      if (this.pendingConfirm) {
        this.pendingConfirm = false;
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 80, w => { w.u64(0n); w.u8(1); })));
      }
      return;
    }
    if (frame.type !== AMQP_FRAME.METHOD) return;
    const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
    const classId = view.getUint16(0, false);
    const methodId = view.getUint16(2, false);
    if (this.ignoreNoWait && methodNoWait(frame.payload, classId, methodId)) return;
    if (classId === 85 && methodId === 10) {
      this.confirmMode = true;
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(85, 11)));
    } else if (classId === 90 && methodId === 10) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(90, 11)));
    } else if (classId === 90 && methodId === 20) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(90, 21)));
    } else if (classId === 90 && methodId === 30) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(90, 31)));
    } else if (classId === 60 && methodId === 40) {
      const payload = frame.payload;
      let offset = 6;
      const exchangeLength = payload[offset++];
      const exchange = new TextDecoder().decode(payload.subarray(offset, offset + exchangeLength));
      offset += exchangeLength;
      const routingLength = payload[offset++];
      const routingKey = new TextDecoder().decode(payload.subarray(offset, offset + routingLength));
      offset += routingLength;
      const flags = payload[offset];
      if (flags & 1) this.pendingReturn = { exchange, routingKey };
      this.pendingConfirm = this.confirmMode;
    } else if (classId === 10 && methodId === 11) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, method(10, 30, w => {
        w.u16(16); w.u32(131072); w.u16(30);
      })));
    } else if (classId === 10 && methodId === 40) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 0, method(10, 41, w => w.shortstr('localhost'))));
    } else if (classId === 20 && methodId === 10) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(20, 11, w => w.longstr(''))));
    } else if (classId === 20 && methodId === 40) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(20, 41)));
    } else if (classId === 40 && methodId === 10) {
      if (this.dispatchToChannel2 && frame.channel === 1) {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, 2, method(60, 60, w => {
          w.shortstr('consumer-2'); w.u64(22n); w.u8(0); w.shortstr('events'); w.shortstr('interleaved');
        })));
        this.serverSend(encodeFrame(AMQP_FRAME.HEADER, 2, encodeBasicContentHeader({ contentType: 'text/plain' }, 5n)));
        this.serverSend(encodeFrame(AMQP_FRAME.BODY, 2, new TextEncoder().encode('other')));
      }
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(40, 11)));
    } else if (classId === 40 && methodId === 20) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(40, 21)));
    } else if (classId === 40 && methodId === 30) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(40, 31)));
    } else if (classId === 40 && methodId === 40) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(40, 51)));
    } else if (classId === 50 && methodId === 10) {
      if (this.closeOnQueueDeclare) {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(20, 40, w => {
          w.u16(404); w.shortstr('NOT_FOUND'); w.u16(50); w.u16(10);
        })));
      } else {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(50, 11, w => {
          w.shortstr('generated-q'); w.u32(0); w.u32(0);
        })));
      }
    } else if (classId === 50 && methodId === 20) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(50, 21)));
    } else if (classId === 50 && methodId === 30) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(50, 31, w => w.u32(0))));
    } else if (classId === 50 && methodId === 50) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(50, 51)));
    } else if (classId === 50 && methodId === 40) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(50, 41, w => w.u32(0))));
    } else if (classId === 60 && methodId === 10) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 11)));
    } else if (classId === 60 && methodId === 110) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 111)));
    } else if (classId === 60 && methodId === 100) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 101)));
    } else if (classId === 60 && methodId === 20) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 21, w => w.shortstr('consumer-1'))));
      if (this.sendCancelOnConsume) {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 30, w => {
          w.shortstr('consumer-1'); w.u8(0);
        })));
      }
      if (!this.sendCancelOnConsume) {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 60, w => {
          w.shortstr('consumer-1'); w.u64(9n); w.u8(1); w.shortstr('events'); w.shortstr('events.created');
        })));
        this.serverSend(encodeFrame(AMQP_FRAME.HEADER, frame.channel,
          encodeBasicContentHeader({ contentType: 'text/plain' }, 5n)));
        this.serverSend(encodeFrame(AMQP_FRAME.BODY, frame.channel, new TextEncoder().encode('hello')));
      }
    } else if (classId === 60 && methodId === 30) {
      this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 31, w => w.shortstr('consumer-1'))));
    } else if (classId === 60 && methodId === 70) {
      if (this.getEmpty) {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 72, w => w.shortstr(this.getEmptyReserved))));
      } else {
        this.serverSend(encodeFrame(AMQP_FRAME.METHOD, frame.channel, method(60, 71, w => {
          w.u64(7n); w.u8(0); w.shortstr('events'); w.shortstr('events.created'); w.u32(0);
        })));
        this.serverSend(encodeFrame(AMQP_FRAME.HEADER, frame.channel,
          encodeBasicContentHeader({ contentType: 'text/plain', priority: 3 }, 5n)));
        this.serverSend(encodeFrame(AMQP_FRAME.BODY, frame.channel, new TextEncoder().encode('hello')));
      }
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
  const tuneOk = socket.sent.slice(1).map(bytes => decodeFrame(bytes)).find(frame =>
    frame.type === AMQP_FRAME.METHOD && frame.channel === 0 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(0, false) === 10 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(2, false) === 31);
  assert.ok(tuneOk);
  const tuneFields = new DataView(tuneOk.payload.buffer, tuneOk.payload.byteOffset + 4, tuneOk.payload.byteLength - 4);
  assert.equal(tuneFields.getUint16(0, false), 16);
  assert.equal(tuneFields.getUint32(2, false), 131072);
  assert.equal(tuneFields.getUint16(6, false), 30);
  const channel = await client.openChannel(1);
  assert.equal(channel.id, 1);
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


test('WebSocket channel encodes topology, Basic publish and settlement methods', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);

  assert.deepEqual(await channel.declareExchange('events', 'topic', { durable: true }), { exchange: 'events' });
  assert.deepEqual(await channel.declareQueue('', { exclusive: true }), {
    queue: 'generated-q', messageCount: 0, consumerCount: 0
  });
  assert.equal(await channel.bindQueue('generated-q', 'events', 'events.created'), true);
  assert.equal(await channel.bindExchange('archive', 'events', 'events.created'), true);
  assert.equal(await channel.unbindExchange('archive', 'events', 'events.created'), true);
  assert.equal(await channel.unbindQueue('generated-q', 'events', 'events.created'), true);
  assert.deepEqual(await channel.purgeQueue('generated-q'), { messageCount: 0 });
  assert.deepEqual(await channel.deleteQueue('generated-q'), { messageCount: 0 });
  assert.equal(await channel.deleteExchange('events'), true);
  const exchangeDeclare = sentMethod(socket, 40, 10).payload;
  assert.equal(exchangeDeclare[4], 0); assert.equal(exchangeDeclare[5], 0);
  assert.equal(exchangeDeclare[6], 6, 'exchange.declare reserved-1 is a uint16');
  const queueDeclare = sentMethod(socket, 50, 10).payload;
  assert.equal(queueDeclare[4], 0); assert.equal(queueDeclare[5], 0);
  assert.equal(queueDeclare[6], 0); assert.equal(queueDeclare[7], 4);
  const queueBind = sentMethod(socket, 50, 20).payload;
  assert.equal(queueBind[4], 0); assert.equal(queueBind[5], 0);
  assert.equal(queueBind[6], 'generated-q'.length);
  const exchangeBind = sentMethod(socket, 40, 30).payload;
  assert.equal(exchangeBind[4], 0); assert.equal(exchangeBind[5], 0);
  assert.equal(exchangeBind[6], 'archive'.length);
  const exchangeUnbind = sentMethod(socket, 40, 40).payload;
  assert.equal(exchangeUnbind[4], 0); assert.equal(exchangeUnbind[5], 0);
  assert.equal(exchangeUnbind[6], 'archive'.length);
  const queuePurge = sentMethod(socket, 50, 30).payload;
  assert.equal(queuePurge[4], 0); assert.equal(queuePurge[5], 0);
  assert.equal(queuePurge[6], 'generated-q'.length);
  const queueDelete = sentMethod(socket, 50, 40).payload;
  assert.equal(queueDelete[4], 0); assert.equal(queueDelete[5], 0);
  assert.equal(queueDelete[6], 'generated-q'.length);
  assert.equal(await channel.cancel('consumer-1'), 'consumer-1');
  assert.throws(() => channel.acknowledge(-1n), RangeError);
  channel.acknowledge(1n);
  channel.reject(2n, false);
  const beforeInvalidPublish = socket.sent.length;
  assert.throws(() => channel.publish('events', 'events.created', 'bad', {
    properties: { priority: 256 }
  }), RangeError);
  assert.equal(socket.sent.length, beforeInvalidPublish,
    'invalid content properties must not leave a dangling Basic.Publish method frame');
  assert.deepEqual(channel.publish('events', 'events.created', 'hello', {
    properties: { contentType: 'text/plain', priority: 4 }
  }), { sent: true, bytes: 5, sequence: null });

  const frames = socket.sent.slice(-3).map(bytes => decodeFrame(bytes));
  assert.equal(frames[0].type, AMQP_FRAME.METHOD);
  assert.equal(frames[1].type, AMQP_FRAME.HEADER);
  assert.equal(frames[2].type, AMQP_FRAME.BODY);
  const header = decodeBasicContentHeader(frames[1].payload);
  assert.equal(header.bodySize, 5n);
  assert.equal(header.properties.contentType, 'text/plain');
  assert.deepEqual([...frames[2].payload], [...new TextEncoder().encode('hello')]);
  assert.ok(socket.serverFrames.every(bytes => decodeFrame(bytes).type === AMQP_FRAME.METHOD),
    'the mock broker must not send unsolicited content frames in this topology-only scenario');

  await channel.close();
  await client.close();
  assert.equal(channel.state, 'closed');
});


test('WebSocket channel implements basic.get and assembles AMQP content frames', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  const delivery = await channel.get('jobs');
  const getFrame = sentMethod(socket, 60, 70).payload;
  assert.equal(getFrame[4], 0); assert.equal(getFrame[5], 0);
  assert.equal(getFrame[6], 4, 'basic.get reserved-1 is a uint16');
  assert.equal(delivery.deliveryTag, 7n);
  assert.equal(delivery.exchange, 'events');
  assert.equal(delivery.routingKey, 'events.created');
  assert.equal(delivery.properties.contentType, 'text/plain');
  assert.equal(delivery.properties.priority, 3);
  assert.equal(new TextDecoder().decode(delivery.body), 'hello');
  channel.acknowledge(delivery.deliveryTag);
  await channel.close();
  await client.close();
});

test('WebSocket basic.get returns null for basic.get-empty', async () => {
  const EmptyBroker = class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { getEmpty: true }); }
  };
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: EmptyBroker });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  EmptyBroker.latest.open();
  await connecting;
  const channel = await client.openChannel(1);
  assert.equal(await channel.get('empty-q'), null);
  await channel.close();
  await client.close();
});


test('WebSocket channel registers consumers and assembles basic.deliver frames', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  assert.equal(await channel.qos({ prefetchCount: 5, global: false }), true);
  assert.equal(await channel.consume('jobs'), 'consumer-1');
  const consumeFrame = sentMethod(socket, 60, 20).payload;
  assert.equal(consumeFrame[4], 0); assert.equal(consumeFrame[5], 0);
  assert.equal(consumeFrame[6], 4, 'basic.consume reserved-1 is a uint16');
  const delivery = await channel.nextDelivery();
  assert.equal(delivery.consumerTag, 'consumer-1');
  assert.equal(delivery.deliveryTag, 9n);
  assert.equal(delivery.redelivered, true);
  assert.equal(delivery.exchange, 'events');
  assert.equal(delivery.routingKey, 'events.created');
  assert.equal(delivery.properties.contentType, 'text/plain');
  assert.equal(new TextDecoder().decode(delivery.body), 'hello');
  channel.acknowledge(delivery.deliveryTag);
  channel.negativeAcknowledge(10n, { multiple: true, requeue: false });
  await channel.recover(true);
  await channel.cancel('consumer-1');
  await channel.close();
  await client.close();
});


test('WebSocket channel supports publisher confirms and AMQP transactions', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  await channel.confirmSelect();
  const published = channel.publish('events', 'events.confirmed', 'hello');
  assert.equal(published.sequence, 1n);
  assert.equal(await channel.waitForConfirm(published.sequence), true);
  assert.equal(await channel.waitForConfirm(published.sequence), true,
    'a consumed confirmation remains queryable');
  assert.equal(await channel.waitForConfirms(), true);
  await assert.rejects(channel.txSelect(), /mutually exclusive/);
  await channel.close();
  await client.close();

  const txTransport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const txClient = new AMQPWebSocketClient(txTransport, { username: 'guest', password: 'guest' });
  const txConnecting = txClient.connect();
  BrokerSocket.latest.open();
  await txConnecting;
  const txChannel = await txClient.openChannel(1);
  await txChannel.txSelect();
  await assert.rejects(txChannel.confirmSelect(), /mutually exclusive/);
  await txChannel.txCommit();
  await txChannel.txRollback();
  await txChannel.close();
  await txClient.close();
});


test('WebSocket channel returns mandatory unroutable publishes with original content', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  await channel.confirmSelect();
  const published = channel.publish('events', 'missing.route', 'hello', {
    mandatory: true, properties: { contentType: 'text/plain' }
  });
  assert.equal(await channel.waitForConfirm(published.sequence), true);
  const returned = await channel.nextReturn();
  assert.equal(returned.replyCode, 312);
  assert.equal(returned.replyText, 'NO_ROUTE');
  assert.equal(returned.exchange, 'events');
  assert.equal(returned.routingKey, 'missing.route');
  assert.equal(new TextDecoder().decode(returned.body), 'hello');
  assert.equal(returned.properties.contentType, 'text/plain');
  await channel.close();
  await client.close();
});


test('WebSocket client acknowledges broker channel.close and preserves channel error scope', async () => {
  const ClosingBroker = class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { closeOnQueueDeclare: true }); }
  };
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: ClosingBroker });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = ClosingBroker.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  await assert.rejects(channel.declareQueue('missing'), error => error.replyCode === 404 && error.scope === 'channel');
  assert.equal(channel.state, 'closed');
  assert.equal(client.state, 'open');
  const closeOk = socket.sent.slice(1).map(bytes => decodeFrame(bytes)).some(frame =>
    frame.type === AMQP_FRAME.METHOD && frame.channel === 1 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(0, false) === 20 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(2, false) === 41);
  assert.equal(closeOk, true);
  await client.close();
});


test('WebSocket client isolates interleaved asynchronous frames by channel', async () => {
  const InterleavingBroker = class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { dispatchToChannel2: true }); }
  };
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: InterleavingBroker });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = InterleavingBroker.latest;
  socket.open();
  await connecting;
  const first = await client.openChannel(1);
  const second = await client.openChannel(2);
  await first.declareExchange('events', 'topic');
  const delivery = await second.nextDelivery();
  assert.equal(delivery.consumerTag, 'consumer-2');
  assert.equal(delivery.deliveryTag, 22n);
  assert.equal(delivery.routingKey, 'interleaved');
  assert.equal(new TextDecoder().decode(delivery.body), 'other');
  await second.close();
  await first.close();
  await client.close();
});


test('WebSocket asynchronous method dispatch is channel-scoped and handles broker basic.cancel', async () => {
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: BrokerSocket });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = BrokerSocket.latest;
  socket.open();
  await connecting;
  const channelOne = await client.openChannel(1);
  const channelTwo = await client.openChannel(2);
  channelOne.consumerTags.add('consumer-one');
  channelTwo.consumerTags.add('consumer-two');
  const waitingTwo = channelTwo.nextCancel();
  socket.serverSend(encodeFrame(AMQP_FRAME.METHOD, 1, method(60, 30, w => {
    w.shortstr('consumer-one'); w.u8(0);
  })));
  socket.serverSend(encodeFrame(AMQP_FRAME.METHOD, 2, method(60, 30, w => {
    w.shortstr('consumer-two'); w.u8(0);
  })));
  assert.equal(await waitingTwo, 'consumer-two');
  assert.equal(await channelOne.nextCancel(), 'consumer-one');
  assert.equal(channelOne.consumerTags.size, 0);
  assert.equal(channelTwo.consumerTags.size, 0);
  const cancelOk = socket.sent.slice(1).map(bytes => decodeFrame(bytes)).filter(frame =>
    frame.type === AMQP_FRAME.METHOD && frame.channel > 0 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(0, false) === 60 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(2, false) === 31);
  assert.equal(cancelOk.length, 2);
  await client.close();
});


test('WebSocket channel surfaces broker-initiated basic.cancel independently', async () => {
  const CancelBroker = class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { sendCancelOnConsume: true }); }
  };
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: CancelBroker });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = CancelBroker.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  assert.equal(await channel.consume('jobs'), 'consumer-1');
  const cancellation = await channel.nextCancel();
  assert.equal(cancellation, 'consumer-1');
  assert.equal(channel.consumerTags.has('consumer-1'), false);
  const cancelOkSent = socket.sent.slice(1).map(bytes => decodeFrame(bytes)).some(frame =>
    frame.type === AMQP_FRAME.METHOD && frame.channel === 1 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(0, false) === 60 &&
    new DataView(frame.payload.buffer, frame.payload.byteOffset).getUint16(2, false) === 31);
  assert.equal(cancelOkSent, true);
  await channel.close();
  await client.close();
});


test('WebSocket client rejects oversized peer field-table length before allocation', async () => {
  const MalformedBroker = class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { malformedStartTable: true }); }
  };
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: MalformedBroker });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  MalformedBroker.latest.open();
  await assert.rejects(connecting, /Truncated AMQP method payload/);
  assert.equal(client.state, 'failed');
});


test('WebSocket channel encodes no-wait flags and does not await synchronous AMQP replies', async () => {
  const NoWaitBroker = class extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { ignoreNoWait: true }); }
  };
  const transport = new AMQPWebSocketTransport('wss://broker.example/ws', { WebSocketImpl: NoWaitBroker });
  const client = new AMQPWebSocketClient(transport, { username: 'guest', password: 'guest' });
  const connecting = client.connect();
  const socket = NoWaitBroker.latest;
  socket.open();
  await connecting;
  const channel = await client.openChannel(1);
  assert.deepEqual(await channel.declareExchange('nw-ex', 'direct', { noWait: true }), { exchange: 'nw-ex' });
  assert.deepEqual(await channel.declareQueue('nw-q', { noWait: true }), { queue: 'nw-q' });
  assert.equal(await channel.bindQueue('nw-q', 'nw-ex', 'key', { noWait: true }), true);
  assert.equal(await channel.purgeQueue('nw-q', { noWait: true }), true);
  assert.equal(await channel.deleteQueue('nw-q', { noWait: true }), true);
  assert.equal(await channel.deleteExchange('nw-ex', { noWait: true }), true);
  assert.equal(await channel.bindExchange('archive', 'nw-ex', 'key', { noWait: true }), true);
  assert.equal(await channel.unbindExchange('archive', 'nw-ex', 'key', { noWait: true }), true);
  for (const [classId, methodId] of [[40,10],[50,10],[50,20],[50,30],[50,40],[40,20],[40,30],[40,40]]) {
    const frame = sentMethod(socket, classId, methodId);
    assert.ok(frame, `method ${classId}.${methodId} was sent`);
    assert.equal(methodNoWait(frame.payload, classId, methodId), true);
  }
  await channel.close();
  await client.close();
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


test('WebSocket client rejects a non-empty Basic.Get-Empty reserved field', async () => {
  class InvalidReservedBrokerSocket extends BrokerSocket {
    constructor(url, protocols) { super(url, protocols, { getEmpty: true, getEmptyReserved: 'legacy-cluster' }); }
  }
  assert.throws(() => new AMQPWebSocketTransport('ws://localhost/amqp', { WebSocketImpl: InvalidReservedBrokerSocket }), /requires wss/);
  const transport = new AMQPWebSocketTransport('ws://localhost/amqp', { WebSocketImpl: InvalidReservedBrokerSocket, allowInsecureLocalhost: true });
  const client = new AMQPWebSocketClient(transport, { username: 'u', password: 'p' });
  const opening = client.connect();
  BrokerSocket.latest.open();
  await opening;
  const channel = await client.createChannel();
  await assert.rejects(channel.get('events'), /basic.get-empty reserved field must be empty/);
  await client.close();
});
