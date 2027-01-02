import { AMQPWebSocketFrameStream } from './amqp_websocket.js';
import { AMQP_FRAME, encodeFrame } from './amqp_frame_codec.js';
import { encodeFieldTable, decodeFieldTable } from './amqp_field_codec.js';
import { encodeBasicContentHeader, decodeBasicContentHeader } from './amqp_content_header.js';
import { field, fieldTable, AMQPError, AMQP_REPLY } from './amqp_semantics.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

function methodTuple(frame) {
  if (frame.type !== AMQP_FRAME.METHOD || frame.payload.length < 4) return null;
  const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
  return [view.getUint16(0, false), view.getUint16(2, false)];
}

class Writer {
  constructor() { this.parts = []; this.length = 0; }
  push(bytes) { this.parts.push(bytes); this.length += bytes.length; }
  u8(v) { this.push(Uint8Array.of(v)); }
  u16(v) { this.push(Uint8Array.of(v >>> 8, v)); }
  u32(v) { this.push(Uint8Array.of(v >>> 24, v >>> 16, v >>> 8, v)); }
  u64(v) {
    const value = typeof v === 'bigint' ? v : Number.isSafeInteger(v) ? BigInt(v) : -1n;
    if (value < 0n || value > 0xffffffffffffffffn) throw new RangeError('AMQP delivery tag must be uint64');
    for (let i = 7; i >= 0; i--) this.u8(Number(value >> BigInt(i * 8) & 255n));
  }
  shortstr(value) {
    const bytes = encoder.encode(value);
    if (bytes.length > 255) throw new RangeError('AMQP short string exceeds 255 octets');
    this.u8(bytes.length); this.push(bytes);
  }
  longstr(bytes) {
    const value = typeof bytes === 'string' ? encoder.encode(bytes) : bytes;
    this.u32(value.length); this.push(value);
  }
  result() { const out = new Uint8Array(this.length); let offset = 0; for (const p of this.parts) { out.set(p, offset); offset += p.length; } return out; }
}

class Reader {
  constructor(bytes) { this.bytes = bytes; this.offset = 0; }
  take(n) {
    if (!Number.isSafeInteger(n) || n < 0 || this.offset + n > this.bytes.length) throw new RangeError('Truncated AMQP method payload');
    const value = this.bytes.subarray(this.offset, this.offset + n);
    this.offset += n; return value;
  }
  u8() { return this.take(1)[0]; }
  u16() { return this.u8() * 256 + this.u8(); }
  u32() { return this.u8() * 0x1000000 + this.u8() * 0x10000 + this.u8() * 0x100 + this.u8(); }
  u64() { let value = 0n; for (let i = 0; i < 8; i++) value = (value << 8n) | BigInt(this.u8()); return value; }
  shortstr() { const value = decoder.decode(this.take(this.u8())); return value; }
  longstr() { return this.take(this.u32()).slice(); }
  table() {
    const length = this.u32();
    // Validate the peer-controlled length against the already received frame
    // before allocating a second copy of the field table.
    const body = this.take(length);
    const bytes = new Uint8Array(length + 4);
    new DataView(bytes.buffer).setUint32(0, length, false);
    bytes.set(body, 4);
    return decodeFieldTable(bytes);
  }
  get remaining() { return this.bytes.length - this.offset; }
}

function methodPayload(classId, methodId, writeFields) {
  const writer = new Writer();
  writer.u16(classId); writer.u16(methodId);
  writeFields?.(writer);
  return writer.result();
}

function minNonZero(left, right) {
  if (left === 0) return right;
  if (right === 0) return left;
  return Math.min(left, right);
}

/**
 * Minimal AMQP 0-9-1 connection/session bootstrap over the custom Hyrx WebSocket binding.
 * Implements connection.start/start-ok, tune/tune-ok, open/open-ok and
 * channel.open/open-ok. Message methods are intentionally layered separately.
 */
export class AMQPWebSocketClient {
  constructor(transport, {
    username,
    password,
    virtualHost = '/',
    locale = 'en_US',
    clientProperties = null,
    channelMax = 0,
    frameMax = 131072,
    heartbeat = 60,
    timeoutMs = 10000,
    maxMessageBytes = 64 * 1024 * 1024
  } = {}) {
    if (typeof username !== 'string' || typeof password !== 'string') {
      throw new TypeError('AMQP username and password are required');
    }
    if (username.includes('\0') || password.includes('\0')) throw new TypeError('AMQP PLAIN credentials cannot contain NUL');
    if (typeof virtualHost !== 'string' || virtualHost.includes('\0')) throw new TypeError('virtualHost must be an AMQP short string');
    if (!Number.isInteger(channelMax) || channelMax < 0 || channelMax > 0xffff) throw new RangeError('channelMax must be uint16');
    if (!Number.isInteger(frameMax) || frameMax < 0 || (frameMax !== 0 && frameMax < 4096)) throw new RangeError('frameMax must be zero or at least 4096');
    if (!Number.isInteger(heartbeat) || heartbeat < 0 || heartbeat > 0xffff) throw new RangeError('heartbeat must be uint16');
    if (!Number.isInteger(timeoutMs) || timeoutMs <= 0) throw new RangeError('timeoutMs must be positive');
    if (!Number.isSafeInteger(maxMessageBytes) || maxMessageBytes < 0) throw new RangeError('maxMessageBytes must be a nonnegative safe integer');
    this.stream = transport instanceof AMQPWebSocketFrameStream ? transport : new AMQPWebSocketFrameStream(transport);
    this.credentials = { username, password };
    this.virtualHost = virtualHost;
    this.locale = locale;
    this.clientProperties = clientProperties ?? fieldTable({
      product: field('longstr', 'HyrxMQ'),
      version: field('longstr', '1.0'),
      platform: field('longstr', 'JavaScript/WebAssembly'),
      capabilities: field('table', fieldTable({
        publisher_confirms: field('bool', true),
        'basic.nack': field('bool', true),
        consumer_cancel_notify: field('bool', false),
        'connection.blocked': field('bool', false)
      }))
    });
    this.requested = { channelMax, frameMax, heartbeat };
    this.timeoutMs = timeoutMs;
    this.maxMessageBytes = maxMessageBytes;
    this.state = 'idle';
    this.serverProperties = new Map();
    this.channels = new Set();
    this.channelObjects = new Map();
    this.frameQueues = new Map();
    this.asyncFrames = new Map();
    this.pendingErrors = new Map();
    this.connectionError = null;
    this.waiters = [];
    this.eventWaiters = [];
    this.stream.onFrame(frame => this._dispatchFrame(frame));
    this.stream.onClose(detail => {
      this.state = 'closed';
      for (const channel of this.channelObjects.values()) channel.state = 'closed';
      this.channelObjects.clear();
      this.channels.clear();
      this.frameQueues.clear();
      this.asyncFrames.clear();
      this.pendingErrors.clear();
      while (this.waiters.length) this.waiters.shift().reject(new Error('AMQP WebSocket session closed'));
      while (this.eventWaiters.length) this.eventWaiters.shift().reject(new Error('AMQP WebSocket session closed'));
      this.closeDetail = detail;
    });
  }

  async connect() {
    if (this.state !== 'idle') throw new Error('AMQP client can only connect once');
    this.state = 'connecting';
    try {
      await this.stream.connect();
      const start = await this._expectMethod(10, 10, 0);
      const startReader = new Reader(start.fields);
      const major = startReader.u8();
      const minor = startReader.u8();
      this.serverProperties = startReader.table();
      const mechanisms = decoder.decode(startReader.longstr()).split(' ').filter(Boolean);
      const locales = decoder.decode(startReader.longstr()).split(' ').filter(Boolean);
      if (startReader.remaining !== 0) throw new TypeError('Trailing bytes in connection.start');
      if (major !== 0 || minor !== 9) throw new AMQPError(AMQP_REPLY.NOT_IMPLEMENTED, `Server offered AMQP ${major}.${minor}; client requires 0-9-1`, 10, 10, 'connection');
      if (!mechanisms.includes('PLAIN')) throw new AMQPError(AMQP_REPLY.NOT_IMPLEMENTED, 'Server does not offer SASL PLAIN', 10, 10, 'connection');
      const selectedLocale = locales.includes(this.locale) ? this.locale : locales[0];
      if (!selectedLocale) throw new AMQPError(AMQP_REPLY.NOT_IMPLEMENTED, 'Server offered no locales', 10, 10, 'connection');

      const user = encoder.encode(this.credentials.username);
      const pass = encoder.encode(this.credentials.password);
      const response = new Uint8Array(user.length + pass.length + 2);
      response.set(user, 1);
      response[user.length + 1] = 0;
      response.set(pass, user.length + 2);
      this._sendMethod(0, 10, 11, writer => {
        writer.push(encodeFieldTable(this.clientProperties));
        writer.shortstr('PLAIN');
        writer.longstr(response);
        writer.shortstr(selectedLocale);
      });

      const tune = await this._expectMethod(10, 30, 0);
      const tuneReader = new Reader(tune.fields);
      const serverChannelMax = tuneReader.u16();
      const serverFrameMax = tuneReader.u32();
      const serverHeartbeat = tuneReader.u16();
      if (tuneReader.remaining !== 0) throw new TypeError('Malformed connection.tune payload');
      if (serverFrameMax !== 0 && serverFrameMax < 4096) {
        throw new AMQPError(AMQP_REPLY.FRAME_ERROR, 'Server frame-max is below the AMQP minimum', 10, 30, 'connection');
      }
      this.channelMax = minNonZero(this.requested.channelMax, serverChannelMax);
      this.frameMax = minNonZero(this.requested.frameMax, serverFrameMax);
      this.heartbeat = minNonZero(this.requested.heartbeat, serverHeartbeat);
      this.stream.parser.frameMax = this.frameMax;
      this.stream.startHeartbeat(this.heartbeat);
      this._sendMethod(0, 10, 31, writer => {
        writer.u16(this.channelMax);
        writer.u32(this.frameMax);
        writer.u16(this.heartbeat);
      });

      this._sendMethod(0, 10, 40, writer => {
        writer.shortstr(this.virtualHost);
        writer.shortstr('');
        writer.u8(0);
      });
      const opened = await this._expectMethod(10, 41, 0);
      const openReader = new Reader(opened.fields);
      this.knownHosts = openReader.shortstr();
      if (openReader.remaining !== 0) throw new TypeError('Trailing bytes in connection.open-ok');
      this.stream.startHeartbeatMonitoring();
      this.state = 'open';
      return Object.freeze({
        serverProperties: this.serverProperties,
        mechanisms,
        locales,
        channelMax: this.channelMax,
        frameMax: this.frameMax,
        heartbeat: this.heartbeat,
        knownHosts: this.knownHosts
      });
    } catch (error) {
      this.stream.close(1002, 'AMQP connection negotiation failed');
      this.state = 'failed';
      throw error;
    }
  }

  async openChannel(channelId) {
    if (this.state !== 'open') throw new Error('AMQP connection is not open');
    if (!Number.isInteger(channelId) || channelId < 1 || channelId > 0xffff) throw new RangeError('channelId must be in 1..65535');
    if (this.channelMax !== 0 && channelId > this.channelMax) {
      throw new AMQPError(AMQP_REPLY.CHANNEL_ERROR, 'Channel exceeds negotiated channel-max', 20, 10, 'connection');
    }
    if (this.channels.has(channelId)) throw new AMQPError(AMQP_REPLY.RESOURCE_LOCKED, 'Channel is already open', 20, 10, 'connection');
    this.pendingErrors.delete(channelId);
    this.frameQueues.delete(channelId);
    this.asyncFrames.delete(channelId);
    this._sendMethod(channelId, 20, 10, writer => writer.shortstr(''));
    const opened = await this._expectMethod(20, 11, channelId);
    const reader = new Reader(opened.fields);
    const outOfBand = reader.longstr();
    if (outOfBand.length !== 0 || reader.remaining !== 0) throw new TypeError('Malformed channel.open-ok payload');
    this.channels.add(channelId);
    const channel = new AMQPWebSocketChannel(this, channelId);
    this.channelObjects.set(channelId, channel);
    return channel;
  }

  async close() {
    if (this.state === 'closed') return;
    if (this.state === 'open') {
      this._sendMethod(0, 10, 50, writer => {
        writer.u16(200);
        writer.shortstr('Goodbye');
        writer.u16(0);
        writer.u16(0);
      });
      try { await this._expectMethod(10, 51, 0); } catch {}
    }
    this.stream.close(1000, 'AMQP connection closed');
    this.state = 'closed';
    for (const channel of this.channelObjects.values()) channel.state = 'closed';
    this.channelObjects.clear();
    this.channels.clear();
  }

  _sendMethod(channel, classId, methodId, writeFields) {
    this.stream.sendFrame(AMQP_FRAME.METHOD, channel, methodPayload(classId, methodId, writeFields));
  }

  _dispatchFrame(frame) {
    if (frame.type === AMQP_FRAME.METHOD && frame.channel === 0 && frame.payload.length >= 4) {
      const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
      if (view.getUint16(0, false) === 10 && view.getUint16(2, false) === 50) {
        const reader = new Reader(frame.payload.subarray(4));
        const error = new AMQPError(reader.u16(), reader.shortstr(), reader.u16(), reader.u16(), 'connection');
        this._sendMethod(0, 10, 51);
        this.connectionError = error;
        this.state = 'closed';
        for (const channel of this.channelObjects.values()) channel.state = 'closed';
        this.channelObjects.clear();
        this.channels.clear();
        this.frameQueues.clear();
        this.asyncFrames.clear();
        while (this.waiters.length) this.waiters.shift().reject(error);
        while (this.eventWaiters.length) this.eventWaiters.shift().reject(error);
        this.stream.close(1002, 'AMQP connection closed by broker');
        return;
      }
    }
    if (frame.type === AMQP_FRAME.METHOD && frame.channel !== 0 && frame.payload.length >= 4) {
      const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
      if (view.getUint16(0, false) === 20 && view.getUint16(2, false) === 40) {
        const reader = new Reader(frame.payload.subarray(4));
        const error = new AMQPError(reader.u16(), reader.shortstr(), reader.u16(), reader.u16(), 'channel');
        this._sendMethod(frame.channel, 20, 41);
        this.pendingErrors.set(frame.channel, error);
        const channel = this.channelObjects.get(frame.channel);
        if (channel) channel.state = 'closed';
        this.channelObjects.delete(frame.channel);
        this.channels.delete(frame.channel);
        this.frameQueues.delete(frame.channel);
        this.asyncFrames.delete(frame.channel);
        for (let i = this.waiters.length - 1; i >= 0; i--) {
          if (this.waiters[i].channel === frame.channel) this.waiters.splice(i, 1)[0].reject(error);
        }
        for (let i = this.eventWaiters.length - 1; i >= 0; i--) {
          if (this.eventWaiters[i].channel === frame.channel) this.eventWaiters.splice(i, 1)[0].reject(error);
        }
        return;
      }
    }
    if (this._isAsyncMethod(frame)) {
      const eventIndex = this.eventWaiters.findIndex(waiter => waiter.channel === frame.channel && waiter.predicate(frame));
      if (eventIndex >= 0) {
        const [waiter] = this.eventWaiters.splice(eventIndex, 1);
        waiter.resolve(frame);
      } else {
        this._queueAsyncFrame(frame.channel, frame);
      }
      return;
    }
    const index = this.waiters.findIndex(waiter => waiter.channel === frame.channel);
    if (index >= 0) {
      const [waiter] = this.waiters.splice(index, 1);
      waiter.resolve(frame);
      return;
    }
    const queue = this.frameQueues.get(frame.channel) ?? [];
    queue.push(frame);
    this.frameQueues.set(frame.channel, queue);
  }

  _queueAsyncFrame(channel, frame, front = false) {
    const queue = this.asyncFrames.get(channel) ?? [];
    if (front) queue.unshift(frame);
    else queue.push(frame);
    this.asyncFrames.set(channel, queue);
  }

  async _nextFrame(channel = 0) {
    if (this.connectionError) throw this.connectionError;
    const pendingError = this.pendingErrors.get(channel);
    if (pendingError) throw pendingError;
    const queue = this.frameQueues.get(channel);
    if (queue?.length) {
      const frame = queue.shift();
      if (queue.length === 0) this.frameQueues.delete(channel);
      return frame;
    }
    return new Promise((resolve, reject) => {
      const waiter = { channel, resolve: null, reject: null };
      const timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error('Timed out waiting for AMQP server frame'));
      }, this.timeoutMs);
      waiter.resolve = frame => { clearTimeout(timer); resolve(frame); };
      waiter.reject = error => { clearTimeout(timer); reject(error); };
      this.waiters.push(waiter);
    });
  }

  async _nextEventFrame(channel, predicate = () => true) {
    if (this.connectionError) throw this.connectionError;
    const pendingError = this.pendingErrors.get(channel);
    if (pendingError) throw pendingError;
    const queue = this.asyncFrames.get(channel);
    if (queue?.length) {
      const index = queue.findIndex(predicate);
      if (index >= 0) {
        const [frame] = queue.splice(index, 1);
        if (queue.length === 0) this.asyncFrames.delete(channel);
        return frame;
      }
    }
    return new Promise((resolve, reject) => {
      const waiter = { channel, predicate, resolve: null, reject: null };
      const timer = setTimeout(() => {
        const index = this.eventWaiters.indexOf(waiter);
        if (index >= 0) this.eventWaiters.splice(index, 1);
        reject(new Error('Timed out waiting for AMQP asynchronous frame'));
      }, this.timeoutMs);
      waiter.resolve = frame => { clearTimeout(timer); resolve(frame); };
      waiter.reject = error => { clearTimeout(timer); reject(error); };
      this.eventWaiters.push(waiter);
    });
  }

  _asyncMethodId(frame) {
    if (frame.type !== AMQP_FRAME.METHOD || frame.payload.length < 4) return null;
    const view = new DataView(frame.payload.buffer, frame.payload.byteOffset, frame.payload.byteLength);
    const classId = view.getUint16(0, false);
    const methodId = view.getUint16(2, false);
    // Publisher confirmations are Basic.Ack/Basic.Nack (class 60 methods
    // 80/120); class 85 contains confirm.select/confirm.select-ok only.
    if (classId === 60 && [30, 50, 60, 80, 120].includes(methodId)) return methodId;
    return null;
  }

  _isAsyncMethod(frame) { return this._asyncMethodId(frame) !== null; }

  async _expectMethod(classId, methodId, channel) {
    while (true) {
      let frame;
      try {
        frame = await this._nextFrame(channel);
      } catch (error) {
        if (error?.message === 'Timed out waiting for AMQP server frame') {
          throw new Error(`Timed out waiting for AMQP method ${classId}.${methodId} on channel ${channel}`);
        }
        throw error;
      }
      if (frame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (frame.type !== AMQP_FRAME.METHOD || frame.payload.length < 4) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, `Unexpected AMQP frame type ${frame.type} on channel ${frame.channel} (${frame.payload.length} payload bytes) while waiting for ${classId}.${methodId}`, classId, methodId, channel === 0 ? 'connection' : 'channel');
      }
      const reader = new Reader(frame.payload);
      const receivedClass = reader.u16();
      const receivedMethod = reader.u16();
      if (receivedClass === 10 && receivedMethod === 50 && frame.channel === 0) {
        const replyCode = reader.u16();
        const replyText = reader.shortstr();
        const failedClass = reader.u16();
        const failedMethod = reader.u16();
        const error = new AMQPError(replyCode, replyText, failedClass, failedMethod, 'connection');
        this._sendMethod(0, 10, 51);
        this.state = 'closed';
        for (const item of this.channelObjects.values()) item.state = 'closed';
        this.channelObjects.clear();
        this.channels.clear();
        this.stream.close(1002, 'AMQP connection closed by broker');
        throw error;
      }
      if (receivedClass === 20 && receivedMethod === 40 && frame.channel === channel && channel !== 0) {
        const replyCode = reader.u16();
        const replyText = reader.shortstr();
        const failedClass = reader.u16();
        const failedMethod = reader.u16();
        const error = new AMQPError(replyCode, replyText, failedClass, failedMethod, 'channel');
        this._sendMethod(channel, 20, 41);
        const item = this.channelObjects.get(channel);
        if (item) item.state = 'closed';
        this.channelObjects.delete(channel);
        this.channels.delete(channel);
        throw error;
      }
      if (frame.channel !== channel) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'AMQP frame arrived on an unexpected channel', 0, 0, channel === 0 ? 'connection' : 'channel');
      }
      if (this._isAsyncMethod(frame)) {
        this._queueAsyncFrame(channel, frame);
        continue;
      }
      if (receivedClass === classId && receivedMethod === methodId) {
        return { fields: reader.take(reader.remaining), frame };
      }
      throw new AMQPError(AMQP_REPLY.COMMAND_INVALID,
        `Expected AMQP method ${classId}.${methodId}, received ${receivedClass}.${receivedMethod}`,
        receivedClass, receivedMethod, channel === 0 ? 'connection' : 'channel');
    }
  }
}


/** AMQP 0-9-1 channel methods supported by the current WebSocket client. */
export class AMQPWebSocketChannel {
  constructor(client, id) {
    this.client = client;
    this.id = id;
    this.state = 'open';
    this.confirmMode = false;
    this.publishSequence = 0n;
    this.confirmCursor = 0n;
    this.confirmedThrough = 0n;
    this.confirmedSequences = new Set();
    this.nackedThrough = 0n;
    this.nackedSequences = new Set();
    this.transactionMode = false;
    this.returnedMessages = [];
    this.consumerTags = new Set();
  }

  async declareExchange(name, type = 'direct', options = {}) {
    this._assertOpen();
    if (typeof name !== 'string' || typeof type !== 'string') throw new TypeError('Exchange name and type must be strings');
    const flags = (options.passive ? 1 : 0) | (options.durable ? 2 : 0) |
      (options.autoDelete ? 4 : 0) | (options.internal ? 8 : 0) | (options.noWait ? 16 : 0);
    this.client._sendMethod(this.id, 40, 10, writer => {
      writer.u16(0); writer.shortstr(name); writer.shortstr(type);
      writer.u8(flags); writer.push(encodeFieldTable(options.arguments ?? new Map()));
    });
    if (!options.noWait) await this.client._expectMethod(40, 11, this.id);
    return { exchange: name };
  }

  async deleteExchange(name, { ifUnused = false, noWait = false } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 40, 20, writer => {
      writer.u16(0); writer.shortstr(name); writer.u8((ifUnused ? 1 : 0) | (noWait ? 2 : 0));
    });
    if (!noWait) await this.client._expectMethod(40, 21, this.id);
    return true;
  }

  async bindExchange(destination, source, routingKey = '', {
    arguments: argumentsTable = new Map(), noWait = false
  } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 40, 30, writer => {
      writer.u16(0); writer.shortstr(destination); writer.shortstr(source);
      writer.shortstr(routingKey); writer.u8(noWait ? 1 : 0);
      writer.push(encodeFieldTable(argumentsTable));
    });
    if (!noWait) await this.client._expectMethod(40, 31, this.id);
    return true;
  }

  async unbindExchange(destination, source, routingKey = '', {
    arguments: argumentsTable = new Map(), noWait = false
  } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 40, 40, writer => {
      writer.u16(0); writer.shortstr(destination); writer.shortstr(source);
      writer.shortstr(routingKey); writer.u8(noWait ? 1 : 0);
      writer.push(encodeFieldTable(argumentsTable));
    });
    if (!noWait) await this.client._expectMethod(40, 51, this.id);
    return true;
  }

  async declareQueue(name = '', options = {}) {
    this._assertOpen();
    if (typeof name !== 'string') throw new TypeError('Queue name must be a string');
    if (options.noWait && !name) throw new TypeError('queue.declare no-wait requires an explicit queue name');
    const flags = (options.passive ? 1 : 0) | (options.durable ? 2 : 0) |
      (options.exclusive ? 4 : 0) | (options.autoDelete ? 8 : 0) | (options.noWait ? 16 : 0);
    this.client._sendMethod(this.id, 50, 10, writer => {
      writer.u16(0); writer.shortstr(name); writer.u8(flags);
      writer.push(encodeFieldTable(options.arguments ?? new Map()));
    });
    if (options.noWait) return { queue: name };
    const result = await this.client._expectMethod(50, 11, this.id);
    const reader = new Reader(result.fields);
    const queue = reader.shortstr();
    const messageCount = reader.u32();
    const consumerCount = reader.u32();
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in queue.declare-ok');
    return { queue, messageCount, consumerCount };
  }


  async unbindQueue(queue, exchange, routingKey = '', options = {}) {
    this._assertOpen();
    if (options.noWait) throw new AMQPError(AMQP_REPLY.NOT_IMPLEMENTED, 'queue.unbind no-wait is not implemented', 50, 50, 'channel');
    const argumentsTable = options instanceof Map ? options : options.arguments ?? new Map();
    this.client._sendMethod(this.id, 50, 50, writer => {
      writer.u16(0); writer.shortstr(queue); writer.shortstr(exchange);
      writer.shortstr(routingKey); writer.push(encodeFieldTable(argumentsTable));
    });
    await this.client._expectMethod(50, 51, this.id);
    return true;
  }

  async deleteQueue(name, { ifUnused = false, ifEmpty = false, noWait = false } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 50, 40, writer => {
      writer.u16(0); writer.shortstr(name); writer.u8((ifUnused ? 1 : 0) | (ifEmpty ? 2 : 0) | (noWait ? 4 : 0));
    });
    if (noWait) return true;
    const result = await this.client._expectMethod(50, 41, this.id);
    const reader = new Reader(result.fields);
    const messageCount = reader.u32();
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in queue.delete-ok');
    return { messageCount };
  }

  async purgeQueue(name, { noWait = false } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 50, 30, writer => {
      writer.u16(0); writer.shortstr(name); writer.u8(noWait ? 1 : 0);
    });
    if (noWait) return true;
    const result = await this.client._expectMethod(50, 31, this.id);
    const reader = new Reader(result.fields);
    const messageCount = reader.u32();
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in queue.purge-ok');
    return { messageCount };
  }

  async bindQueue(queue, exchange, routingKey = '', options = {}) {
    this._assertOpen();
    const argumentsTable = options.arguments ?? new Map();
    this.client._sendMethod(this.id, 50, 20, writer => {
      writer.u16(0); writer.shortstr(queue); writer.shortstr(exchange);
      writer.shortstr(routingKey); writer.u8(options.noWait ? 1 : 0); writer.push(encodeFieldTable(argumentsTable));
    });
    if (!options.noWait) await this.client._expectMethod(50, 21, this.id);
    return true;
  }



  async consume(queue, {
    consumerTag = '',
    noLocal = false,
    noAck = false,
    exclusive = false,
    noWait = false,
    arguments: argumentsTable = new Map()
  } = {}) {
    this._assertOpen();
    if (noWait && !consumerTag) throw new TypeError('basic.consume no-wait requires a caller-supplied consumerTag');
    if (consumerTag && this.consumerTags.has(consumerTag)) {
      throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'Consumer tag is already in use on this channel', 60, 20, 'channel');
    }
    this.client._sendMethod(this.id, 60, 20, writer => {
      writer.u16(0); writer.shortstr(queue); writer.shortstr(consumerTag);
      writer.u8((noLocal ? 1 : 0) | (noAck ? 2 : 0) | (exclusive ? 4 : 0) | (noWait ? 8 : 0));
      writer.push(encodeFieldTable(argumentsTable));
    });
    if (noWait) {
      if (!consumerTag) throw new TypeError('noWait consume requires a caller-supplied consumerTag');
      this.consumerTags.add(consumerTag);
      return consumerTag;
    }
    const result = await this.client._expectMethod(60, 21, this.id);
    const reader = new Reader(result.fields);
    const tag = reader.shortstr();
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in basic.consume-ok');
    if (!tag || this.consumerTags.has(tag)) {
      throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'Broker returned an empty or duplicate consumer tag', 60, 21, 'channel');
    }
    this.consumerTags.add(tag);
    return tag;
  }

  async nextDelivery() {
    this._assertOpen();
    let deliveryFrame;
    do {
      deliveryFrame = await this.client._nextEventFrame(this.id, frame => {
        const method = methodTuple(frame);
        return method?.[0] === 60 && method[1] === 60;
      });
      if (deliveryFrame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (deliveryFrame.type !== AMQP_FRAME.METHOD || deliveryFrame.channel !== this.id || deliveryFrame.payload.length < 4) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Unexpected frame while waiting for basic.deliver', 60, 60, 'channel');
      }
      const methodReader = new Reader(deliveryFrame.payload);
      const classId = methodReader.u16();
      const methodId = methodReader.u16();
      if (classId !== 60 || methodId !== 60) {
        throw new AMQPError(AMQP_REPLY.COMMAND_INVALID, `Expected basic.deliver, received ${classId}.${methodId}`, classId, methodId, 'channel');
      }
      const consumerTag = methodReader.shortstr();
      const deliveryTag = methodReader.u64();
      const redelivered = (methodReader.u8() & 1) !== 0;
      const exchange = methodReader.shortstr();
      const routingKey = methodReader.shortstr();
      if (methodReader.remaining !== 0) throw new TypeError('Trailing bytes in basic.deliver');
      let headerFrame;
      do {
        headerFrame = await this.client._nextFrame(this.id);
        if (headerFrame.type === AMQP_FRAME.HEARTBEAT) continue;
        if (headerFrame.type !== AMQP_FRAME.HEADER || headerFrame.channel !== this.id) {
          throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Expected Basic content header after basic.deliver', 60, 60, 'channel');
        }
      } while (headerFrame.type === AMQP_FRAME.HEARTBEAT);
      const header = decodeBasicContentHeader(headerFrame.payload);
      if (header.bodySize > BigInt(this.client.maxMessageBytes)) {
        throw new AMQPError(AMQP_REPLY.RESOURCE_ERROR, 'AMQP message body exceeds the configured client limit', 60, 60, 'channel');
      }
      const body = new Uint8Array(Number(header.bodySize));
      let offset = 0;
      while (offset < body.length) {
        const frame = await this.client._nextFrame(this.id);
        if (frame.type === AMQP_FRAME.HEARTBEAT) continue;
        if (frame.type !== AMQP_FRAME.BODY || frame.channel !== this.id) {
          throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Expected Basic content body after basic.deliver', 60, 60, 'channel');
        }
        if (offset + frame.payload.length > body.length) throw new TypeError('AMQP body frames exceed declared body size');
        body.set(frame.payload, offset);
        offset += frame.payload.length;
      }
      return Object.freeze({ consumerTag, deliveryTag, redelivered, exchange, routingKey, body, properties: header.properties });
    } while (deliveryFrame.type === AMQP_FRAME.HEARTBEAT);
  }


  async nextReturn() {
    this._assertOpen();
    if (this.returnedMessages.length) return this.returnedMessages.shift();
    const response = await this.client._nextEventFrame(this.id, frame => {
      const method = methodTuple(frame);
      return method?.[0] === 60 && method[1] === 50;
    });
    return this._readReturnedMessage(response);
  }

  async _readReturnedMessage(response) {
    if (response.type !== AMQP_FRAME.METHOD || response.channel !== this.id || response.payload.length < 4) {
      throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Unexpected frame while waiting for basic.return', 60, 50, 'channel');
    }
    const reader = new Reader(response.payload);
    const classId = reader.u16();
    const methodId = reader.u16();
    if (classId !== 60 || methodId !== 50) {
      throw new AMQPError(AMQP_REPLY.COMMAND_INVALID, `Expected basic.return, received ${classId}.${methodId}`, classId, methodId, 'channel');
    }
    const replyCode = reader.u16();
    const replyText = reader.shortstr();
    const exchange = reader.shortstr();
    const routingKey = reader.shortstr();
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in basic.return');
    let headerFrame;
    do {
      headerFrame = await this.client._nextFrame(this.id);
      if (headerFrame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (headerFrame.type !== AMQP_FRAME.HEADER || headerFrame.channel !== this.id) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Expected content header after basic.return', 60, 50, 'channel');
      }
    } while (headerFrame.type === AMQP_FRAME.HEARTBEAT);
    const header = decodeBasicContentHeader(headerFrame.payload);
    if (header.bodySize > BigInt(this.client.maxMessageBytes)) {
      throw new AMQPError(AMQP_REPLY.RESOURCE_ERROR, 'Returned message body exceeds the configured client limit', 60, 50, 'channel');
    }
    const body = new Uint8Array(Number(header.bodySize));
    let offset = 0;
    while (offset < body.length) {
      const frame = await this.client._nextFrame(this.id);
      if (frame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (frame.type !== AMQP_FRAME.BODY || frame.channel !== this.id) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Expected content body after basic.return', 60, 50, 'channel');
      }
      if (frame.payload.length === 0) throw new TypeError('Empty AMQP body frame cannot advance a non-empty returned message');
      if (offset + frame.payload.length > body.length) throw new TypeError('Returned body exceeds declared body size');
      body.set(frame.payload, offset);
      offset += frame.payload.length;
    }
    return Object.freeze({ replyCode, replyText, exchange, routingKey, body, properties: header.properties });
  }

  async nextCancel() {
    this._assertOpen();
    const frame = await this.client._nextEventFrame(this.id, candidate => {
      const method = methodTuple(candidate);
      return method?.[0] === 60 && method[1] === 30;
    });
    const reader = new Reader(frame.payload);
    const classId = reader.u16();
    const methodId = reader.u16();
    if (classId !== 60 || methodId !== 30) throw new AMQPError(AMQP_REPLY.COMMAND_INVALID, 'Expected basic.cancel', classId, methodId, 'channel');
    const consumerTag = reader.shortstr();
    const noWait = (reader.u8() & 1) !== 0;
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in broker basic.cancel');
    this.consumerTags.delete(consumerTag);
    if (!noWait) this.client._sendMethod(this.id, 60, 31, writer => writer.shortstr(consumerTag));
    return consumerTag;
  }

  async get(queue, { noAck = false } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 60, 70, writer => {
      writer.u16(0); writer.shortstr(queue); writer.u8(noAck ? 1 : 0);
    });
    let response;
    do {
      response = await this.client._nextFrame(this.id);
      if (response.type === AMQP_FRAME.HEARTBEAT) continue;
      if (this.client._isAsyncMethod(response)) {
        this.client._queueAsyncFrame(this.id, response);
        continue;
      }
      break;
    } while (true);
    if (response.type !== AMQP_FRAME.METHOD || response.channel !== this.id || response.payload.length < 4) {
      throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Unexpected frame during basic.get', 60, 70, 'channel');
    }
    const reader = new Reader(response.payload);
    const classId = reader.u16();
    const methodId = reader.u16();
    if (classId !== 60 || (methodId !== 71 && methodId !== 72)) {
      throw new AMQPError(AMQP_REPLY.COMMAND_INVALID, `Unexpected basic.get response ${classId}.${methodId}`, classId, methodId, 'channel');
    }
    if (methodId === 72) {
      const reserved = reader.shortstr();
      if (reserved !== '') throw new TypeError('basic.get-empty reserved field must be empty');
      if (reader.remaining !== 0) throw new TypeError('Trailing bytes in basic.get-empty');
      return null;
    }
    const deliveryTag = reader.u64();
    const redelivered = (reader.u8() & 1) !== 0;
    const exchange = reader.shortstr();
    const routingKey = reader.shortstr();
    const messageCount = reader.u32();
    if (reader.remaining !== 0) throw new TypeError('Trailing bytes in basic.get-ok');
    let headerFrame;
    do {
      headerFrame = await this.client._nextFrame(this.id);
      if (headerFrame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (headerFrame.type !== AMQP_FRAME.HEADER || headerFrame.channel !== this.id) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Expected Basic content header after basic.get-ok', 60, 71, 'channel');
      }
    } while (headerFrame.type === AMQP_FRAME.HEARTBEAT);
    const header = decodeBasicContentHeader(headerFrame.payload);
    if (header.bodySize > BigInt(this.client.maxMessageBytes)) {
      throw new AMQPError(AMQP_REPLY.RESOURCE_ERROR, 'AMQP message body exceeds the configured client limit', 60, 71, 'channel');
    }
    const body = new Uint8Array(Number(header.bodySize));
    let offset = 0;
    while (offset < body.length) {
      const frame = await this.client._nextFrame(this.id);
      if (frame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (frame.type !== AMQP_FRAME.BODY || frame.channel !== this.id) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Expected Basic content body after content header', 60, 71, 'channel');
      }
      if (frame.payload.length === 0) throw new TypeError('Empty AMQP body frame cannot advance a non-empty message');
      if (offset + frame.payload.length > body.length) throw new TypeError('AMQP body frames exceed declared body size');
      body.set(frame.payload, offset);
      offset += frame.payload.length;
    }
    return Object.freeze({ deliveryTag, redelivered, exchange, routingKey, messageCount, body, properties: header.properties });
  }


  async confirmSelect() {
    this._assertOpen();
    if (this.transactionMode) throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'AMQP transactions and publisher confirms are mutually exclusive', 85, 10, 'channel');
    if (this.confirmMode) return true;
    this.client._sendMethod(this.id, 85, 10);
    await this.client._expectMethod(85, 11, this.id);
    this.confirmMode = true;
    return true;
  }

  async waitForConfirm(sequence) {
    this._assertOpen();
    const target = BigInt(sequence);
    if (!this.confirmMode || target < 1n || target > this.publishSequence) {
      throw new RangeError('No publisher-confirm sequence is outstanding');
    }
    // A prior waitForConfirm() may already have consumed this acknowledgement.
    // Confirm state is cumulative and must remain queryable by waitForConfirms().
    if (target <= this.nackedThrough || this.nackedSequences.has(target)) {
      throw new AMQPError(AMQP_REPLY.INTERNAL_ERROR, `Broker negatively acknowledged publish sequence ${target}`, 60, 120, 'channel');
    }
    if (target <= this.confirmedThrough || this.confirmedSequences.has(target)) return true;
    while (true) {
      const frame = await this.client._nextEventFrame(this.id, frame => {
        const method = methodTuple(frame);
        return method?.[0] === 60 && [50, 80, 120].includes(method[1]);
      });
      if (frame.type === AMQP_FRAME.HEARTBEAT) continue;
      if (frame.type !== AMQP_FRAME.METHOD || frame.channel !== this.id) {
        throw new AMQPError(AMQP_REPLY.UNEXPECTED_FRAME, 'Unexpected frame while waiting for publisher confirm', 60, 80, 'channel');
      }
      const reader = new Reader(frame.payload);
      const classId = reader.u16();
      const methodId = reader.u16();
      if (classId === 60 && methodId === 50) {
        this.returnedMessages.push(await this._readReturnedMessage(frame));
        continue;
      }
      if (classId !== 60 || (methodId !== 80 && methodId !== 120)) {
        throw new AMQPError(AMQP_REPLY.COMMAND_INVALID, 'Expected Basic.Ack or Basic.Nack publisher confirmation', classId, methodId, 'channel');
      }
      const deliveryTag = reader.u64();
      const multiple = (reader.u8() & 1) !== 0;
      if (reader.remaining !== 0) throw new TypeError('Trailing bytes in publisher confirm');
      if (methodId === 80) {
        if (multiple) {
          const through = deliveryTag === 0n ? this.publishSequence : deliveryTag;
          this.confirmedThrough = through > this.confirmedThrough ? through : this.confirmedThrough;
        }
        else this.confirmedSequences.add(deliveryTag);
      } else {
        if (multiple) {
          const through = deliveryTag === 0n ? this.publishSequence : deliveryTag;
          this.nackedThrough = through > this.nackedThrough ? through : this.nackedThrough;
        }
        else this.nackedSequences.add(deliveryTag);
      }
      if (target <= this.nackedThrough || this.nackedSequences.has(target)) {
        throw new AMQPError(AMQP_REPLY.INTERNAL_ERROR, `Broker negatively acknowledged publish sequence ${target}`, 60, 120, 'channel');
      }
      if (target <= this.confirmedThrough || this.confirmedSequences.has(target)) return true;
    }
  }

  async waitForConfirms() {
    if (!this.confirmMode) return true;
    if (this.publishSequence === 0n) return true;
    for (let sequence = this.confirmCursor + 1n; sequence <= this.publishSequence; sequence++) {
      await this.waitForConfirm(sequence);
      this.confirmCursor = sequence;
    }
    return true;
  }

  async txSelect() {
    this._assertOpen();
    if (this.confirmMode) throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'AMQP transactions and publisher confirms are mutually exclusive', 90, 10, 'channel');
    this.client._sendMethod(this.id, 90, 10);
    await this.client._expectMethod(90, 11, this.id);
    this.transactionMode = true;
    return true;
  }

  async txCommit() {
    this._assertOpen();
    if (!this.transactionMode) throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'Channel is not in transaction mode', 90, 20, 'channel');
    this.client._sendMethod(this.id, 90, 20);
    await this.client._expectMethod(90, 21, this.id);
    return true;
  }

  async txRollback() {
    this._assertOpen();
    if (!this.transactionMode) throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'Channel is not in transaction mode', 90, 30, 'channel');
    this.client._sendMethod(this.id, 90, 30);
    await this.client._expectMethod(90, 31, this.id);
    return true;
  }

  publish(exchange, routingKey, body, { properties = {}, mandatory = false, immediate = false } = {}) {
    this._assertOpen();
    if (immediate) {
      throw new AMQPError(AMQP_REPLY.NOT_IMPLEMENTED,
        'immediate delivery is not implemented by this WebSocket client', 60, 40, 'channel');
    }
    const payload = typeof body === 'string' ? encoder.encode(body) :
      body instanceof Uint8Array ? body.slice() :
      body instanceof ArrayBuffer ? new Uint8Array(body.slice(0)) : null;
    if (!payload) throw new TypeError('AMQP message body must be a string or binary value');
    if (payload.byteLength > this.client.maxMessageBytes) {
      throw new AMQPError(AMQP_REPLY.RESOURCE_ERROR, 'AMQP message body exceeds the configured client limit', 60, 40, 'channel');
    }
    // Validate and encode all content properties before emitting Basic.Publish:
    // once the method frame is sent, AMQP requires the matching header/body.
    const contentHeader = encodeBasicContentHeader(properties, BigInt(payload.byteLength));
    this.client._sendMethod(this.id, 60, 40, writer => {
      writer.u16(0); writer.shortstr(exchange); writer.shortstr(routingKey); writer.u8(mandatory ? 1 : 0);
    });
    const sequence = this.confirmMode ? ++this.publishSequence : null;
    this.client.stream.sendFrame(AMQP_FRAME.HEADER, this.id, contentHeader);
    const maximum = this.client.frameMax === 0 ? 65536 : this.client.frameMax - 8;
    for (let offset = 0; offset < payload.length; offset += maximum) {
      this.client.stream.sendFrame(AMQP_FRAME.BODY, this.id, payload.subarray(offset, Math.min(offset + maximum, payload.length)));
    }
    return Object.freeze({ sent: true, bytes: payload.byteLength, sequence });
  }


  async qos({ prefetchSize = 0, prefetchCount = 0, global = false } = {}) {
    this._assertOpen();
    if (!Number.isInteger(prefetchSize) || prefetchSize < 0 || prefetchSize > 0xffffffff) throw new RangeError('prefetchSize must be uint32');
    if (!Number.isInteger(prefetchCount) || prefetchCount < 0 || prefetchCount > 0xffff) throw new RangeError('prefetchCount must be uint16');
    this.client._sendMethod(this.id, 60, 10, writer => {
      writer.u32(prefetchSize); writer.u16(prefetchCount); writer.u8(global ? 1 : 0);
    });
    await this.client._expectMethod(60, 11, this.id);
    return true;
  }

  async recover(requeue = true) {
    this._assertOpen();
    this.client._sendMethod(this.id, 60, 110, writer => writer.u8(requeue ? 1 : 0));
    await this.client._expectMethod(60, 111, this.id);
    return true;
  }

  negativeAcknowledge(deliveryTag, { multiple = false, requeue = true } = {}) {
    this._assertOpen();
    this.client._sendMethod(this.id, 60, 120, writer => {
      writer.u64(deliveryTag); writer.u8((multiple ? 1 : 0) | (requeue ? 2 : 0));
    });
  }

  acknowledge(deliveryTag, multiple = false) {
    this._assertOpen();
    this.client._sendMethod(this.id, 60, 80, writer => {
      writer.u64(deliveryTag); writer.u8(multiple ? 1 : 0);
    });
  }

  reject(deliveryTag, requeue = true) {
    this._assertOpen();
    this.client._sendMethod(this.id, 60, 90, writer => {
      writer.u64(deliveryTag); writer.u8(requeue ? 1 : 0);
    });
  }

  async cancel(consumerTag, noWait = false) {
    this._assertOpen();
    this.client._sendMethod(this.id, 60, 30, writer => {
      writer.shortstr(consumerTag); writer.u8(noWait ? 1 : 0);
    });
    if (!noWait) {
      const result = await this.client._expectMethod(60, 31, this.id);
      const reader = new Reader(result.fields);
      const tag = reader.shortstr();
      if (reader.remaining !== 0) throw new TypeError('Trailing bytes in basic.cancel-ok');
      this.consumerTags.delete(tag);
      return tag;
    }
    this.consumerTags.delete(consumerTag);
    return consumerTag;
  }

  async close() {
    if (this.state !== 'open') return;
    this.client._sendMethod(this.id, 20, 40, writer => {
      writer.u16(200); writer.shortstr('Goodbye'); writer.u16(0); writer.u16(0);
    });
    await this.client._expectMethod(20, 41, this.id);
    this.state = 'closed';
    this.client.channels.delete(this.id);
    this.client.channelObjects.delete(this.id);
    this.client.frameQueues.delete(this.id);
    this.client.asyncFrames.delete(this.id);
  }

  _assertOpen() {
    if (this.state !== 'open' || this.client.state !== 'open') throw new Error('AMQP channel is not open');
  }
}
