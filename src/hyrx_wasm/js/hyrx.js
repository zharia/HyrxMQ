/// Hyrx WASM — JavaScript bindings for browser usage.
///
/// Usage:
///   import { HyrxEngine } from './hyrx.js';
///   const engine = new HyrxEngine();
///   await engine.init();
///   engine.declareQueue('my-queue');
///   engine.publishToQueue('hello', 'hello', 'my-queue');
///   const consumer = engine.consume('my-queue');
///   const tag = engine.nextMessage(consumer);
///   if (tag) {
///     const payload = engine.readPayload(consumer, tag);
///     engine.acknowledge(consumer, tag);
///   }

export class HyrxEngine {
  constructor() {
    this._instance = null;
    this._ready = false;
  }

  /// Load the WASM module and initialize the engine.
  async init(queueCapacity = 1024, wasmUrl = 'hyrx.wasm') {
    if (!Number.isInteger(queueCapacity) || queueCapacity < 0 || queueCapacity > 65536) {
      throw new RangeError('queueCapacity must be an integer between 0 and 65536');
    }
    if (this._instance) this.shutdown();
    this._ready = false;

    try {
      const response = await fetch(wasmUrl);
      if (!response.ok) throw new Error(`Unable to load HyrxWASM (${response.status})`);
      const bytes = await response.arrayBuffer();
      const memory = new WebAssembly.Memory({ initial: 256 });
      const { instance } = await WebAssembly.instantiate(bytes, { env: { memory } });
      if (typeof instance.exports.hyrx_init !== 'function') {
        throw new Error('HyrxWASM artifact is missing hyrx_init');
      }
      if (!instance.exports.hyrx_init(queueCapacity)) {
        throw new Error('HyrxWASM engine initialisation failed');
      }
      this._instance = instance;
      this._ready = true;
      return true;
    } catch (error) {
      this._instance = null;
      this._ready = false;
      throw error;
    }
  }

  /// Check if engine is initialized.
  get ready() {
    return this._ready;
  }

  _exports() {
    if (!this._instance || !this._ready) throw new Error('HyrxEngine not initialized');
    return this._instance.exports;
  }

  /// Declare an exchange.
  /// type: 'direct' | 'fanout' | 'topic'
  declareExchange(name, type = 'direct') {
    const types = { direct: 0, fanout: 1, topic: 2 };
    if (!Object.prototype.hasOwnProperty.call(types, type)) {
      throw new TypeError(`Unsupported exchange type: ${type}`);
    }
    const t = types[type];
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_declare_exchange(ptr, t);
    });
  }

  /// Declare a queue.
  declareQueue(name) {
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_declare_queue(ptr);
    });
  }

  /// Bind a queue to an exchange.
  bindQueue(queueName, exchangeName, routingKey) {
    return this._writeStrings([queueName, exchangeName, routingKey], (ptrs) => {
      return this._exports().hyrx_bind_queue(ptrs[0], ptrs[1], ptrs[2]);
    });
  }

  /// Unbind a queue from an exchange.
  unbindQueue(queueName, exchangeName, routingKey) {
    return this._writeStrings([queueName, exchangeName, routingKey], (ptrs) => {
      return this._exports().hyrx_unbind_queue(ptrs[0], ptrs[1], ptrs[2]);
    });
  }

  /// Delete a queue.
  deleteQueue(name) {
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_delete_queue(ptr);
    });
  }

  /// Delete an exchange.
  deleteExchange(name) {
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_delete_exchange(ptr);
    });
  }

  /// Check if a queue exists.
  hasQueue(name) {
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_has_queue(ptr);
    });
  }

  /// Check if an exchange exists.
  hasExchange(name) {
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_has_exchange(ptr);
    });
  }

  /// Publish a message.
  /// Returns routed queue count.
  publish(routingKey, payload, exchangeName) {
    const exp = this._exports();
    const rkBytes = this._encodeString(routingKey, 'routingKey');
    const exBytes = this._encodeString(exchangeName, 'exchangeName');
    const payloadBytes = this._encodePayload(payload);
    const total = rkBytes.length + 1 + exBytes.length + 1 + payloadBytes.length;
    const ptr = this._allocate(total);
    try {
      const view = new Uint8Array(exp.memory.buffer);
      let off = ptr;
      view.set(rkBytes, off); off += rkBytes.length; view[off++] = 0;
      view.set(exBytes, off); off += exBytes.length; view[off++] = 0;
      const payloadStart = off;
      view.set(payloadBytes, off);
      return exp.hyrx_publish(ptr, payloadStart, payloadBytes.length, ptr + rkBytes.length + 1);
    } finally {
      exp.hyrx_free(ptr);
    }
  }

  /// Publish directly to a queue (default exchange).
  publishToQueue(routingKey, payload, queueName) {
    const exp = this._exports();
    const rkBytes = this._encodeString(routingKey, 'routingKey');
    const qnBytes = this._encodeString(queueName, 'queueName');
    const payloadBytes = this._encodePayload(payload);
    const total = rkBytes.length + 1 + qnBytes.length + 1 + payloadBytes.length;
    const ptr = this._allocate(total);
    try {
      const view = new Uint8Array(exp.memory.buffer);
      let off = ptr;
      view.set(rkBytes, off); off += rkBytes.length; view[off++] = 0;
      view.set(qnBytes, off); off += qnBytes.length; view[off++] = 0;
      const payloadStart = off;
      view.set(payloadBytes, off);
      return exp.hyrx_publish_to_queue(ptr, payloadStart, payloadBytes.length, ptr + rkBytes.length + 1);
    } finally {
      exp.hyrx_free(ptr);
    }
  }

  /// Register a consumer. Returns consumer id.
  consume(queueName) {
    return this._writeString(queueName, (ptr) => {
      return this._safeNumber(this._exports().hyrx_consume(ptr), 'consumerId');
    });
  }

  /// Deliver next message for a consumer.
  /// Returns delivery tag, or 0 if none.
  nextMessage(consumerId) {
    return this._safeNumber(this._exports().hyrx_next_message(this._toUint64(consumerId, 'consumerId')), 'deliveryTag');
  }

  /// Read payload of a delivered message. Returns Uint8Array.
  readPayload(consumerId, deliveryTag) {
    const exp = this._exports();
    const consumer = this._toUint64(consumerId, 'consumerId');
    const tag = this._toUint64(deliveryTag, 'deliveryTag');
    const size = exp.hyrx_payload_size(consumer, tag);
    if (size < 0) throw new Error('Invalid or unavailable delivery');
    if (size === 0) return new Uint8Array(0);

    const bufPtr = this._allocate(size);
    try {
      const len = exp.hyrx_read_payload(
        consumer, tag, bufPtr, size
      );
      if (len !== size) throw new Error(`Incomplete payload read: expected ${size}, received ${len}`);
      return new Uint8Array(exp.memory.buffer.slice(bufPtr, bufPtr + len));
    } finally {
      exp.hyrx_free(bufPtr);
    }
  }

  /// Acknowledge a delivery.
  acknowledge(consumerId, deliveryTag) {
    return this._exports().hyrx_acknowledge(
      this._toUint64(consumerId, 'consumerId'), this._toUint64(deliveryTag, 'deliveryTag')
    );
  }

  /// Reject a delivery (requeue).
  reject(consumerId, deliveryTag) {
    return this._exports().hyrx_reject(
      this._toUint64(consumerId, 'consumerId'), this._toUint64(deliveryTag, 'deliveryTag')
    );
  }

  /// Unregister a consumer.
  unregisterConsumer(consumerId) {
    return this._exports().hyrx_unregister_consumer(this._toUint64(consumerId, 'consumerId'));
  }

  /// Get engine statistics.
  stats() {
    const exp = this._exports();
    const mem = exp.memory;
    // Use stack-allocated output via a small WASM call.
    // We'll read from the stats function output.
    // For simplicity, use the WASM memory directly.
    const ptr = this._allocate(64);
    try {
      exp.hyrx_stats(ptr, ptr + 8, ptr + 16, ptr + 24, ptr + 32, ptr + 40);
      const view = new DataView(exp.memory.buffer);
      return {
        published: this._safeNumber(view.getBigUint64(ptr, true), 'published'),
        delivered: this._safeNumber(view.getBigUint64(ptr + 8, true), 'delivered'),
        acknowledged: this._safeNumber(view.getBigUint64(ptr + 16, true), 'acknowledged'),
        rejected: this._safeNumber(view.getBigUint64(ptr + 24, true), 'rejected'),
        queues: view.getUint32(ptr + 32, true),
        consumers: view.getUint32(ptr + 40, true),
      };
    } finally {
      exp.hyrx_free(ptr);
    }
  }

  /// Get queue depth.
  getQueueDepth(name) {
    return this._writeString(name, (ptr) => {
      return this._exports().hyrx_get_queue_depth(ptr);
    });
  }

  /// List queue names.
  listQueues() {
    return this._listNames('hyrx_list_queues');
  }

  /// List exchange names.
  listExchanges() {
    return this._listNames('hyrx_list_exchanges');
  }

  /// Shutdown the engine.
  shutdown() {
    if (this._instance) {
      if (this._ready) this._instance.exports.hyrx_shutdown();
      this._instance = null;
    }
    this._ready = false;
  }

  // ---- Internal helpers ----

  _encodeString(value, label) {
    if (typeof value !== 'string' || value.includes('\0')) {
      throw new TypeError(`${label} must be a string without NUL characters`);
    }
    const bytes = new TextEncoder().encode(value);
    if (bytes.length > 255) throw new RangeError(`${label} exceeds 255 UTF-8 bytes`);
    return bytes;
  }

  _encodePayload(payload) {
    let bytes;
    if (typeof payload === 'string') bytes = new TextEncoder().encode(payload);
    else if (payload instanceof ArrayBuffer) bytes = new Uint8Array(payload);
    else if (ArrayBuffer.isView(payload)) {
      bytes = new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength);
    } else {
      throw new TypeError('payload must be a string, ArrayBuffer, or typed-array view');
    }
    if (bytes.byteLength > 16 * 1024 * 1024) {
      throw new RangeError('payload exceeds the 16 MiB HyrxWASM limit');
    }
    return bytes;
  }

  _toUint64(value, label) {
    let integer;
    if (typeof value === 'bigint') integer = value;
    else if (typeof value === 'number' && Number.isSafeInteger(value)) integer = BigInt(value);
    else throw new TypeError(`${label} must be a BigInt or safe integer`);
    if (integer < 0n || integer > 0xffffffffffffffffn) {
      throw new RangeError(`${label} is outside the unsigned 64-bit range`);
    }
    return integer;
  }

  _safeNumber(value, label) {
    const integer = typeof value === 'bigint' ? value : BigInt(value);
    if (integer < BigInt(Number.MIN_SAFE_INTEGER) || integer > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(`${label} exceeds JavaScript's safe integer range; use the raw WASM BigInt ABI`);
    }
    return Number(integer);
  }

  _allocate(size) {
    const exp = this._exports();
    const ptr = exp.hyrx_alloc(size);
    if (!ptr) throw new RangeError('HyrxWASM linear memory allocation failed');
    return ptr;
  }

  _allocString(str) {
    const exp = this._exports();
    const bytes = this._encodeString(str, 'string');
    const ptr = this._allocate(bytes.length + 1);
    new Uint8Array(exp.memory.buffer).set(bytes, ptr);
    new Uint8Array(exp.memory.buffer)[ptr + bytes.length] = 0;
    return { ptr, len: bytes.length + 1 };
  }

  _writeString(str, fn) {
    const exp = this._exports();
    const { ptr } = this._allocString(str);
    try {
      const result = fn(ptr);
      return typeof result === 'bigint' ? Number(result) : result;
    } finally {
      exp.hyrx_free(ptr);
    }
  }

  _writeStrings(strs, fn) {
    const exp = this._exports();
    const allocs = [];
    try {
      for (const str of strs) allocs.push(this._allocString(str));
      const result = fn(allocs.map((a) => a.ptr));
      return typeof result === 'bigint' ? Number(result) : result;
    } finally {
      for (const alloc of allocs) exp.hyrx_free(alloc.ptr);
    }
  }

  _listNames(funcName) {
    const exp = this._exports();
    let bufSize = 128;
    while (bufSize <= 1024 * 1024) {
      const bufPtr = this._allocate(bufSize);
      let len;
      let bytes;
      try {
        len = exp[funcName](bufPtr, bufSize);
        if (len > bufSize) {
          bufSize = len;
          continue;
        }
        if (len === 0) return [];
        bytes = new Uint8Array(exp.memory.buffer.slice(bufPtr, bufPtr + len));
      } finally {
        exp.hyrx_free(bufPtr);
      }

      const names = [];
      let start = 0;
      for (let i = 0; i < bytes.length; i++) {
        if (bytes[i] === 0) {
          if (i > start) names.push(new TextDecoder().decode(bytes.slice(start, i)));
          start = i + 1;
        }
      }
      return names;
    }
    throw new RangeError('HyrxWASM name listing exceeds the 1 MiB limit');
  }
}

export default HyrxEngine;
