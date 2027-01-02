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

const UTF8_ENCODER = new TextEncoder();
const EMPTY_BYTES = new Uint8Array(0);

export class HyrxEngine {
  constructor() {
    this._instance = null;
    this._ready = false;
    this._scratchPtr = 0;
    this._scratchCapacity = 0;
  }

  /// Load the WASM module and initialize the engine.
  async init(queueCapacity = 1024, wasmUrl = 'hyrx.wasm') {
    if (!Number.isInteger(queueCapacity) || queueCapacity < 0 || queueCapacity > 65536) {
      throw new RangeError('queueCapacity must be an integer between 0 and 65536');
    }
    const previousInstance = this._instance;
    const previousReady = this._ready;
    let candidateInstance = null;
    try {
      const response = await fetch(wasmUrl);
      if (!response.ok) throw new Error(`Unable to load HyrxWASM (${response.status})`);
      const bytes = await response.arrayBuffer();
      const memory = new WebAssembly.Memory({ initial: 256 });
      const result = await WebAssembly.instantiate(bytes, { env: { memory } });
      candidateInstance = result.instance;
      if (typeof candidateInstance.exports.hyrx_abi_version !== 'function' ||
          candidateInstance.exports.hyrx_abi_version() !== 0x00010007) {
        throw new Error('Unsupported HyrxWASM ABI version (expected 1.7)');
      }
      if (typeof candidateInstance.exports.hyrx_init !== 'function') {
        throw new Error('HyrxWASM artifact is missing hyrx_init');
      }
      if (!candidateInstance.exports.hyrx_init(queueCapacity)) {
        throw new Error('HyrxWASM engine initialisation failed');
      }

      // Commit replacement only after its own engine has initialised successfully.
      // Scratch allocations belong to the old instance and must be released by
      // that instance before its allocator is shut down.
      const previousScratchPtr = this._scratchPtr;
      this._instance = candidateInstance;
      this._ready = true;
      this._scratchPtr = 0;
      this._scratchCapacity = 0;
      if (previousInstance && previousReady) {
        if (previousScratchPtr) previousInstance.exports.hyrx_free(previousScratchPtr);
        previousInstance.exports.hyrx_shutdown();
      }
      return true;
    } catch (error) {
      if (candidateInstance && candidateInstance !== previousInstance) {
        try { candidateInstance.exports.hyrx_shutdown?.(); } catch { /* candidate is discarded */ }
      }
      this._instance = previousInstance;
      this._ready = previousReady;
      throw error;
    }
  }

  /// Return the last raw ABI status without consuming or clearing it.
  /// Status is maintained per WASM instance; the current engine is single-threaded.
  getLastError() {
    const code = this._exports().hyrx_last_error();
    const errors = {
      0: ['NONE', 'No error'],
      1: ['NOT_INITIALIZED', 'The engine is not initialized'],
      2: ['INVALID_ARGUMENT', 'An argument is invalid'],
      3: ['NOT_FOUND', 'A named resource or consumer was not found'],
      4: ['ALREADY_EXISTS', 'The resource already exists'],
      5: ['CAPACITY_EXCEEDED', 'A configured capacity or routing limit was reached'],
      6: ['ALLOCATION_FAILED', 'Memory allocation failed'],
      7: ['UNROUTABLE', 'No destination queue matched the message'],
      8: ['INVALID_DELIVERY', 'The delivery is invalid or is not owned by this consumer'],
      9: ['UNSUPPORTED', 'The requested feature is not supported'],
      10: ['LIMIT_EXCEEDED', 'An input exceeded a supported limit'],
      11: ['NO_MESSAGE', 'The consumer queue has no ready message'],
      12: ['PREFETCH_LIMIT', 'The consumer has reached its outstanding-delivery limit'],
      13: ['BUFFER_TOO_SMALL', 'The output buffer is too small'],
      14: ['IDENTIFIER_EXHAUSTED', 'An unsigned identifier space is exhausted'],
      15: ['INTERNAL', 'An internal invariant was not satisfied']
    };
    const [name, message] = errors[code] || ['UNKNOWN', 'Unrecognised HyrxWASM status code'];
    return { code, name, message };
  }

  /// Explicitly clear the per-instance status register.
  clearLastError() {
    this._exports().hyrx_clear_error();
    return true;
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
  purgeQueue(name) {
    return this._writeString(name, (ptr) => {
      const count = this._exports().hyrx_purge_queue(ptr);
      if (count < 0) throw new Error('Queue does not exist or could not be purged');
      return count;
    });
  }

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
  publish(routingKey, payload, exchangeName, metadata = {}) {
    const exp = this._exports();
    const rkBytes = this._encodeString(routingKey, 'routingKey');
    const exBytes = this._encodeString(exchangeName, 'exchangeName');
    const payloadBytes = this._encodePayload(payload);
    const meta = this._encodeMetadata(metadata);
    const total = rkBytes.length + 1 + exBytes.length + 1 + payloadBytes.length + meta.headerBytes.length + meta.contentPropertiesBytes.length;
    const ptr = this._ensureScratch(total);
    const view = new Uint8Array(exp.memory.buffer);
    let off = ptr;
    view.set(rkBytes, off); off += rkBytes.length; view[off++] = 0;
    view.set(exBytes, off); off += exBytes.length; view[off++] = 0;
    const payloadStart = off;
    view.set(payloadBytes, off); off += payloadBytes.length;
    const headersStart = off;
    view.set(meta.headerBytes, off); off += meta.headerBytes.length;
    const propertiesStart = off;
    view.set(meta.contentPropertiesBytes, off);
    return exp.hyrx_publish_with_envelope(
      ptr, payloadStart, payloadBytes.length, ptr + rkBytes.length + 1,
      meta.messageId, headersStart, meta.headerBytes.length,
      propertiesStart, meta.contentPropertiesBytes.length
    );
  }

  /// Publish directly to a queue (default exchange).
  publishToQueue(routingKey, payload, queueName, metadata = {}) {
    const exp = this._exports();
    const rkBytes = this._encodeString(routingKey, 'routingKey');
    const qnBytes = this._encodeString(queueName, 'queueName');
    const payloadBytes = this._encodePayload(payload);
    const meta = this._encodeMetadata(metadata);
    const total = rkBytes.length + 1 + qnBytes.length + 1 + payloadBytes.length + meta.headerBytes.length + meta.contentPropertiesBytes.length;
    const ptr = this._ensureScratch(total);
    const view = new Uint8Array(exp.memory.buffer);
    let off = ptr;
    view.set(rkBytes, off); off += rkBytes.length; view[off++] = 0;
    view.set(qnBytes, off); off += qnBytes.length; view[off++] = 0;
    const payloadStart = off;
    view.set(payloadBytes, off); off += payloadBytes.length;
    const headersStart = off;
    view.set(meta.headerBytes, off); off += meta.headerBytes.length;
    const propertiesStart = off;
    view.set(meta.contentPropertiesBytes, off);
    return exp.hyrx_publish_to_queue_with_envelope(
      ptr, payloadStart, payloadBytes.length, ptr + rkBytes.length + 1,
      meta.messageId, headersStart, meta.headerBytes.length,
      propertiesStart, meta.contentPropertiesBytes.length
    );
  }

  /// Atomically publish one message to a unique set of queues.
  publishToQueues(routingKey, payload, queueNames, metadata = {}) {
    if (!Array.isArray(queueNames) || queueNames.length === 0 || queueNames.length > 256) {
      throw new RangeError('queueNames must contain between 1 and 256 queue names');
    }
    const exp = this._exports();
    const rkBytes = this._encodeString(routingKey, 'routingKey');
    const queueBytes = queueNames.map(name => this._encodeString(name, 'queueName'));
    const payloadBytes = this._encodePayload(payload);
    const meta = this._encodeMetadata(metadata);
    const stringBytes = rkBytes.length + 1 + queueBytes.reduce((sum, bytes) => sum + bytes.length + 1, 0);
    const dataBytes = stringBytes + payloadBytes.length + meta.headerBytes.length + meta.contentPropertiesBytes.length;
    const pointerOffset = (dataBytes + 3) & ~3;
    const total = pointerOffset + queueNames.length * 4;
    const ptr = this._ensureScratch(total);
    const memory = new Uint8Array(exp.memory.buffer);
    let offset = ptr;
    memory.set(rkBytes, offset); offset += rkBytes.length; memory[offset++] = 0;
    const pointerArray = new Uint32Array(exp.memory.buffer, ptr + pointerOffset, queueNames.length);
    for (let i = 0; i < queueBytes.length; i++) {
      pointerArray[i] = offset;
      memory.set(queueBytes[i], offset); offset += queueBytes[i].length; memory[offset++] = 0;
    }
    const payloadStart = offset;
    memory.set(payloadBytes, offset); offset += payloadBytes.length;
    const headersStart = offset;
    memory.set(meta.headerBytes, offset); offset += meta.headerBytes.length;
    const propertiesStart = offset;
    memory.set(meta.contentPropertiesBytes, offset);
    return exp.hyrx_publish_to_queues_with_envelope(
      ptr, payloadStart, payloadBytes.length, ptr + pointerOffset, queueNames.length,
      meta.messageId, headersStart, meta.headerBytes.length,
      propertiesStart, meta.contentPropertiesBytes.length
    );
  }

  /// Register a consumer. Returns consumer id.
  consume(queueName, prefetch = 256) {
    if (!Number.isInteger(prefetch) || prefetch < 1 || prefetch > 65536) {
      throw new RangeError('prefetch must be an integer between 1 and 65536');
    }
    return this._writeString(queueName, (ptr) => {
      const exp = this._exports();
      const id = prefetch === 256
        ? exp.hyrx_consume(ptr)
        : exp.hyrx_consume_with_prefetch(ptr, prefetch);
      return this._publicUint64(id, 'consumerId');
    });
  }

  /// Deliver next message for a consumer.
  /// Returns delivery tag, or 0 if none.
  nextMessage(consumerId) {
    return this._publicUint64(this._exports().hyrx_next_message(this._toUint64(consumerId, 'consumerId')), 'deliveryTag');
  }

  /// Read payload of a delivered message. Returns Uint8Array.
  readPayload(consumerId, deliveryTag) {
    const exp = this._exports();
    const consumer = this._toUint64(consumerId, 'consumerId');
    const tag = this._toUint64(deliveryTag, 'deliveryTag');
    const sizePtr = this._ensureScratch(4);
    const payloadPtr = exp.hyrx_payload_ptr(consumer, tag, sizePtr);
    if (!payloadPtr) throw new Error('Invalid or unavailable delivery');
    const size = new DataView(exp.memory.buffer).getUint32(sizePtr, true);
    if (size === 0) return new Uint8Array(0);
    // The raw pointer is borrowed only while the delivery remains outstanding.
    // Return one owned JS copy so callers may safely acknowledge immediately.
    return new Uint8Array(exp.memory.buffer, payloadPtr, size).slice();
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

  /// Discard a delivery without requeueing.
  discard(consumerId, deliveryTag) {
    return this._exports().hyrx_discard(
      this._toUint64(consumerId, 'consumerId'), this._toUint64(deliveryTag, 'deliveryTag')
    );
  }

  /// Unregister a consumer.
  unregisterConsumer(consumerId) {
    return this._exports().hyrx_unregister_consumer(this._toUint64(consumerId, 'consumerId'));
  }

  /// Read application-supplied message ID and string headers from a delivery.
  /// Header values are returned as a Map to avoid object-key/prototype ambiguity.
  readMetadata(consumerId, deliveryTag) {
    const exp = this._exports();
    const consumer = this._toUint64(consumerId, 'consumerId');
    const tag = this._toUint64(deliveryTag, 'deliveryTag');
    return this._readMetadata(exp, consumer, tag, true);
  }

  // Combined hot-path read: the payload-pointer call validates the outstanding
  // delivery, so metadata does not need a second payload_size ABI round-trip.
  readDelivery(consumerId, deliveryTag) {
    const exp = this._exports();
    const consumer = this._toUint64(consumerId, 'consumerId');
    const tag = this._toUint64(deliveryTag, 'deliveryTag');
    const sizePtr = this._ensureScratch(4);
    const payloadPtr = exp.hyrx_payload_ptr(consumer, tag, sizePtr);
    if (!payloadPtr) throw new Error('Invalid or unavailable delivery');
    const payloadSize = new DataView(exp.memory.buffer).getUint32(sizePtr, true);
    const body = payloadSize === 0
      ? EMPTY_BYTES
      : new Uint8Array(exp.memory.buffer, payloadPtr, payloadSize).slice();
    const metadata = this._readMetadata(exp, consumer, tag, false);
    return { body, metadata };
  }

  _readMetadata(exp, consumer, tag, validatePayload) {
    if (validatePayload && exp.hyrx_payload_size(consumer, tag) < 0) {
      throw new Error('Invalid or unavailable delivery');
    }
    const messageId = BigInt.asUintN(64, exp.hyrx_delivery_message_id(consumer, tag));
    const deliveryCount = exp.hyrx_delivery_count(consumer, tag);
    if (deliveryCount === 0) throw new Error('Invalid or unavailable delivery');
    const headerSize = exp.hyrx_delivery_headers_size(consumer, tag);
    if (headerSize < 0) throw new Error('Invalid or unavailable delivery');

    const headers = new Map();
    if (headerSize > 0) {
      const ptr = this._ensureScratch(headerSize);
      const written = exp.hyrx_read_delivery_headers(consumer, tag, ptr, headerSize);
      if (written !== headerSize) throw new Error('Incomplete message-header read');
      const bytes = new Uint8Array(exp.memory.buffer, ptr, written).slice();
      const decoder = new TextDecoder('utf-8', { fatal: true });
      let offset = 0;
      while (offset < bytes.length) {
        let keyEnd = offset;
        while (keyEnd < bytes.length && bytes[keyEnd] !== 0) keyEnd++;
        if (keyEnd === bytes.length) throw new Error('Malformed message-header key encoding');
        const key = decoder.decode(bytes.subarray(offset, keyEnd));
        offset = keyEnd + 1;
        let valueEnd = offset;
        while (valueEnd < bytes.length && bytes[valueEnd] !== 0) valueEnd++;
        if (valueEnd === bytes.length) throw new Error('Malformed message-header value encoding');
        const value = decoder.decode(bytes.subarray(offset, valueEnd));
        offset = valueEnd + 1;
        headers.set(key, value);
      }
    }
    const contentPropertiesSize = exp.hyrx_delivery_content_properties_size(consumer, tag);
    if (contentPropertiesSize < 0) throw new Error('Invalid or unavailable delivery');
    let contentProperties = EMPTY_BYTES;
    if (contentPropertiesSize > 0) {
      const ptr = this._ensureScratch(contentPropertiesSize);
      const written = exp.hyrx_read_delivery_content_properties(consumer, tag, ptr, contentPropertiesSize);
      if (written !== contentPropertiesSize) throw new Error('Incomplete AMQP content-property read');
      contentProperties = new Uint8Array(exp.memory.buffer, ptr, written).slice();
    }
    return { messageId, deliveryCount, headers, contentProperties };
  }

  /// Get engine statistics.
  stats() {
    const exp = this._exports();
    const mem = exp.memory;
    // Use stack-allocated output via a small WASM call.
    // We'll read from the stats function output.
    // For simplicity, use the WASM memory directly.
    const ptr = this._ensureScratch(48);
    exp.hyrx_stats(ptr, ptr + 8, ptr + 16, ptr + 24, ptr + 32, ptr + 40);
    const view = new DataView(exp.memory.buffer);
    return {
      published: this._publicUint64(view.getBigUint64(ptr, true), 'published'),
      delivered: this._publicUint64(view.getBigUint64(ptr + 8, true), 'delivered'),
      acknowledged: this._publicUint64(view.getBigUint64(ptr + 16, true), 'acknowledged'),
      rejected: this._publicUint64(view.getBigUint64(ptr + 24, true), 'rejected'),
      queues: view.getUint32(ptr + 32, true),
      consumers: view.getUint32(ptr + 40, true),
    };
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
      if (this._ready) {
        this._releaseScratch(this._instance.exports);
        this._instance.exports.hyrx_shutdown();
      }
      this._instance = null;
    }
    this._scratchPtr = 0;
    this._scratchCapacity = 0;
    this._ready = false;
  }

  // ---- Internal helpers ----

  _encodeString(value, label) {
    if (typeof value !== 'string' || value.includes('\0')) {
      throw new TypeError(`${label} must be a string without NUL characters`);
    }
    const bytes = UTF8_ENCODER.encode(value);
    if (bytes.length > 255) throw new RangeError(`${label} exceeds 255 UTF-8 bytes`);
    return bytes;
  }

  _encodePayload(payload) {
    let bytes;
    if (typeof payload === 'string') bytes = UTF8_ENCODER.encode(payload);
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

  _publicUint64(value, label) {
    // WebAssembly exposes i64 results as signed BigInts in JavaScript even
    // when the C ABI declares uint64_t. Restore the unsigned bit pattern
    // before applying the safe-Number representation policy.
    const integer = BigInt.asUintN(64, typeof value === 'bigint' ? value : BigInt(value));
    return integer <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(integer) : integer;
  }

  _encodeMetadata(metadata = {}) {
    if (metadata === null || typeof metadata !== 'object' || Array.isArray(metadata)) {
      throw new TypeError('metadata must be an object');
    }
    // Most embedded publishes carry no application headers/message ID. Avoid
    // allocating a Map, entries array and encoded-header buffer in that case.
    if (metadata.messageId == null && metadata.headers == null) {
      const rawProperties = metadata.contentProperties ?? EMPTY_BYTES;
      let contentPropertiesBytes;
      if (rawProperties instanceof Uint8Array) contentPropertiesBytes = rawProperties;
      else if (rawProperties instanceof ArrayBuffer) contentPropertiesBytes = new Uint8Array(rawProperties);
      else if (ArrayBuffer.isView(rawProperties)) {
        contentPropertiesBytes = new Uint8Array(rawProperties.buffer, rawProperties.byteOffset, rawProperties.byteLength);
      } else throw new TypeError('metadata.contentProperties must be binary');
      if (contentPropertiesBytes.length > 1024 * 1024) throw new RangeError('content properties exceed the 1 MiB HyrxWASM limit');
      return { messageId: 0n, headerBytes: EMPTY_BYTES, contentPropertiesBytes };
    }
    const messageId = this._toUint64(metadata.messageId ?? 0n, 'messageId');
    const rawHeaders = metadata.headers ?? new Map();
    let entries;
    if (rawHeaders instanceof Map) entries = Array.from(rawHeaders.entries());
    else if (typeof rawHeaders === 'object' && !Array.isArray(rawHeaders)) entries = Object.entries(rawHeaders);
    else throw new TypeError('metadata.headers must be a Map or plain object');
    if (entries.length > 16) throw new RangeError('metadata supports at most 16 headers');

    const encoder = UTF8_ENCODER;
    const encoded = [];
    let total = 0;
    for (const [key, value] of entries) {
      if (typeof key !== 'string' || typeof value !== 'string' ||
          key.includes('\0') || value.includes('\0')) {
        throw new TypeError('header keys and values must be strings without NUL characters');
      }
      const keyBytes = encoder.encode(key);
      const valueBytes = encoder.encode(value);
      if (keyBytes.length === 0 || keyBytes.length >= 128 || valueBytes.length >= 256) {
        throw new RangeError('header key/value exceeds the 127/255 UTF-8 byte limits');
      }
      encoded.push([keyBytes, valueBytes]);
      total += keyBytes.length + 1 + valueBytes.length + 1;
    }
    const headerBytes = new Uint8Array(total);
    let offset = 0;
    for (const [keyBytes, valueBytes] of encoded) {
      headerBytes.set(keyBytes, offset); offset += keyBytes.length; headerBytes[offset++] = 0;
      headerBytes.set(valueBytes, offset); offset += valueBytes.length; headerBytes[offset++] = 0;
    }
    const rawProperties = metadata.contentProperties ?? new Uint8Array(0);
    let contentPropertiesBytes;
    if (rawProperties instanceof Uint8Array) contentPropertiesBytes = rawProperties;
    else if (rawProperties instanceof ArrayBuffer) contentPropertiesBytes = new Uint8Array(rawProperties);
    else if (ArrayBuffer.isView(rawProperties)) {
      contentPropertiesBytes = new Uint8Array(rawProperties.buffer, rawProperties.byteOffset, rawProperties.byteLength);
    } else throw new TypeError('metadata.contentProperties must be binary');
    if (contentPropertiesBytes.length > 1024 * 1024) throw new RangeError('content properties exceed the 1 MiB HyrxWASM limit');
    return { messageId, headerBytes, contentPropertiesBytes };
  }

  _safeNumber(value, label) {
    const integer = typeof value === 'bigint' ? value : BigInt(value);
    if (integer < BigInt(Number.MIN_SAFE_INTEGER) || integer > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(`${label} exceeds JavaScript's safe integer range; use the raw WASM BigInt ABI`);
    }
    return Number(integer);
  }

  _ensureScratch(size) {
    const exp = this._exports();
    if (!Number.isInteger(size) || size < 1 || size > 0xffffffff) {
      throw new RangeError('Scratch allocation size is outside the WASM32 range');
    }
    if (this._scratchPtr && this._scratchCapacity >= size) return this._scratchPtr;
    const ptr = exp.hyrx_alloc(size);
    if (!ptr) throw new RangeError('HyrxWASM linear memory allocation failed');
    const previous = this._scratchPtr;
    this._scratchPtr = ptr;
    this._scratchCapacity = size;
    if (previous) exp.hyrx_free(previous);
    return ptr;
  }

  _releaseScratch(exp = this._exports()) {
    if (this._scratchPtr) exp.hyrx_free(this._scratchPtr);
    this._scratchPtr = 0;
    this._scratchCapacity = 0;
  }

  _writeString(str, fn) {
    const exp = this._exports();
    const bytes = this._encodeString(str, 'string');
    const ptr = this._ensureScratch(bytes.length + 1);
    const view = new Uint8Array(exp.memory.buffer);
    view.set(bytes, ptr);
    view[ptr + bytes.length] = 0;
    return fn(ptr);
  }

  _writeStrings(strs, fn) {
    const exp = this._exports();
    if (strs.length === 0) return fn([]);
    const encoded = strs.map(str => this._encodeString(str, 'string'));
    const total = encoded.reduce((sum, bytes) => sum + bytes.length + 1, 0);
    const ptr = this._ensureScratch(total);
    const view = new Uint8Array(exp.memory.buffer);
    const pointers = new Array(encoded.length);
    let offset = ptr;
    for (let i = 0; i < encoded.length; i++) {
      pointers[i] = offset;
      view.set(encoded[i], offset);
      offset += encoded[i].length;
      view[offset++] = 0;
    }
    return fn(pointers);
  }

  _listNames(funcName) {
    const exp = this._exports();
    let bufSize = 128;
    while (bufSize <= 1024 * 1024) {
      const bufPtr = this._ensureScratch(bufSize);
      const len = exp[funcName](bufPtr, bufSize);
      if (len > bufSize) {
        bufSize = len;
        continue;
      }
      if (len === 0) return [];
      const bytes = new Uint8Array(exp.memory.buffer, bufPtr, len).slice();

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
