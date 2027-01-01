import { HyrxEngine } from './hyrx.js';
import { AMQPError, AMQP_REPLY, AMQPCapabilities, basicProperties, message } from './amqp_semantics.js';
import { encodeBasicContentHeader, decodeBasicContentHeader } from './amqp_content_header.js';

function hasUnsupportedArguments(value) {
  if (value === undefined || value === null) return false;
  if (value instanceof Map) return value.size > 0;
  if (typeof value !== 'object' || Array.isArray(value)) return true;
  return Object.keys(value).length > 0;
}

/**
 * Embedded, offline AMQP operation facade over HyrxEngine.
 *
 * This is intentionally a declared profile, not a claim of full broker
 * equivalence: unsupported AMQP flags fail with protocol errors rather than
 * being silently ignored. The API has no network dependency.
 */
export class AMQPEmbeddedConnection {
  constructor(engine, { ownsEngine = false } = {}) {
    if (!engine || engine.ready !== true) throw new TypeError('An initialized HyrxEngine is required');
    this.engine = engine;
    this.ownsEngine = ownsEngine;
    this.channels = new Map();
    this.exchangeTypes = new Map([['', 'direct'], ['amq.direct', 'direct'], ['amq.fanout', 'fanout'], ['amq.topic', 'topic']]);
    this.nextChannelId = 1;
    this.closed = false;
    this.capabilities = new AMQPCapabilities({
      typedFieldTables: true,
      contentProperties: true,
      messageProperties: true,
      messageHeadersFieldTable: true,
      queueArguments: false,
      bindingArguments: false,
      exchangeArguments: false,
      publisherConfirms: true,
      mandatoryReturns: true,
      transactions: false
    });
  }

  static async create({ queueCapacity = 1024, wasmUrl = 'hyrx.wasm' } = {}) {
    const engine = new HyrxEngine();
    await engine.init(queueCapacity, wasmUrl);
    return new AMQPEmbeddedConnection(engine, { ownsEngine: true });
  }

  createChannel() {
    this._assertOpen();
    if (this.nextChannelId > 65535) {
      throw new AMQPError(AMQP_REPLY.RESOURCE_ERROR, 'Channel identifier space exhausted', 0, 0, 'connection');
    }
    const id = this.nextChannelId++;
    const channel = new AMQPEmbeddedChannel(this, id);
    this.channels.set(id, channel);
    return channel;
  }

  close() {
    if (this.closed) return;
    for (const channel of this.channels.values()) channel.close();
    this.channels.clear();
    this.closed = true;
    if (this.ownsEngine) this.engine.shutdown();
  }

  _assertOpen() {
    if (this.closed) throw new AMQPError(AMQP_REPLY.CONNECTION_FORCED, 'Connection is closed', 0, 0, 'connection');
  }
}

export class AMQPEmbeddedChannel {
  constructor(connection, id) {
    this.connection = connection;
    this.engine = connection.engine;
    this.id = id;
    this.closed = false;
    this.consumers = new Map();
    this.nextConsumerTag = 1;
    this.exchangeTypes = connection.exchangeTypes;
    this.confirmMode = false;
    this.publishSequence = 0n;
  }

  declareExchange(name, type = 'direct', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['passive', 'durable', 'autoDelete', 'internal', 'noWait']);
      if (type === 'headers') this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'headers exchange is not implemented by the embedded WASM engine', 40, 10);
      if (!['direct', 'fanout', 'topic'].includes(type)) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, `Unsupported exchange type: ${type}`, 40, 10);
      if (options.passive) {
        if (!this.engine.hasExchange(name)) this._fail(AMQP_REPLY.NOT_FOUND, `Exchange ${name} does not exist`, 40, 10);
        return { exchange: name };
      }
      if (options.durable || options.autoDelete || options.internal || options.noWait) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Durability, auto-delete, internal and no-wait exchange flags are outside the volatile embedded profile', 40, 10);
      }
      if (this.engine.hasExchange(name)) {
        const existingType = this.exchangeTypes.get(name);
        if (existingType !== type) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Exchange redeclared with inequivalent or unknown type', 40, 10);
        return { exchange: name };
      }
      if (!this.engine.declareExchange(name, type)) this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Exchange declaration failed', 40, 10);
      this.exchangeTypes.set(name, type);
      return { exchange: name };
    });
  }

  declareQueue(name, options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['passive', 'durable', 'exclusive', 'autoDelete', 'noWait', 'arguments']);
      if (options.passive) {
        if (!this.engine.hasQueue(name)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${name} does not exist`, 50, 10);
        return { queue: name, messageCount: this.engine.getQueueDepth(name) };
      }
      if (!name) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Server-generated queue names are not supported by the embedded profile', 50, 10);
      if (options.durable || options.exclusive || options.autoDelete || options.noWait ||
          hasUnsupportedArguments(options.arguments)) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Durable, exclusive, auto-delete, no-wait and argument-bearing queues are outside the volatile embedded profile', 50, 10);
      }
      if (!this.engine.hasQueue(name) && !this.engine.declareQueue(name)) {
        this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Queue declaration failed', 50, 10);
      }
      return { queue: name, messageCount: this.engine.getQueueDepth(name), consumerCount: 0 };
    });
  }

  bindQueue(queue, exchange, routingKey = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['noWait', 'arguments']);
      if (options.noWait || (hasUnsupportedArguments(options.arguments))) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Binding arguments and no-wait are outside the embedded profile', 50, 20);
      }
      if (!this.engine.bindQueue(queue, exchange, routingKey)) {
        this._fail(AMQP_REPLY.NOT_FOUND, 'Queue or exchange not found, or binding already exists', 50, 20);
      }
      return true;
    });
  }

  unbindQueue(queue, exchange, routingKey = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['arguments']);
      if (hasUnsupportedArguments(options.arguments)) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Argument-bearing unbind is outside the embedded profile', 50, 50);
      }
      if (!this.engine.unbindQueue(queue, exchange, routingKey)) {
        this._fail(AMQP_REPLY.NOT_FOUND, 'Binding, queue or exchange not found', 50, 50);
      }
      return true;
    });
  }

  deleteQueue(name, options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['ifUnused', 'ifEmpty', 'noWait']);
      if (options.ifUnused || options.ifEmpty || options.noWait) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Conditional and no-wait queue deletion are outside the embedded profile', 50, 40);
      }
      if (this.engine.deleteQueue(name) < 0) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${name} does not exist`, 50, 40);
      return true;
    });
  }

  deleteExchange(name, options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['ifUnused', 'noWait']);
      if (options.ifUnused || options.noWait) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Conditional and no-wait exchange deletion are outside the embedded profile', 40, 20);
      if (this.engine.deleteExchange(name) < 0) this._fail(AMQP_REPLY.NOT_FOUND, `Exchange ${name} does not exist`, 40, 20);
      this.exchangeTypes.delete(name);
      return true;
    });
  }

  confirmSelect() {
    this._assertOpen();
    this.confirmMode = true;
    return true;
  }

  waitForConfirms() {
    this._assertOpen();
    return true; // Embedded publish operations complete synchronously.
  }

  publish(exchange, routingKey, body, { mandatory = false, properties = {} } = {}) {
    return this._operation(() => {
      if (mandatory) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Mandatory returns are not implemented by the embedded engine', 60, 40);
      if (!properties || typeof properties !== 'object' || Array.isArray(properties) ||
          (properties instanceof Map ? properties.size > 0 : Object.keys(properties).length > 0)) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'AMQP content properties are not yet persisted by the WASM message ABI', 60, 40);
      }
      const canonical = message({ body, properties, routingKey, exchange });
      const contentProperties = encodeBasicContentHeader(canonical.properties, BigInt(canonical.body.byteLength));
      const metadata = { contentProperties };
      const count = exchange === ''
        ? this.engine.publishToQueue(routingKey, canonical.body, routingKey, metadata)
        : this.engine.publish(routingKey, canonical.body, exchange, metadata);
      // AMQP basic.publish silently discards an unroutable message unless mandatory is set.
      const returned = mandatory && count === 0 ? Object.freeze({
        replyCode: AMQP_REPLY.NO_ROUTE,
        replyText: 'NO_ROUTE',
        exchange,
        routingKey,
        body: canonical.body.slice(),
        properties: canonical.properties
      }) : null;
      const confirm = this.confirmMode ? Object.freeze({ sequence: ++this.publishSequence, ack: true }) : null;
      return Object.freeze({ routed: count, returned, confirm });
    });
  }

  consume(queue, { prefetch = 256, noAck = false, exclusive = false, noLocal = false, arguments: args = {} } = {}) {
    return this._operation(() => {
      if (noAck || exclusive || noLocal || hasUnsupportedArguments(args)) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'no-ack, exclusive, no-local and consumer arguments are outside the embedded profile', 60, 20);
      }
      if (!this.engine.hasQueue(queue)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${queue} does not exist`, 50, 20);
      const id = this.engine.consume(queue, prefetch);
      if (!id) this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Consumer registration failed', 60, 20);
      const tag = `hyrx-${this.id}-${this.nextConsumerTag++}`;
      this.consumers.set(tag, id);
      return { consumerTag: tag };
    });
  }

  /** Poll one delivery for a consumer tag; returns null when no message is ready. */
  nextDelivery(consumerTag) {
    return this._operation(() => {
      const id = this.consumers.get(consumerTag);
      if (!id) this._fail(AMQP_REPLY.NOT_FOUND, `Consumer ${consumerTag} does not exist`, 60, 60);
      const deliveryTag = this.engine.nextMessage(id);
      if (!deliveryTag) return null;
      const body = this.engine.readPayload(id, deliveryTag);
      const metadata = this.engine.readMetadata(id, deliveryTag);
      const decodedHeader = metadata.contentProperties.length
        ? decodeBasicContentHeader(metadata.contentProperties)
        : null;
      if (decodedHeader && decodedHeader.bodySize !== BigInt(body.byteLength)) {
        this._fail(AMQP_REPLY.INTERNAL_ERROR, 'Stored AMQP body-size property does not match payload length', 60, 0);
      }
      return Object.freeze({
        consumerTag,
        deliveryTag,
        body,
        properties: decodedHeader?.properties ?? basicProperties(),
        metadata,
        acknowledge: () => this.acknowledge(consumerTag, deliveryTag),
        reject: (requeue = true) => this.reject(consumerTag, deliveryTag, requeue)
      });
    });
  }

  acknowledge(consumerTag, deliveryTag) {
    return this._operation(() => {
      const id = this.consumers.get(consumerTag);
      if (!id || !this.engine.acknowledge(id, deliveryTag)) {
        this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding for this consumer', 60, 80);
      }
      return true;
    });
  }

  reject(consumerTag, deliveryTag, requeue = true) {
    return this._operation(() => {
      if (requeue !== true) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Dead-letter/reject-without-requeue semantics are not implemented', 60, 90);
      const id = this.consumers.get(consumerTag);
      if (!id || !this.engine.reject(id, deliveryTag)) {
        this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding for this consumer', 60, 90);
      }
      return true;
    });
  }

  cancel(consumerTag) {
    return this._operation(() => {
      const id = this.consumers.get(consumerTag);
      if (!id) this._fail(AMQP_REPLY.NOT_FOUND, `Consumer ${consumerTag} does not exist`, 60, 30);
      this.engine.unregisterConsumer(id);
      this.consumers.delete(consumerTag);
      return true;
    });
  }

  close() {
    if (this.closed) return;
    for (const id of this.consumers.values()) this.engine.unregisterConsumer(id);
    this.consumers.clear();
    this.closed = true;
    this.connection.channels.delete(this.id);
  }

  _assertOptions(options, allowed) {
    if (!options || typeof options !== 'object' || Array.isArray(options)) {
      this._fail(AMQP_REPLY.SYNTAX_ERROR, 'Operation options must be an object', 0, 0);
    }
    for (const key of Object.keys(options)) {
      if (!allowed.includes(key)) this._fail(AMQP_REPLY.SYNTAX_ERROR, `Unknown operation option: ${key}`, 0, 0);
    }
  }

  _assertOpen() {
    this.connection._assertOpen();
    if (this.closed) throw new AMQPError(AMQP_REPLY.CHANNEL_ERROR, 'Channel is closed', 0, 0);
  }

  _fail(code, text, classId, methodId) {
    throw new AMQPError(code, text, classId, methodId, 'channel');
  }

  _operation(fn) {
    this._assertOpen();
    try { return fn(); }
    catch (error) {
      if (error instanceof AMQPError && error.scope === 'channel') this.close();
      throw error;
    }
  }
}
