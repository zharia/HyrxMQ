import { HyrxEngine } from './hyrx.js';
import { AMQPError, AMQP_REPLY, AMQPCapabilities, basicProperties, fieldTable, message } from './amqp_semantics.js';
import { encodeBasicContentHeader, decodeBasicContentHeader } from './amqp_content_header.js';


function fieldValueEqual(left, right) {
  if (!left || !right || left.type !== right.type) return false;
  const a = left.value, b = right.value;
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    return a.length === b.length && a.every((value, index) => value === b[index]);
  }
  if (a instanceof Map && b instanceof Map) {
    if (a.size !== b.size) return false;
    for (const [key, value] of a) if (!fieldValueEqual(value, b.get(key))) return false;
    return true;
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((value, index) => fieldValueEqual(value, b[index]));
  }
  return Object.is(a, b);
}

function headerBindingMatches(binding, headers) {
  const modeValue = binding.arguments.get('x-match')?.value ?? 'all';
  const mode = modeValue instanceof Uint8Array ? new TextDecoder('utf-8', { fatal: true }).decode(modeValue) : modeValue;
  if (mode !== 'all' && mode !== 'any') throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'x-match must be all or any', 50, 20, 'channel');
  const criteria = [...binding.arguments].filter(([key]) => key !== 'x-match');
  const matches = criteria.map(([key, value]) => headers.has(key) && fieldValueEqual(headers.get(key), value));
  return mode === 'all' ? matches.every(Boolean) : matches.some(Boolean);
}

function hasUnsupportedArguments(value) {
  if (value === undefined || value === null) return false;
  if (value instanceof Map) return value.size > 0;
  if (typeof value !== 'object' || Array.isArray(value)) return true;
  return Object.keys(value).length > 0;
}

function topicRoutingMatches(pattern, routingKey) {
  const patterns = String(pattern).split('.');
  const keys = String(routingKey).split('.');
  const match = (pi, ki) => {
    while (pi < patterns.length) {
      const part = patterns[pi];
      if (part === '#') {
        if (pi === patterns.length - 1) return true;
        for (let next = ki; next <= keys.length; next++) if (match(pi + 1, next)) return true;
        return false;
      }
      if (ki >= keys.length || (part !== '*' && part !== keys[ki])) return false;
      pi++; ki++;
    }
    return ki === keys.length;
  };
  return match(0, 0);
}

function alternateExchangeName(argumentsTable) {
  const value = argumentsTable?.get('alternate-exchange');
  if (!value) return null;
  if (value.type !== 'longstr') throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'alternate-exchange must be a longstr', 40, 10, 'channel');
  if (value.value instanceof Uint8Array) return new TextDecoder('utf-8', { fatal: true }).decode(value.value);
  if (typeof value.value !== 'string') throw new AMQPError(AMQP_REPLY.PRECONDITION_FAILED, 'alternate-exchange must be UTF-8 text', 40, 10, 'channel');
  return value.value;
}

const EMPTY_PUBLISH_PROPERTIES = Object.freeze({});
const DEFAULT_PUBLISH_OPTIONS = Object.freeze({ properties: EMPTY_PUBLISH_PROPERTIES });

let nextEmbeddedConnectionId = 1;
const ENGINE_STATES = new WeakMap();

function stateForEngine(engine) {
  const instanceIdentity = engine._instance ?? engine;
  let state = ENGINE_STATES.get(engine);
  if (state && state.instanceIdentity === instanceIdentity) return state;
  const exchangeTypes = new Map([
    ['', 'direct'], ['amq.direct', 'direct'], ['amq.fanout', 'fanout'],
    ['amq.topic', 'topic'], ['amq.headers', 'headers']
  ]);
  const exchangeMetadata = new Map([...exchangeTypes].map(([name, type]) => [name, {
    type, durable: true, autoDelete: false, internal: false,
    arguments: new Map(), predeclared: true, hadBinding: false
  }]));
  state = {
    instanceIdentity,
    exchangeTypes,
    exchangeMetadata,
    headersBindings: new Map([['amq.headers', []]]),
    exchangeBindings: new Map(),
    queueMetadata: new Map(),
    queueConsumers: new Map(),
    exclusiveConsumers: new Map(),
    channels: new Set(),
    nextGeneratedQueue: 1
  };
  ENGINE_STATES.set(engine, state);
  return state;
}

function fieldTablesEqual(left, right) {
  const a = fieldTable(left ?? new Map());
  const b = fieldTable(right ?? new Map());
  if (a.size !== b.size) return false;
  for (const [key, value] of a) if (!fieldValueEqual(value, b.get(key))) return false;
  return true;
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
    this.shared = stateForEngine(engine);
    this.connectionId = nextEmbeddedConnectionId++;
    this.channels = new Map();
    this.exchangeTypes = this.shared.exchangeTypes;
    this.exchangeMetadata = this.shared.exchangeMetadata;
    this.headersBindings = this.shared.headersBindings;
    this.exchangeBindings = this.shared.exchangeBindings;
    this.queueMetadata = this.shared.queueMetadata;
    this.queueConsumers = this.shared.queueConsumers;
    this.exclusiveConsumers = this.shared.exclusiveConsumers;
    this.nextChannelId = 1;
    this.closed = false;
    this.capabilities = new AMQPCapabilities({
      typedFieldTables: true,
      contentProperties: true,
      messageProperties: true,
      messageHeadersFieldTable: true,
      queueArguments: false,
      bindingArguments: true,
      exchangeArguments: true,
      alternateExchange: true,
      exchangeToExchangeBindings: true,
      publisherConfirms: true,
      mandatoryReturns: true,
      transactions: false,
      channelScopedDeliveryTags: true,
      basicGet: true,
      consumerNoAck: true,
      exclusiveConsumers: true,
      qosPerConsumer: true,
      qosGlobal: true,
      qosPrefetchSize: true,
      noLocal: false,
      recoverRequeueFalse: true,
      multiAck: true,
      recover: true,
      negativeAcknowledge: true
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
    this.shared.channels.add(channel);
    return channel;
  }

  close() {
    if (this.closed) return;
    for (const channel of [...this.channels.values()]) channel.close();
    this.channels.clear();
    for (const [name, metadata] of [...this.queueMetadata]) {
      if (metadata.exclusive && metadata.owner === this) this._deleteQueueInternal(name);
    }
    this.closed = true;
    if (this.ownsEngine) this.engine.shutdown();
  }

  _deleteQueueInternal(name) {
    if (!this.engine.hasQueue(name)) return false;
    // Unregister every engine-side consumer before deleting the queue. Merely
    // removing facade bookkeeping leaves orphaned engine consumers which can
    // retain queue state and violate accounting invariants.
    for (const channel of this.shared.channels) {
      for (const [tag, consumer] of [...channel.consumers]) {
        if (consumer.queue !== name) continue;
        this.engine.unregisterConsumer(consumer.id);
        channel.consumers.delete(tag);
        const active = this.queueConsumers.get(name);
        active?.delete(consumer.owner);
        if (this.exclusiveConsumers.get(name) === consumer.owner) this.exclusiveConsumers.delete(name);
      }
      for (const [tag, item] of [...channel.pendingDeliveries]) {
        if (item.queue !== name) continue;
        if (item.autoCancel) {
          this.engine.unregisterConsumer(item.consumerId);
          channel.temporaryConsumers.delete(item.consumerId);
        }
        channel.pendingDeliveries.delete(tag);
      }
      channel.redeliveryQueue = channel.redeliveryQueue.filter(item => item.queue !== name);
    }
    this.engine.deleteQueue(name);
    this.queueConsumers.delete(name);
    this.exclusiveConsumers.delete(name);
    this.queueMetadata.delete(name);
    const affectedExchanges = new Set();
    for (const [exchange, bindings] of this.exchangeBindings) {
      for (let i = bindings.length - 1; i >= 0; i--) {
        if (bindings[i].queue === name) { bindings.splice(i, 1); affectedExchanges.add(exchange); }
      }
    }
    for (const [exchange, bindings] of this.headersBindings) {
      for (let i = bindings.length - 1; i >= 0; i--) {
        if (bindings[i].queue === name) { bindings.splice(i, 1); affectedExchanges.add(exchange); }
      }
    }
    for (const exchange of affectedExchanges) this._maybeAutoDeleteExchange(exchange);
    return true;
  }

  _maybeAutoDeleteQueue(name) {
    const metadata = this.queueMetadata.get(name);
    if (!metadata?.autoDelete || !metadata.hadConsumer) return;
    if ((this.queueConsumers.get(name)?.size ?? 0) === 0) this._deleteQueueInternal(name);
  }

  _deleteExchangeInternal(name) {
    const metadata = this.exchangeMetadata.get(name);
    if (metadata?.predeclared) return false;
    if (this.exchangeTypes.get(name) === 'headers') this.headersBindings.delete(name);
    else if (this.engine.deleteExchange(name) < 0) return false;
    this.exchangeTypes.delete(name);
    this.exchangeMetadata.delete(name);
    this.exchangeBindings.delete(name);
    this.headersBindings.delete(name);
    const affectedSources = [];
    for (const [source, bindings] of this.exchangeBindings) {
      for (let i = bindings.length - 1; i >= 0; i--) {
        if (bindings[i].kind === 'exchange' && bindings[i].destination === name) {
          bindings.splice(i, 1);
          affectedSources.push(source);
        }
      }
    }
    for (const source of affectedSources) this._maybeAutoDeleteExchange(source);
    return true;
  }

  _maybeAutoDeleteExchange(name) {
    const metadata = this.exchangeMetadata.get(name);
    if (!metadata?.autoDelete || !metadata.hadBinding) return;
    const bindings = this.exchangeBindings.get(name) ?? this.headersBindings.get(name) ?? [];
    if (bindings.length === 0) this._deleteExchangeInternal(name);
  }

  _exchangeReachable(start, target, visited = new Set()) {
    if (start === target) return true;
    if (visited.has(start)) return false;
    visited.add(start);
    for (const binding of this.exchangeBindings.get(start) ?? []) {
      if (binding.kind === 'exchange' && this._exchangeReachable(binding.destination, target, visited)) return true;
    }
    return false;
  }

  _resolveExchange(exchange, routingKey, headers, visited = new Set()) {
    if (visited.has(exchange)) return new Set();
    visited.add(exchange);
    const type = this.exchangeTypes.get(exchange);
    if (!type) return new Set();
    const destinations = new Set();
    const bindings = this.exchangeBindings.get(exchange) ?? [];
    for (const binding of bindings) {
      const matched = type === 'fanout' ||
        (type === 'direct' && binding.routingKey === routingKey) ||
        (type === 'topic' && topicRoutingMatches(binding.routingKey, routingKey)) ||
        (type === 'headers' && headerBindingMatches(binding, headers));
      if (!matched) continue;
      if (binding.kind === 'exchange') {
        for (const queue of this._resolveExchange(binding.destination, routingKey, headers, new Set(visited))) destinations.add(queue);
      } else if (binding.queue) {
        destinations.add(binding.queue);
      }
    }
    if (destinations.size === 0) {
      const alternate = alternateExchangeName(this.exchangeMetadata.get(exchange)?.arguments);
      if (alternate && alternate !== exchange && this.exchangeTypes.has(alternate)) {
        for (const queue of this._resolveExchange(alternate, routingKey, headers, new Set(visited))) destinations.add(queue);
      }
    }
    return destinations;
  }

  _assertQueueAccess(name, classId, methodId) {
    const metadata = this.queueMetadata.get(name);
    if (metadata?.exclusive && metadata.owner !== this) {
      throw new AMQPError(AMQP_REPLY.RESOURCE_LOCKED, `Queue ${name} is exclusive to another logical connection`, classId, methodId, 'channel');
    }
  }

  _assertOpen() {
    if (this.closed) throw new AMQPError(AMQP_REPLY.CONNECTION_FORCED, 'Connection is closed', 0, 0, 'connection');
  }
}

class AMQPEmbeddedDelivery {
  constructor(channel, {
    consumerTag, deliveryTag, redelivered, body, properties, metadata, noAck
  }) {
    this.consumerTag = consumerTag;
    this.deliveryTag = deliveryTag;
    this.redelivered = redelivered;
    this.body = body;
    this.properties = properties;
    this.metadata = metadata;
    this._channel = channel;
    this._noAck = noAck;
    Object.freeze(this);
  }

  acknowledge() {
    if (this._noAck) {
      throw new AMQPError(
        AMQP_REPLY.PRECONDITION_FAILED,
        'no-ack delivery cannot be acknowledged', 60, 80
      );
    }
    return this._channel.acknowledge(this.deliveryTag);
  }

  reject(requeue = true) {
    if (this._noAck) {
      throw new AMQPError(
        AMQP_REPLY.PRECONDITION_FAILED,
        'no-ack delivery cannot be rejected', 60, 90
      );
    }
    return this._channel.reject(this.deliveryTag, requeue);
  }
}

export class AMQPEmbeddedChannel {
  constructor(connection, id) {
    this.connection = connection;
    this.engine = connection.engine;
    this.id = id;
    this.closed = false;
    this.consumers = new Map();
    this.pendingDeliveries = new Map();
    this.temporaryConsumers = new Set();
    this.nextConsumerTag = 1;
    this.nextDeliveryTag = 1n;
    this.consumerPrefetchCount = 0;
    this.consumerPrefetchSize = 0;
    this.globalPrefetchCount = 0;
    this.globalPrefetchSize = 0;
    this.redeliveryQueue = [];
    this.exchangeTypes = connection.exchangeTypes;
    this.headersBindings = connection.headersBindings;
    this.confirmMode = false;
    this.publishSequence = 0n;
    // Reused for common default-exchange publishes. The engine copies this
    // content header into WASM memory synchronously before returning.
    this._emptyContentHeader = new Uint8Array(14);
    this._emptyContentHeaderView = new DataView(this._emptyContentHeader.buffer);
    this._emptyContentHeaderView.setUint16(0, 60, false);
    this._emptyContentHeaderView.setUint16(2, 0, false);
    this._emptyContentHeaderView.setUint16(12, 0, false);
    this._emptyContentHeaderMetadata = { contentProperties: this._emptyContentHeader };
  }

  declareExchange(name, type = 'direct', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['passive', 'durable', 'autoDelete', 'internal', 'noWait', 'arguments']);
      if (typeof name !== 'string' || name === '') this._fail(AMQP_REPLY.ACCESS_REFUSED, 'The default exchange is accessible only through basic.publish', 40, 10);
      if (!['direct', 'fanout', 'topic', 'headers'].includes(type)) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, `Unsupported exchange type: ${type}`, 40, 10);
      const args = fieldTable(options.arguments ?? new Map());
      if (args.size > 1 || (args.size === 1 && !args.has('alternate-exchange'))) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Only the alternate-exchange declaration argument is supported by the embedded profile', 40, 10);
      }
      const alternate = alternateExchangeName(args);
      if (alternate === name) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'An exchange cannot be its own alternate exchange', 40, 10);
      if (alternate && !this.exchangeTypes.has(alternate) && !this.engine.hasExchange(alternate)) {
        this._fail(AMQP_REPLY.NOT_FOUND, `Alternate exchange ${alternate} does not exist`, 40, 10);
      }
      if (options.passive) {
        if (!this.exchangeTypes.has(name) && !this.engine.hasExchange(name)) this._fail(AMQP_REPLY.NOT_FOUND, `Exchange ${name} does not exist`, 40, 10);
        const existing = this.connection.exchangeMetadata.get(name);
        if (existing && existing.type !== type) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Passive exchange declaration has an inequivalent type', 40, 10);
        return { exchange: name };
      }
      const requested = {
        type, durable: options.durable === true, autoDelete: options.autoDelete === true,
        internal: options.internal === true, arguments: args
      };
      if (this.exchangeTypes.has(name) || this.engine.hasExchange(name)) {
        const existing = this.connection.exchangeMetadata.get(name);
        if (!existing || existing.type !== requested.type || existing.durable !== requested.durable ||
            existing.autoDelete !== requested.autoDelete || existing.internal !== requested.internal ||
            !fieldTablesEqual(existing.arguments, requested.arguments)) {
          this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Exchange redeclared with inequivalent type, durable, auto-delete, internal or arguments fields', 40, 10);
        }
        return { exchange: name };
      }
      if (type === 'headers') {
        this.headersBindings.set(name, []);
      } else if (!this.engine.declareExchange(name, type)) {
        this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Exchange declaration failed', 40, 10);
      }
      this.exchangeTypes.set(name, type);
      this.connection.exchangeMetadata.set(name, {
        ...requested, predeclared: false, hadBinding: false
      });
      this.connection.exchangeBindings.set(name, []);
      return { exchange: name };
    });
  }

  declareQueue(name = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['passive', 'durable', 'exclusive', 'autoDelete', 'noWait', 'arguments']);
      if (typeof name !== 'string') this._fail(AMQP_REPLY.SYNTAX_ERROR, 'Queue name must be a string', 50, 10);
      const args = fieldTable(options.arguments ?? new Map());
      if (args.size) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Queue declaration arguments are not yet supported by the embedded profile', 50, 10);

      if (options.passive) {
        if (!name || !this.engine.hasQueue(name)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${name} does not exist`, 50, 10);
        this._assertQueueAccess(name, 50, 10);
        return { queue: name, messageCount: this.engine.getQueueDepth(name), consumerCount: this.connection.queueConsumers.get(name)?.size ?? 0 };
      }

      if (!name) {
        do {
          name = `hyrx.gen-${this.connection.connectionId}-${this.connection.shared.nextGeneratedQueue++}`;
        } while (this.engine.hasQueue(name));
      }
      this._assertQueueAccess(name, 50, 10);
      const existing = this.engine.hasQueue(name);
      const requested = {
        durable: options.durable === true,
        exclusive: options.exclusive === true,
        autoDelete: options.autoDelete === true,
        arguments: args
      };
      if (requested.durable && requested.exclusive) requested.durable = false; // RabbitMQ treats this as exclusive transient.
      const previous = this.connection.queueMetadata.get(name) ?? {
        durable: false, exclusive: false, autoDelete: false, arguments: new Map(), owner: null, hadConsumer: false
      };
      if (existing) {
        if (previous.durable !== requested.durable ||
            previous.exclusive !== requested.exclusive ||
            previous.autoDelete !== requested.autoDelete ||
            !fieldTablesEqual(previous.arguments, requested.arguments)) {
          this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Queue redeclared with inequivalent durable, exclusive, auto-delete or arguments fields', 50, 10);
        }
      } else {
        if (!this.engine.declareQueue(name)) this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Queue declaration failed', 50, 10);
        this.connection.queueMetadata.set(name, {
          ...requested, owner: requested.exclusive ? this.connection : null, hadConsumer: false
        });
      }
      return { queue: name, messageCount: this.engine.getQueueDepth(name), consumerCount: this.connection.queueConsumers.get(name)?.size ?? 0 };
    });
  }

  bindExchange(destination, source, routingKey = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['noWait', 'arguments']);
      if (typeof destination !== 'string' || typeof source !== 'string' || !destination || !source) {
        this._fail(AMQP_REPLY.SYNTAX_ERROR, 'Exchange names must be non-empty strings', 40, 30);
      }
      if (!this.exchangeTypes.has(destination) || !this.exchangeTypes.has(source)) {
        this._fail(AMQP_REPLY.NOT_FOUND, 'Destination or source exchange does not exist', 40, 30);
      }
      const args = fieldTable(options.arguments ?? new Map());
      if (args.size) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Exchange binding arguments are not yet supported', 40, 30);
      if (destination === source || this.connection._exchangeReachable(destination, source)) {
        this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Exchange-to-exchange binding would create a routing cycle', 40, 30);
      }
      const bindings = this.connection.exchangeBindings.get(source) ?? [];
      if (bindings.some(item => item.kind === 'exchange' && item.destination === destination && item.routingKey === routingKey)) return true;
      bindings.push({ kind: 'exchange', destination, routingKey, arguments: args });
      this.connection.exchangeBindings.set(source, bindings);
      const metadata = this.connection.exchangeMetadata.get(source);
      if (metadata) metadata.hadBinding = true;
      return true;
    });
  }

  unbindExchange(destination, source, routingKey = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['arguments']);
      if (fieldTable(options.arguments ?? new Map()).size) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Exchange unbind arguments are not supported by the embedded profile', 40, 40);
      }
      const bindings = this.connection.exchangeBindings.get(source) ?? [];
      const index = bindings.findIndex(item => item.kind === 'exchange' && item.destination === destination && item.routingKey === routingKey);
      if (index < 0) this._fail(AMQP_REPLY.NOT_FOUND, 'Exchange binding does not exist', 40, 40);
      bindings.splice(index, 1);
      this.connection._maybeAutoDeleteExchange(source);
      return true;
    });
  }

  bindQueue(queue, exchange, routingKey = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['noWait', 'arguments']);
      if (exchange === '') this._fail(AMQP_REPLY.ACCESS_REFUSED, 'The default exchange cannot be bound explicitly', 50, 20);
      this._assertQueueAccess(queue, 50, 20);
      // Embedded operations are immediate; no-wait changes only the wire reply.
      if (!this.engine.hasQueue(queue)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${queue} does not exist`, 50, 20);
      if (!this.exchangeTypes.has(exchange) && !this.engine.hasExchange(exchange)) this._fail(AMQP_REPLY.NOT_FOUND, `Exchange ${exchange} does not exist`, 50, 20);
      if (this.exchangeTypes.get(exchange) === 'headers') {
        const args = fieldTable(options.arguments ?? new Map());
        const mode = args.get('x-match')?.value ?? 'all';
        if (mode !== 'all' && mode !== 'any' && !(mode instanceof Uint8Array && ['all', 'any'].includes(new TextDecoder().decode(mode)))) {
          this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'x-match must be all or any', 50, 20);
        }
        const bindings = this.headersBindings.get(exchange) ?? [];
        const duplicate = bindings.some(item => item.queue === queue && item.routingKey === routingKey &&
          item.arguments.size === args.size && [...args].every(([key, value]) => fieldValueEqual(value, item.arguments.get(key))));
        if (!duplicate) {
          bindings.push({ queue, routingKey, arguments: args });
          const tracked = this.connection.exchangeBindings.get(exchange) ?? [];
          tracked.push({ queue, routingKey, arguments: args });
          this.connection.exchangeBindings.set(exchange, tracked);
          const metadata = this.connection.exchangeMetadata.get(exchange);
          if (metadata) metadata.hadBinding = true;
        }
        this.headersBindings.set(exchange, bindings);
        return true;
      }
      if (hasUnsupportedArguments(options.arguments)) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Binding arguments require a headers exchange in the embedded profile', 50, 20);
      const tracked = this.connection.exchangeBindings.get(exchange) ?? [];
      if (tracked.some(item => item.queue === queue && item.routingKey === routingKey && item.arguments.size === 0)) return true;
      if (!this.engine.bindQueue(queue, exchange, routingKey)) this._fail(AMQP_REPLY.NOT_FOUND, 'Queue or exchange binding failed', 50, 20);
      tracked.push({ queue, routingKey, arguments: new Map() });
      this.connection.exchangeBindings.set(exchange, tracked);
      const metadata = this.connection.exchangeMetadata.get(exchange);
      if (metadata) metadata.hadBinding = true;
      return true;
    });
  }

  unbindQueue(queue, exchange, routingKey = '', options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['arguments']);
      if (exchange === '') this._fail(AMQP_REPLY.ACCESS_REFUSED, 'The default exchange cannot be unbound explicitly', 50, 50);
      this._assertQueueAccess(queue, 50, 50);
      if (this.exchangeTypes.get(exchange) === 'headers') {
        const args = fieldTable(options.arguments ?? new Map());
        const bindings = this.headersBindings.get(exchange) ?? [];
        const index = bindings.findIndex(item => item.queue === queue && item.routingKey === routingKey &&
          item.arguments.size === args.size && [...args].every(([key, value]) => fieldValueEqual(value, item.arguments.get(key))));
        if (index < 0) this._fail(AMQP_REPLY.NOT_FOUND, 'Headers binding not found', 50, 50);
        bindings.splice(index, 1);
        const tracked = this.connection.exchangeBindings.get(exchange) ?? [];
        const trackedIndex = tracked.findIndex(item => item.queue === queue && item.routingKey === routingKey &&
          fieldTablesEqual(item.arguments, args));
        if (trackedIndex >= 0) tracked.splice(trackedIndex, 1);
        this.connection._maybeAutoDeleteExchange(exchange);
        return true;
      }
      if (hasUnsupportedArguments(options.arguments)) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'Argument-bearing unbind requires a headers exchange', 50, 50);
      const tracked = this.connection.exchangeBindings.get(exchange) ?? [];
      const index = tracked.findIndex(item => item.queue === queue && item.routingKey === routingKey);
      if (index < 0) this._fail(AMQP_REPLY.NOT_FOUND, 'Binding, queue or exchange not found', 50, 50);
      if (!this.engine.unbindQueue(queue, exchange, routingKey)) this._fail(AMQP_REPLY.NOT_FOUND, 'Binding, queue or exchange not found', 50, 50);
      tracked.splice(index, 1);
      this.connection._maybeAutoDeleteExchange(exchange);
      return true;
    });
  }

  purgeQueue(name) {
    return this._operation(() => {
      this._assertQueueAccess(name, 50, 30);
      const messageCount = this.engine.purgeQueue(name);
      if (messageCount < 0) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${name} does not exist`, 50, 30);
      return { messageCount };
    });
  }

  deleteQueue(name, options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['ifUnused', 'ifEmpty', 'noWait']);
      if (!this.engine.hasQueue(name)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${name} does not exist`, 50, 40);
      this._assertQueueAccess(name, 50, 40);
      const consumerCount = this.connection.queueConsumers.get(name)?.size ?? 0;
      const inFlight = [...this.connection.shared.channels].reduce((total, channel) =>
        total + [...channel.pendingDeliveries.values()].filter(item => item.queue === name).length, 0);
      const readyCount = this.engine.getQueueDepth(name);
      if (options.ifUnused && consumerCount > 0) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Queue still has active consumers', 50, 40);
      if (options.ifEmpty && readyCount + inFlight > 0) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Queue is not empty', 50, 40);
      this.connection._deleteQueueInternal(name);
      return { messageCount: readyCount };
    });
  }

  deleteExchange(name, options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['ifUnused', 'noWait']);
      if (['', 'amq.direct', 'amq.fanout', 'amq.topic', 'amq.headers'].includes(name)) this._fail(AMQP_REPLY.ACCESS_REFUSED, 'Predeclared AMQP exchanges cannot be deleted', 40, 20);
      const metadata = this.connection.exchangeMetadata.get(name);
      if (!metadata && !this.engine.hasExchange(name) && !this.exchangeTypes.has(name)) this._fail(AMQP_REPLY.NOT_FOUND, `Exchange ${name} does not exist`, 40, 20);
      const outgoing = this.connection.exchangeBindings.get(name)?.length ?? this.headersBindings.get(name)?.length ?? 0;
      const incoming = [...this.connection.exchangeBindings.values()].reduce((total, bindings) =>
        total + bindings.filter(item => item.kind === 'exchange' && item.destination === name).length, 0);
      if (options.ifUnused && outgoing + incoming > 0) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Exchange still has bindings', 40, 20);
      this.connection._deleteExchangeInternal(name);
      return true;
    });
  }

  qos({ prefetchSize = 0, prefetchCount = 0, global = false } = {}) {
    return this._operation(() => {
      if (!Number.isSafeInteger(prefetchSize) || prefetchSize < 0 || prefetchSize > 0xffffffff) {
        this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'prefetchSize must be uint32', 60, 10);
      }
      if (!Number.isInteger(prefetchCount) || prefetchCount < 0 || prefetchCount > 0xffff) {
        this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'prefetchCount must be uint16', 60, 10);
      }
      if (global) {
        this.globalPrefetchCount = prefetchCount;
        this.globalPrefetchSize = prefetchSize;
      } else {
        this.consumerPrefetchCount = prefetchCount;
        this.consumerPrefetchSize = prefetchSize;
        for (const consumer of this.consumers.values()) {
          consumer.prefetch = prefetchCount;
          consumer.prefetchSize = prefetchSize;
        }
      }
      return true;
    });
  }

  _outstandingBytes(consumerTag = null) {
    let total = 0;
    for (const item of this.pendingDeliveries.values()) {
      if (consumerTag === null || item.consumerTag === consumerTag) total += item.bodySize ?? 0;
    }
    for (const item of this.redeliveryQueue) {
      if (consumerTag === null || item.consumerTag === consumerTag) total += item.bodySize ?? 0;
    }
    return total;
  }

  txSelect() {
    return this._operation(() => this._fail(AMQP_REPLY.NOT_IMPLEMENTED,
      'AMQP transactions are excluded from the embedded profile', 90, 10));
  }

  txCommit() {
    return this._operation(() => this._fail(AMQP_REPLY.NOT_IMPLEMENTED,
      'AMQP transactions are excluded from the embedded profile', 90, 20));
  }

  txRollback() {
    return this._operation(() => this._fail(AMQP_REPLY.NOT_IMPLEMENTED,
      'AMQP transactions are excluded from the embedded profile', 90, 30));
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

  publish(exchange, routingKey, body, options = DEFAULT_PUBLISH_OPTIONS) {
    const { mandatory = false, immediate = false, properties = EMPTY_PUBLISH_PROPERTIES } = options;
    return this._operation(() => {
      if (typeof mandatory !== 'boolean' || typeof immediate !== 'boolean') this._fail(AMQP_REPLY.SYNTAX_ERROR, 'mandatory and immediate must be boolean', 60, 40);
      if (immediate) this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'The deprecated immediate publish flag is not supported', 60, 40);
      // Hot path for the common default-exchange, empty-properties publish.
      // Every non-default property or AMQP option remains on the full validator path.
      if (exchange === '' && mandatory === false && immediate === false &&
          (properties === EMPTY_PUBLISH_PROPERTIES ||
            (properties !== null && typeof properties === 'object' &&
             !Array.isArray(properties) && Object.keys(properties).length === 0)) &&
          typeof routingKey === 'string' &&
          (body instanceof ArrayBuffer || ArrayBuffer.isView(body))) {
        const bodySize = body.byteLength;
        if (bodySize > 16 * 1024 * 1024) {
          throw new RangeError('payload exceeds the 16 MiB HyrxWASM limit');
        }
        this._emptyContentHeaderView.setBigUint64(4, BigInt(bodySize), false);
        const queueMetadata = this.connection.queueMetadata.get(routingKey);
        if (queueMetadata?.exclusive) this._assertQueueAccess(routingKey, 60, 40);
        const count = this.engine.publishToQueue(
          routingKey, body, routingKey, this._emptyContentHeaderMetadata
        );
        if (count === 0 && typeof this.engine.getLastError === 'function') {
          const failure = this.engine.getLastError();
          if (failure?.name === 'CAPACITY_EXCEEDED' || failure?.name === 'ALLOCATION_FAILED') {
            this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Queue publish could not reserve message capacity', 60, 40);
          }
        }
        const confirm = this.confirmMode
          ? Object.freeze({ sequence: ++this.publishSequence, ack: true })
          : null;
        return Object.freeze({ routed: count, returned: null, confirm });
      }
      // The engine copies supplied bytes synchronously; the general helper
      // retains all validation and property-normalisation semantics.
      const canonical = message({ body, properties, routingKey, exchange }, { copyBody: false });
      if (exchange !== '' && !this.exchangeTypes.has(exchange) && !this.engine.hasExchange(exchange)) {
        this._fail(AMQP_REPLY.NOT_FOUND, `Exchange ${exchange} does not exist`, 60, 40);
      }
      if (this.connection.exchangeMetadata.get(exchange)?.internal) {
        this._fail(AMQP_REPLY.ACCESS_REFUSED, 'Clients cannot publish directly to an internal exchange', 60, 40);
      }
      if (exchange === '' && this.connection.queueMetadata.get(routingKey)?.exclusive) {
        this._assertQueueAccess(routingKey, 60, 40);
      }
      const contentProperties = encodeBasicContentHeader(canonical.properties, BigInt(canonical.body.byteLength));
      const metadata = { contentProperties };
      let count = 0;
      if (exchange === '') {
        count = this.engine.publishToQueue(routingKey, canonical.body, routingKey, metadata);
      } else {
        const destinations = this.connection._resolveExchange(exchange, routingKey, canonical.properties.headers);
        count = destinations.size
          ? this.engine.publishToQueues(routingKey, canonical.body, [...destinations], metadata)
          : 0;
        if (destinations.size && count === 0 && typeof this.engine.getLastError === 'function') {
          const failure = this.engine.getLastError();
          if (failure?.name === 'CAPACITY_EXCEEDED' || failure?.name === 'ALLOCATION_FAILED') {
            this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Atomic exchange routing could not reserve every destination queue', 60, 40);
          }
          if (failure?.name === 'NOT_FOUND') this._fail(AMQP_REPLY.NOT_FOUND, 'A matched destination queue no longer exists', 60, 40);
        }
      }
      if (exchange === '' && count === 0 && typeof this.engine.getLastError === 'function') {
        const failure = this.engine.getLastError();
        if (failure?.name === 'CAPACITY_EXCEEDED' || failure?.name === 'ALLOCATION_FAILED') {
          this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Queue publish could not reserve message capacity', 60, 40);
        }
      }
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

  consume(queue, options = {}) {
    return this._operation(() => {
      this._assertOptions(options, ['prefetch', 'prefetchSize', 'noAck', 'exclusive', 'noLocal', 'arguments']);
      const { prefetch = this.consumerPrefetchCount, prefetchSize = this.consumerPrefetchSize, noAck = false, exclusive = false, noLocal = false, arguments: args = {} } = options;
      if (!Number.isInteger(prefetch) || prefetch < 0 || prefetch > 65535 || !Number.isSafeInteger(prefetchSize) || prefetchSize < 0 || prefetchSize > 0xffffffff) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'prefetch count/size is outside its AMQP field range', 60, 20);
      if (noLocal || hasUnsupportedArguments(args)) {
        this._fail(AMQP_REPLY.NOT_IMPLEMENTED, 'no-local and consumer arguments are outside the embedded profile', 60, 20);
      }
      if (!this.engine.hasQueue(queue)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${queue} does not exist`, 50, 20);
      this._assertQueueAccess(queue, 60, 20);
      const queueMetadata = this.connection.queueMetadata.get(queue) ?? {
        durable: false, exclusive: false, autoDelete: false, arguments: new Map(), owner: null, hadConsumer: false
      };
      this.connection.queueMetadata.set(queue, queueMetadata);
      queueMetadata.hadConsumer = true;
      const active = this.connection.queueConsumers.get(queue) ?? new Set();
      if ((exclusive && active.size > 0) || this.connection.exclusiveConsumers.has(queue)) {
        this._fail(AMQP_REPLY.RESOURCE_LOCKED, `Queue ${queue} already has an incompatible consumer`, 60, 20);
      }
      const id = this.engine.consume(queue, 65536);
      if (!id) this._fail(AMQP_REPLY.RESOURCE_ERROR, 'Consumer registration failed', 60, 20);
      const tag = `hyrx-${this.id}-${this.nextConsumerTag++}`;
      const owner = `${this.connection.connectionId}:${this.id}:${tag}`;
      const consumer = { id, queue, owner, noAck, exclusive, prefetch, prefetchSize };
      this.consumers.set(tag, consumer);
      active.add(owner);
      this.connection.queueConsumers.set(queue, active);
      if (exclusive) this.connection.exclusiveConsumers.set(queue, owner);
      return { consumerTag: tag };
    });
  }

  /** Poll one delivery for a consumer tag; returns null when no message is ready. */
  _readDeliverySnapshot(consumerId, deliveryTag) {
    if (typeof this.engine.readDelivery === 'function') {
      return this.engine.readDelivery(consumerId, deliveryTag);
    }
    // Preserve compatibility with injected/test engines that implement the
    // original readPayload + readMetadata contract but not the fused fast path.
    return {
      body: this.engine.readPayload(consumerId, deliveryTag),
      metadata: this.engine.readMetadata(consumerId, deliveryTag)
    };
  }

  nextDelivery(consumerTag) {
    return this._operation(() => {
      const consumer = this.consumers.get(consumerTag);
      if (!consumer) this._fail(AMQP_REPLY.NOT_FOUND, `Consumer ${consumerTag} does not exist`, 60, 60);
      let consumerOutstanding = 0;
      if (this.pendingDeliveries.size || this.redeliveryQueue.length) {
        for (const item of this.pendingDeliveries.values()) {
          if (item.consumerTag === consumerTag) consumerOutstanding++;
        }
        for (const item of this.redeliveryQueue) {
          if (item.consumerTag === consumerTag) consumerOutstanding++;
        }
      }
      if ((consumer.prefetch > 0 && consumerOutstanding >= consumer.prefetch) ||
          (this.globalPrefetchCount > 0 && this.pendingDeliveries.size + this.redeliveryQueue.length >= this.globalPrefetchCount)) return null;

      const redeliveryIndex = this.redeliveryQueue.findIndex(item => item.consumerTag === consumerTag);
      let engineTag, body, metadata, redelivered = false, prior = null;
      if (redeliveryIndex >= 0) {
        [prior] = this.redeliveryQueue.splice(redeliveryIndex, 1);
        engineTag = prior.engineTag;
        const snapshot = this._readDeliverySnapshot(consumer.id, engineTag);
        body = snapshot.body;
        metadata = snapshot.metadata;
        redelivered = true;
      } else {
        engineTag = this.engine.nextMessage(consumer.id);
        if (!engineTag) return null;
        const snapshot = this._readDeliverySnapshot(consumer.id, engineTag);
        body = snapshot.body;
        metadata = snapshot.metadata;
      }
      const bodySize = body.byteLength;
      const decodedHeader = metadata.contentProperties.length
        ? decodeBasicContentHeader(metadata.contentProperties)
        : null;
      if (decodedHeader && decodedHeader.bodySize !== BigInt(body.byteLength)) {
        this._fail(AMQP_REPLY.INTERNAL_ERROR, 'Stored AMQP body-size property does not match payload length', 60, 0);
      }
      const deliveryTag = this.nextDeliveryTag++;
      if (!consumer.noAck && !prior && (consumer.prefetchSize > 0 || this.globalPrefetchSize > 0)) {
        const consumerBytes = consumer.prefetchSize > 0 ? this._outstandingBytes(consumerTag) : 0;
        const globalBytes = this.globalPrefetchSize > 0 ? this._outstandingBytes() : 0;
        if ((consumer.prefetchSize > 0 && consumerBytes > 0 && consumerBytes + bodySize > consumer.prefetchSize) ||
            (this.globalPrefetchSize > 0 && globalBytes > 0 && globalBytes + bodySize > this.globalPrefetchSize)) {
          if (!this.engine.reject(consumer.id, engineTag)) this._fail(AMQP_REPLY.INTERNAL_ERROR, 'QoS size deferral could not requeue the message', 60, 80);
          return null;
        }
      }
      if (consumer.noAck) {
        if (!this.engine.acknowledge(consumer.id, engineTag)) {
          this._fail(AMQP_REPLY.INTERNAL_ERROR, 'Automatic no-ack settlement failed', 60, 80);
        }
      } else {
        this.pendingDeliveries.set(deliveryTag, {
          consumerId: consumer.id, engineTag, consumerTag, queue: consumer.queue, autoCancel: false, bodySize
        });
      }
      return new AMQPEmbeddedDelivery(this, {
        consumerTag,
        deliveryTag,
        redelivered: redelivered || metadata.deliveryCount > 1,
        body,
        properties: decodedHeader?.properties ?? basicProperties(),
        metadata,
        noAck: consumer.noAck
      });
    });
  }

  /** Synchronous basic.get over the embedded queue engine. */
  get(queue, { noAck = false } = {}) {
    return this._operation(() => {
      if (!this.engine.hasQueue(queue)) this._fail(AMQP_REPLY.NOT_FOUND, `Queue ${queue} does not exist`, 50, 70);
      this._assertQueueAccess(queue, 60, 70);
      const consumerId = this.engine.consume(queue, 1);
      if (!consumerId) this._fail(AMQP_REPLY.RESOURCE_ERROR, 'basic.get consumer allocation failed', 60, 70);
      this.temporaryConsumers.add(consumerId);
      const engineTag = this.engine.nextMessage(consumerId);
      if (!engineTag) {
        this.engine.unregisterConsumer(consumerId);
        this.temporaryConsumers.delete(consumerId);
        return null;
      }
      const body = this.engine.readPayload(consumerId, engineTag);
      const metadata = this.engine.readMetadata(consumerId, engineTag);
      const decodedHeader = metadata.contentProperties.length
        ? decodeBasicContentHeader(metadata.contentProperties)
        : null;
      if (decodedHeader && decodedHeader.bodySize !== BigInt(body.byteLength)) {
        this._fail(AMQP_REPLY.INTERNAL_ERROR, 'Stored AMQP body-size property does not match payload length', 60, 0);
      }
      const deliveryTag = this.nextDeliveryTag++;
      if (noAck) {
        if (!this.engine.acknowledge(consumerId, engineTag)) {
          this._fail(AMQP_REPLY.INTERNAL_ERROR, 'Automatic basic.get settlement failed', 60, 80);
        }
        this.engine.unregisterConsumer(consumerId);
        this.temporaryConsumers.delete(consumerId);
      } else {
        this.pendingDeliveries.set(deliveryTag, {
          consumerId, engineTag, consumerTag: null, queue, autoCancel: true
        });
      }
      return Object.freeze({
        deliveryTag,
        redelivered: metadata.deliveryCount > 1,
        body,
        properties: decodedHeader?.properties ?? basicProperties(),
        metadata,
        acknowledge: () => noAck ? this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'no-ack basic.get delivery cannot be acknowledged', 60, 80) : this.acknowledge(deliveryTag),
        reject: (requeue = true) => noAck ? this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'no-ack basic.get delivery cannot be rejected', 60, 90) : this.reject(deliveryTag, requeue)
      });
    });
  }

  acknowledge(consumerTagOrDeliveryTag, deliveryTagOrOptions = {}, maybeOptions = {}) {
    return this._operation(() => {
      const consumerTag = typeof consumerTagOrDeliveryTag === 'string' ? consumerTagOrDeliveryTag : null;
      const deliveryTag = BigInt(consumerTag ? deliveryTagOrOptions : consumerTagOrDeliveryTag);
      const options = consumerTag ? maybeOptions : deliveryTagOrOptions;
      const multiple = options?.multiple === true;
      if (!multiple) {
        const item = this.pendingDeliveries.get(deliveryTag);
        if (!item || (consumerTag && item.consumerTag !== consumerTag)) {
          this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding on this channel', 60, 80);
        }
        if (!this.engine.acknowledge(item.consumerId, item.engineTag)) {
          this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Engine rejected an outstanding delivery acknowledgement', 60, 80);
        }
        this.pendingDeliveries.delete(deliveryTag);
        this._finishAutoCancel(item);
        return true;
      }
      const targets = [...this.pendingDeliveries.entries()]
        .filter(([tag, item]) => (deliveryTag === 0n || tag <= deliveryTag) &&
          (!consumerTag || item.consumerTag === consumerTag));
      if (!targets.length) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding on this channel', 60, 80);
      for (const [tag, item] of targets) {
        if (!this.engine.acknowledge(item.consumerId, item.engineTag)) {
          this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Engine rejected an outstanding delivery acknowledgement', 60, 80);
        }
        this.pendingDeliveries.delete(tag);
        this._finishAutoCancel(item);
      }
      return true;
    });
  }

  reject(consumerTagOrDeliveryTag, deliveryTagOrRequeue = true, maybeRequeue = true) {
    return this._operation(() => {
      const consumerTag = typeof consumerTagOrDeliveryTag === 'string' ? consumerTagOrDeliveryTag : null;
      const deliveryTag = BigInt(consumerTag ? deliveryTagOrRequeue : consumerTagOrDeliveryTag);
      const requeue = consumerTag ? maybeRequeue : deliveryTagOrRequeue;
      if (typeof requeue !== 'boolean') this._fail(AMQP_REPLY.SYNTAX_ERROR, 'requeue must be boolean', 60, 90);
      const item = this.pendingDeliveries.get(deliveryTag);
      if (!item || (consumerTag && item.consumerTag !== consumerTag)) {
        this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding on this channel', 60, 90);
      }
      const settled = requeue
        ? this.engine.reject(item.consumerId, item.engineTag)
        : this.engine.discard(item.consumerId, item.engineTag);
      if (!settled) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Engine rejected an outstanding delivery rejection', 60, 90);
      this.pendingDeliveries.delete(deliveryTag);
      this._finishAutoCancel(item);
      return true;
    });
  }


  negativeAcknowledge(deliveryTag, { multiple = false, requeue = true } = {}) {
    return this._operation(() => {
      if (typeof requeue !== 'boolean') this._fail(AMQP_REPLY.SYNTAX_ERROR, 'requeue must be boolean', 60, 120);
      const target = BigInt(deliveryTag);
      if (!multiple) {
        const item = this.pendingDeliveries.get(target);
        if (!item) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding on this channel', 60, 120);
        const settled = requeue
          ? this.engine.reject(item.consumerId, item.engineTag)
          : this.engine.discard(item.consumerId, item.engineTag);
        if (!settled) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Engine rejected a negative acknowledgement', 60, 120);
        this.pendingDeliveries.delete(target);
        this._finishAutoCancel(item);
        return true;
      }
      const targets = [...this.pendingDeliveries.entries()]
        .filter(([tag]) => target === 0n || tag <= target);
      if (!targets.length) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Delivery tag is not outstanding on this channel', 60, 120);
      for (const [tag, item] of targets) {
        const settled = requeue
          ? this.engine.reject(item.consumerId, item.engineTag)
          : this.engine.discard(item.consumerId, item.engineTag);
        if (!settled) this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Engine rejected a negative acknowledgement', 60, 120);
        this.pendingDeliveries.delete(tag);
        this._finishAutoCancel(item);
      }
      return true;
    });
  }

  recover(requeue = true) {
    return this._operation(() => {
      if (typeof requeue !== 'boolean') this._fail(AMQP_REPLY.SYNTAX_ERROR, 'requeue must be boolean', 60, 100);
      for (const [tag, item] of [...this.pendingDeliveries]) {
        this.pendingDeliveries.delete(tag);
        if (requeue || item.consumerTag === null) {
          if (!this.engine.reject(item.consumerId, item.engineTag)) {
            this._fail(AMQP_REPLY.PRECONDITION_FAILED, 'Engine could not requeue a recovered delivery', 60, 100);
          }
          this._finishAutoCancel(item);
        } else {
          this.redeliveryQueue.push({ ...item, redelivered: true });
        }
      }
      return true;
    });
  }

  cancel(consumerTag) {
    return this._operation(() => {
      const consumer = this.consumers.get(consumerTag);
      if (!consumer) this._fail(AMQP_REPLY.NOT_FOUND, `Consumer ${consumerTag} does not exist`, 60, 30);
      this.engine.unregisterConsumer(consumer.id);
      this._releaseConsumer(consumerTag, consumer);
      for (const [tag, item] of this.pendingDeliveries) if (item.consumerTag === consumerTag) this.pendingDeliveries.delete(tag);
      this.redeliveryQueue = this.redeliveryQueue.filter(item => item.consumerTag !== consumerTag);
      return true;
    });
  }

  _releaseConsumer(consumerTag, consumer) {
    this.consumers.delete(consumerTag);
    const active = this.connection.queueConsumers.get(consumer.queue);
    if (active) {
      active.delete(consumer.owner);
      if (active.size === 0) this.connection.queueConsumers.delete(consumer.queue);
    }
    if (this.connection.exclusiveConsumers.get(consumer.queue) === consumer.owner) {
      this.connection.exclusiveConsumers.delete(consumer.queue);
    }
    this.connection._maybeAutoDeleteQueue(consumer.queue);
  }

  _finishAutoCancel(item) {
    if (!item.autoCancel) return;
    this.engine.unregisterConsumer(item.consumerId);
    this.temporaryConsumers.delete(item.consumerId);
  }

  close() {
    if (this.closed) return;
    for (const [tag, consumer] of this.consumers) {
      this.engine.unregisterConsumer(consumer.id);
      this._releaseConsumer(tag, consumer);
    }
    for (const consumerId of this.temporaryConsumers) this.engine.unregisterConsumer(consumerId);
    this.temporaryConsumers.clear();
    this.pendingDeliveries.clear();
    this.redeliveryQueue.length = 0;
    this.closed = true;
    this.connection.channels.delete(this.id);
    this.connection.shared.channels.delete(this);
  }

  _assertQueueAccess(name, classId, methodId) {
    this.connection._assertQueueAccess(name, classId, methodId);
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
