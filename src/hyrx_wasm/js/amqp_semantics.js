/**
 * Embedded AMQP 0-9-1 semantic model for HyrxWASM.
 *
 * This module deliberately contains no socket or browser-network dependency.
 * It defines the canonical application-facing message and field-value model;
 * an embedded channel may bind it to HyrxEngine, while a future custom Hyrx AMQP 0-9-1 WebSocket
 * transport must preserve the same values and operation semantics.
 */

const encoder = new TextEncoder();

const INTEGER_RANGES = Object.freeze({
  int8: [-0x80, 0x7f], uint8: [0, 0xff],
  int16: [-0x8000, 0x7fff], uint16: [0, 0xffff],
  int32: [-0x80000000, 0x7fffffff], uint32: [0, 0xffffffff]
});

function assertInteger(value, type) {
  const range = INTEGER_RANGES[type];
  if (!Number.isSafeInteger(value) || value < range[0] || value > range[1]) {
    throw new RangeError(`${type} value is outside its representable range`);
  }
  return value;
}

function assertText(value, label) {
  if (typeof value !== 'string') throw new TypeError(`${label} must be a string`);
  return value;
}

/** Construct a typed AMQP field value without losing integer width or intent. */
export function field(type, value) {
  if (Object.hasOwn(INTEGER_RANGES, type)) assertInteger(value, type);
  else if (type === 'int64') {
    if (typeof value !== 'bigint') throw new TypeError(`${type} requires BigInt`);
    const min = -(1n << 63n);
    const max = (1n << 63n) - 1n;
    if (value < min || value > max) throw new RangeError(`${type} value is out of range`);
  } else if (type === 'bool') {
    if (typeof value !== 'boolean') throw new TypeError('bool requires a boolean');
  } else if (type === 'longstr') {
    if (typeof value === 'string') assertText(value, type);
    else if (value instanceof Uint8Array) value = value.slice();
    else throw new TypeError('longstr requires a string or Uint8Array');
  } else if (type === 'float32' || type === 'float64') {
    if (typeof value !== 'number' || !Number.isFinite(value)) {
      throw new TypeError(`${type} requires a finite number`);
    }
  } else if (type === 'bytes') {
    if (!(value instanceof Uint8Array)) throw new TypeError('bytes requires Uint8Array');
    value = value.slice();
  } else if (type === 'decimal') {
    if (!value || !Number.isInteger(value.scale) || value.scale < 0 || value.scale > 255 ||
        !Number.isInteger(value.value) || value.value < -0x80000000 || value.value > 0x7fffffff) {
      throw new TypeError('decimal requires { scale: uint8, value: int32 }');
    }
    value = Object.freeze({ scale: value.scale, value: value.value });
  } else if (type === 'timestamp') {
    if (typeof value !== 'bigint' || value < 0n || value > 0xffffffffffffffffn) {
      throw new TypeError('timestamp requires an unsigned 64-bit BigInt');
    }
  } else if (type === 'void') {
    if (value !== null && value !== undefined) throw new TypeError('void value must be null');
    value = null;
  } else if (type === 'array') {
    if (!Array.isArray(value) || value.some(v => !v || typeof v.type !== 'string')) {
      throw new TypeError('array requires typed field values');
    }
    value = Object.freeze(value.map(v => field(v.type, v.value)));
  } else if (type === 'table') {
    value = fieldTable(value);
  } else {
    throw new TypeError(`Unsupported AMQP field type: ${type}`);
  }
  return Object.freeze({ type, value });
}

/**
 * Create a field table. Values must be explicit typed field() results; this
 * avoids ambiguous JS number coercion and preserves signedness/width.
 */
export function fieldTable(entries = {}) {
  const source = entries instanceof Map ? entries : new Map(Object.entries(entries));
  const result = new Map();
  for (const [key, typed] of source) {
    assertText(key, 'field-table key');
    if (encoder.encode(key).length > 255) throw new RangeError('field-table key exceeds 255 UTF-8 octets');
    if (!typed || typeof typed.type !== 'string' || !Object.hasOwn(typed, 'value')) {
      throw new TypeError(`field-table value for ${key} must be created with field()`);
    }
    result.set(key, field(typed.type, typed.value));
  }
  return result;
}

const PROPERTY_NAMES = Object.freeze([
  'contentType', 'contentEncoding', 'headers', 'deliveryMode', 'priority',
  'correlationId', 'replyTo', 'expiration', 'messageId', 'timestamp',
  'type', 'userId', 'appId', 'reserved'
]);

/** Immutable AMQP basic content properties with protocol-width validation. */
export function basicProperties(input = {}) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    throw new TypeError('properties must be an object');
  }
  for (const key of Object.keys(input)) {
    if (!PROPERTY_NAMES.includes(key)) throw new TypeError(`Unknown AMQP basic property: ${key}`);
  }
  const result = { ...input };
  for (const key of ['contentType', 'contentEncoding', 'correlationId', 'replyTo',
    'expiration', 'messageId', 'type', 'userId', 'appId', 'reserved']) {
    if (result[key] !== undefined) assertText(result[key], key);
  }
  if (result.reserved !== undefined && result.reserved !== '') {
    throw new TypeError('reserved Basic property must be empty in AMQP 0-9-1');
  }
  if (result.deliveryMode !== undefined && ![1, 2].includes(result.deliveryMode)) {
    throw new RangeError('deliveryMode must be 1 (non-persistent) or 2 (persistent)');
  }
  if (result.priority !== undefined) assertInteger(result.priority, 'uint8');
  if (result.timestamp !== undefined &&
      (typeof result.timestamp !== 'bigint' || result.timestamp < 0n ||
       result.timestamp > 0xffffffffffffffffn)) {
    throw new TypeError('timestamp must be an unsigned 64-bit BigInt');
  }
  if (result.headers !== undefined) result.headers = fieldTable(result.headers);
  return Object.freeze(result);
}

/** Canonical in-memory AMQP message. Body is copied to prevent alias mutation. */
export function message({ body, properties = {}, routingKey = '', exchange = '' } = {},
  { copyBody = true } = {}) {
  if (typeof copyBody !== 'boolean') throw new TypeError('copyBody must be a boolean');
  if (!(body instanceof ArrayBuffer) && !ArrayBuffer.isView(body) && typeof body !== 'string') {
    throw new TypeError('message body must be a string, ArrayBuffer, or typed-array view');
  }
  const bodyBytes = typeof body === 'string' ? encoder.encode(body) :
    new Uint8Array(body instanceof ArrayBuffer ? body : body.buffer,
      body instanceof ArrayBuffer ? 0 : body.byteOffset,
      body instanceof ArrayBuffer ? body.byteLength : body.byteLength);
  const bytes = copyBody && typeof body !== 'string' ? bodyBytes.slice() : bodyBytes;
  return Object.freeze({
    body: bytes,
    properties: basicProperties(properties),
    routingKey: assertText(routingKey, 'routingKey'),
    exchange: assertText(exchange, 'exchange')
  });
}

/** AMQP 0-9-1 method error classification; transport-independent. */
export class AMQPError extends Error {
  constructor(replyCode, replyText, classId = 0, methodId = 0, scope = 'channel') {
    super(replyText);
    this.name = 'AMQPError';
    this.replyCode = replyCode;
    this.replyText = replyText;
    this.classId = classId;
    this.methodId = methodId;
    this.scope = scope;
  }
}

export const AMQP_REPLY = Object.freeze({
  CONTENT_TOO_LARGE: 311, NO_ROUTE: 312, NO_CONSUMERS: 313,
  CONNECTION_FORCED: 320, INVALID_PATH: 402, ACCESS_REFUSED: 403,
  NOT_FOUND: 404, RESOURCE_LOCKED: 405, PRECONDITION_FAILED: 406,
  FRAME_ERROR: 501, SYNTAX_ERROR: 502, COMMAND_INVALID: 503,
  CHANNEL_ERROR: 504, UNEXPECTED_FRAME: 505, RESOURCE_ERROR: 506,
  NOT_ALLOWED: 530, NOT_IMPLEMENTED: 540, INTERNAL_ERROR: 541
});

/**
 * Capability boundary used by adapters. Unsupported protocol operations fail
 * explicitly; they are never silently approximated by the embedded engine.
 */
export class AMQPCapabilities {
  constructor(values = {}) {
    Object.assign(this, {
      embedded: true,
      tcp: false,
      websocket: false,
      transactions: false,
      publisherConfirms: false,
      mandatoryReturns: false,
      typedFieldTables: false,
      fieldTableCodec: true,
      contentProperties: false,
      messageProperties: false,
      headersExchange: false,
      basicGet: false,
      channelScopedDeliveryTags: false,
      ...values
    });
    Object.freeze(this);
  }
}

export { PROPERTY_NAMES as AMQP_BASIC_PROPERTY_NAMES };
