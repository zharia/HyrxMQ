import { basicProperties } from './amqp_semantics.js';
import { encodeFieldTable, decodeFieldTable } from './amqp_field_codec.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });
const PROPERTY_ORDER = [
  'contentType', 'contentEncoding', 'headers', 'deliveryMode', 'priority',
  'correlationId', 'replyTo', 'expiration', 'messageId', 'timestamp',
  'type', 'userId', 'appId', 'reserved'
];
const EMPTY_BASIC_PROPERTIES = basicProperties();
const PROPERTY_BITS = Object.freeze(Object.fromEntries(
  PROPERTY_ORDER.map((name, index) => [name, 1 << (15 - index)])
));

class Writer {
  constructor() { this.bytes = []; }
  u8(v) { this.bytes.push(v & 255); }
  u16(v) { this.u8(v >>> 8); this.u8(v); }
  u64(v) { for (let i = 7; i >= 0; i--) this.u8(Number((v >> BigInt(i * 8)) & 255n)); }
  raw(bytes) { for (const b of bytes) this.bytes.push(b); }
  shortstr(value) {
    if (value.includes('\0')) throw new TypeError('AMQP short strings cannot contain NUL');
    const bytes = encoder.encode(value);
    if (bytes.length > 255) throw new RangeError('AMQP short string exceeds 255 UTF-8 octets');
    this.u8(bytes.length); this.raw(bytes);
  }
  result() { return Uint8Array.from(this.bytes); }
}

class Reader {
  constructor(bytes) { this.bytes = bytes; this.offset = 0; }
  take(n) {
    if (this.offset + n > this.bytes.length) throw new RangeError('Truncated AMQP basic content header');
    const result = this.bytes.subarray(this.offset, this.offset + n);
    this.offset += n;
    return result;
  }
  u8() { return this.take(1)[0]; }
  u16() { return (this.u8() << 8) | this.u8(); }
  u32() { return this.u8() * 0x1000000 + (this.u8() << 16) + (this.u8() << 8) + this.u8(); }
  u64() { let value = 0n; for (let i = 0; i < 8; i++) value = (value << 8n) | BigInt(this.u8()); return value; }
  shortstr() { const value = decoder.decode(this.take(this.u8())); if (value.includes('\0')) throw new TypeError('AMQP short string contains NUL'); return value; }
  get remaining() { return this.bytes.length - this.offset; }
}

function uint64(value, label) {
  const v = typeof value === 'bigint' ? value : Number.isSafeInteger(value) ? BigInt(value) : -1n;
  if (v < 0n || v > 0xffffffffffffffffn) throw new RangeError(`${label} must be an unsigned 64-bit integer`);
  return v;
}

/** Encode the AMQP 0-9-1 Basic class content header payload. */
export function encodeBasicContentHeader(properties = {}, bodySize = 0n) {
  const props = basicProperties(properties);
  const size = uint64(bodySize, 'bodySize');
  let flags = 0;
  for (const name of PROPERTY_ORDER) if (props[name] !== undefined) flags |= PROPERTY_BITS[name];
  const writer = new Writer();
  writer.u16(60); // Basic class
  writer.u16(0);  // weight
  writer.u64(size);
  writer.u16(flags);
  for (const name of PROPERTY_ORDER) {
    if (props[name] === undefined) continue;
    const value = props[name];
    if (name === 'headers') writer.raw(encodeFieldTable(value));
    else if (name === 'deliveryMode' || name === 'priority') writer.u8(value);
    else if (name === 'timestamp') writer.u64(value);
    else writer.shortstr(value);
  }
  return writer.result();
}

/** Decode and validate an AMQP 0-9-1 Basic class content header payload. */
export function decodeBasicContentHeader(input) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  if (bytes.byteLength === 14) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    if (view.getUint16(0, false) === 60 &&
        view.getUint16(2, false) === 0 &&
        view.getUint16(12, false) === 0) {
      return Object.freeze({
        bodySize: view.getBigUint64(4, false),
        properties: EMPTY_BASIC_PROPERTIES
      });
    }
  }
  const reader = new Reader(bytes);
  const classId = reader.u16();
  const weight = reader.u16();
  if (classId !== 60) throw new TypeError(`Expected AMQP Basic content header class 60, received ${classId}`);
  if (weight !== 0) throw new TypeError('AMQP content header weight must be zero');
  const bodySize = reader.u64();
  const flags = reader.u16();
  if (flags & 0x0003) throw new TypeError('AMQP Basic property continuation/reserved bits are not supported');
  const properties = {};
  for (const name of PROPERTY_ORDER) {
    if ((flags & PROPERTY_BITS[name]) === 0) continue;
    if (name === 'headers') {
      // The field table has its own uint32 length prefix.
      if (reader.remaining < 4) throw new RangeError('Truncated AMQP Basic headers field table');
      const length = reader.u32();
      if (reader.remaining < length) throw new RangeError('Truncated AMQP Basic headers field table');
      const tableBytes = new Uint8Array(4 + length);
      new DataView(tableBytes.buffer).setUint32(0, length, false);
      tableBytes.set(reader.take(length), 4);
      properties.headers = decodeFieldTable(tableBytes);
    } else if (name === 'deliveryMode' || name === 'priority') {
      properties[name] = reader.u8();
    } else if (name === 'timestamp') {
      properties[name] = reader.u64();
    } else {
      properties[name] = reader.shortstr();
    }
  }
  if (reader.remaining !== 0) throw new TypeError('Trailing bytes after AMQP Basic content header');
  return Object.freeze({ bodySize, properties: basicProperties(properties) });
}
