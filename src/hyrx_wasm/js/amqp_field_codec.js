import { field, fieldTable } from './amqp_semantics.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

class Writer {
  constructor() { this.parts = []; this.length = 0; }
  push(bytes) { const copy = Uint8Array.from(bytes); this.parts.push(copy); this.length += copy.length; }
  u8(v) { this.push([v]); }
  u16(v) { const b = new Uint8Array(2); new DataView(b.buffer).setUint16(0, v, false); this.push(b); }
  u32(v) { const b = new Uint8Array(4); new DataView(b.buffer).setUint32(0, v, false); this.push(b); }
  i8(v) { const b = new Uint8Array(1); new DataView(b.buffer).setInt8(0, v); this.push(b); }
  i16(v) { const b = new Uint8Array(2); new DataView(b.buffer).setInt16(0, v, false); this.push(b); }
  i32(v) { const b = new Uint8Array(4); new DataView(b.buffer).setInt32(0, v, false); this.push(b); }
  u64(v) { const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, v, false); this.push(b); }
  i64(v) { const b = new Uint8Array(8); new DataView(b.buffer).setBigInt64(0, v, false); this.push(b); }
  f32(v) { const b = new Uint8Array(4); new DataView(b.buffer).setFloat32(0, v, false); this.push(b); }
  f64(v) { const b = new Uint8Array(8); new DataView(b.buffer).setFloat64(0, v, false); this.push(b); }
  shortstr(s) { const b = encoder.encode(s); if (b.length > 255) throw new RangeError('AMQP short string exceeds 255 bytes'); this.u8(b.length); this.push(b); }
  longstr(b) { if (b.length > 0xffffffff) throw new RangeError('AMQP long string exceeds uint32'); this.u32(b.length); this.push(b); }
  result() { const out = new Uint8Array(this.length); let at = 0; for (const p of this.parts) { out.set(p, at); at += p.length; } return out; }
}

class Reader {
  constructor(bytes) { this.bytes = bytes; this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength); this.offset = 0; }
  take(n) { if (!Number.isSafeInteger(n) || n < 0 || this.offset + n > this.bytes.length) throw new RangeError('Truncated AMQP field value'); const out = this.bytes.subarray(this.offset, this.offset + n); this.offset += n; return out; }
  number(n, method) { const at = this.offset; this.take(n); return this.view[method](at, false); }
  u8() { return this.number(1, 'getUint8'); }
  i8() { return this.number(1, 'getInt8'); }
  u16() { return this.number(2, 'getUint16'); }
  i16() { return this.number(2, 'getInt16'); }
  u32() { return this.number(4, 'getUint32'); }
  i32() { return this.number(4, 'getInt32'); }
  u64() { return this.number(8, 'getBigUint64'); }
  i64() { return this.number(8, 'getBigInt64'); }
  f32() { return this.number(4, 'getFloat32'); }
  f64() { return this.number(8, 'getFloat64'); }
  shortstr() { return decoder.decode(this.take(this.u8())); }
  longstr() { return this.take(this.u32()).slice(); }
  subreader(n) { return new Reader(this.take(n)); }
  get remaining() { return this.bytes.length - this.offset; }
}

const TYPES = Object.freeze({
  int8: 'b', uint8: 'B', int16: 's', uint16: 'u',
  int32: 'I', uint32: 'i', int64: 'l',
  float32: 'f', float64: 'd', decimal: 'D', longstr: 'S', bytes: 'x', array: 'A', timestamp: 'T',
  table: 'F', void: 'V', bool: 't'
});

function encodeValue(w, item) {
  if (!item || !Object.hasOwn(TYPES, item.type)) throw new TypeError('Unknown AMQP field value');
  w.u8(TYPES[item.type].charCodeAt(0));
  const v = item.value;
  switch (item.type) {
    case 'int8': w.i8(v); break;
    case 'uint8': w.u8(v); break;
    case 'int16': w.i16(v); break;
    case 'uint16': w.u16(v); break;
    case 'int32': w.i32(v); break;
    case 'uint32': w.u32(v); break;
    case 'int64': w.i64(v); break;
    case 'timestamp': w.u64(v); break;
    case 'float32': w.f32(v); break;
    case 'float64': w.f64(v); break;
    case 'bool': w.u8(v ? 1 : 0); break;
    case 'longstr': w.longstr(typeof v === 'string' ? encoder.encode(v) : v); break;
    case 'bytes': w.longstr(v); break;
    case 'decimal': w.u8(v.scale); w.i32(v.value); break;
    case 'void': break;
    case 'array': {
      const body = new Writer(); for (const entry of v) encodeValue(body, entry);
      w.longstr(body.result()); break;
    }
    case 'table': w.push(encodeFieldTable(v)); break;
    default: throw new TypeError(`Unsupported AMQP field type ${item.type}`);
  }
}

function decodeValue(r, code) {
  switch (code) {
    case 'b': return field('int8', r.i8());
    case 'B': return field('uint8', r.u8());
    case 's': return field('int16', r.i16());
    case 'U': throw new TypeError('Non-RabbitMQ AMQP 0-9-1 field tag U is not enabled in the RabbitMQ interoperability profile');
    case 'u': return field('uint16', r.u16());
    case 'I': return field('int32', r.i32());
    case 'i': return field('uint32', r.u32());
    case 'l': return field('int64', r.i64());
    case 'f': return field('float32', r.f32());
    case 'd': return field('float64', r.f64());
    case 't': { const v = r.u8(); if (v > 1) throw new TypeError('Invalid AMQP boolean'); return field('bool', v === 1); }
    case 'S': {
      const bytes = r.longstr();
      try { return field('longstr', decoder.decode(bytes)); }
      catch { return field('longstr', bytes); }
    }
    case 'x': return field('bytes', r.longstr());
    case 'D': return field('decimal', { scale: r.u8(), value: r.i32() });
    case 'T': return field('timestamp', r.u64());
    case 'V': return field('void', null);
    case 'A': {
      const sub = r.subreader(r.u32()); const values = [];
      while (sub.remaining) values.push(decodeValue(sub, String.fromCharCode(sub.u8())));
      return field('array', values);
    }
    case 'F': return field('table', decodeFieldTableFromReader(r));
    default: throw new TypeError(`Unknown AMQP field type code: ${code}`);
  }
}

/** Encode an AMQP 0-9-1 field table (uint32 byte length followed by entries). */
export function encodeFieldTable(table) {
  const entries = fieldTable(table);
  const body = new Writer();
  for (const [key, value] of entries) {
    body.shortstr(key);
    encodeValue(body, value);
  }
  const bytes = body.result();
  const out = new Writer(); out.longstr(bytes);
  return out.result();
}

function decodeFieldTableBody(body) {
  const entries = new Map();
  while (body.remaining) {
    const key = body.shortstr();
    if (body.remaining === 0) throw new RangeError('Truncated AMQP field table: missing value type');
    if (entries.has(key)) throw new TypeError(`Duplicate AMQP field-table key: ${key}`);
    const code = String.fromCharCode(body.u8());
    entries.set(key, decodeValue(body, code));
  }
  return fieldTable(entries);
}

function decodeFieldTableFromReader(reader) {
  return decodeFieldTableBody(reader.subreader(reader.u32()));
}

/** Decode an AMQP 0-9-1 field table including and validating its length prefix. */
export function decodeFieldTable(input) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  const outer = new Reader(bytes);
  const table = decodeFieldTableFromReader(outer);
  if (outer.remaining) throw new TypeError('Trailing bytes after AMQP field table');
  return table;
}

/** Encode an AMQP field array (uint32 byte length followed by typed values). */
export function encodeFieldArray(values) {
  if (!Array.isArray(values)) throw new TypeError('field array requires an array');
  const body = new Writer();
  for (const item of values) {
    if (!item || typeof item.type !== 'string' || !Object.hasOwn(item, 'value')) {
      throw new TypeError('field array entries must be typed AMQP field values');
    }
    // Field tables pass through fieldTable(), which canonicalises every value.
    // Arrays need the same range/type validation before DataView can silently
    // coerce an out-of-range JavaScript number into a narrower wire integer.
    encodeValue(body, field(item.type, item.value));
  }
  const out = new Writer(); out.longstr(body.result()); return out.result();
}

/** Decode an AMQP field array including and validating its length prefix. */
export function decodeFieldArray(input) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  const outer = new Reader(bytes);
  const body = outer.subreader(outer.u32());
  if (outer.remaining) throw new TypeError('Trailing bytes after AMQP field array');
  const values = [];
  while (body.remaining) values.push(decodeValue(body, String.fromCharCode(body.u8())));
  return values;
}
