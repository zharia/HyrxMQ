/** AMQP 0-9-1 protocol header and frame codec (network byte order). */
export const AMQP_FRAME = Object.freeze({ METHOD: 1, HEADER: 2, BODY: 3, HEARTBEAT: 8 });
export const AMQP_FRAME_END = 0xce;
export const AMQP_PROTOCOL_HEADER = Object.freeze([0x41, 0x4d, 0x51, 0x50, 0x00, 0x00, 0x09, 0x01]);

function bytesOf(input) {
  if (input instanceof Uint8Array) return input;
  if (input instanceof ArrayBuffer) return new Uint8Array(input);
  if (ArrayBuffer.isView(input)) return new Uint8Array(input.buffer, input.byteOffset, input.byteLength);
  throw new TypeError('AMQP frame payload must be binary');
}

function validateType(type) {
  if (![AMQP_FRAME.METHOD, AMQP_FRAME.HEADER, AMQP_FRAME.BODY, AMQP_FRAME.HEARTBEAT].includes(type)) {
    throw new TypeError(`Invalid AMQP frame type: ${type}`);
  }
}

export function encodeProtocolHeader() {
  return Uint8Array.from(AMQP_PROTOCOL_HEADER);
}

export function validateProtocolHeader(input) {
  const bytes = bytesOf(input);
  if (bytes.length !== 8 || AMQP_PROTOCOL_HEADER.some((value, index) => bytes[index] !== value)) {
    throw new TypeError('Peer did not send the AMQP 0-9-1 protocol header');
  }
  return true;
}

/** Encode one complete AMQP frame. frameMax includes the 7-byte header and end octet. */
export function encodeFrame(type, channel, payload = new Uint8Array(0), frameMax = 131072) {
  validateType(type);
  const body = bytesOf(payload);
  if (!Number.isInteger(channel) || channel < 0 || channel > 0xffff) throw new RangeError('AMQP channel must be uint16');
  if (!Number.isInteger(frameMax) || frameMax < 0 || (frameMax !== 0 && frameMax < 8)) throw new RangeError('frameMax must be zero (unlimited) or at least 8 bytes');
  if (body.length > 0xffffffff || (frameMax !== 0 && body.length + 8 > frameMax)) throw new RangeError('AMQP frame exceeds negotiated frame-max');
  if (type === AMQP_FRAME.HEARTBEAT && (channel !== 0 || body.length !== 0)) {
    throw new TypeError('AMQP heartbeat frames must use channel 0 and an empty payload');
  }
  const out = new Uint8Array(body.length + 8);
  const view = new DataView(out.buffer);
  out[0] = type;
  view.setUint16(1, channel, false);
  view.setUint32(3, body.length, false);
  out.set(body, 7);
  out[out.length - 1] = AMQP_FRAME_END;
  return out;
}

/** Decode exactly one complete AMQP frame; trailing bytes are rejected. */
export function decodeFrame(input, frameMax = 131072) {
  const bytes = bytesOf(input);
  if (bytes.length < 8) throw new RangeError('Truncated AMQP frame header');
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const type = bytes[0];
  validateType(type);
  const channel = view.getUint16(1, false);
  const size = view.getUint32(3, false);
  if (frameMax !== 0 && size + 8 > frameMax) throw new RangeError('AMQP frame exceeds negotiated frame-max');
  if (bytes.length !== size + 8) throw new RangeError(bytes.length < size + 8 ? 'Truncated AMQP frame payload' : 'Trailing bytes after AMQP frame');
  if (bytes[bytes.length - 1] !== AMQP_FRAME_END) throw new TypeError('Invalid AMQP frame-end octet');
  const payload = bytes.slice(7, 7 + size);
  if (type === AMQP_FRAME.HEARTBEAT && (channel !== 0 || size !== 0)) {
    throw new TypeError('AMQP heartbeat frames must use channel 0 and an empty payload');
  }
  return Object.freeze({ type, channel, payload });
}

/** Incremental parser for fragmented WebSocket messages and coalesced frames. */
export class AMQPFrameParser {
  constructor({ frameMax = 131072 } = {}) {
    if (!Number.isInteger(frameMax) || frameMax < 0 || (frameMax !== 0 && frameMax < 8)) throw new RangeError('frameMax must be zero (unlimited) or at least 8 bytes');
    this.frameMax = frameMax;
    this.buffer = new Uint8Array(0);
    this.closed = false;
  }

  push(chunk) {
    if (this.closed) throw new Error('AMQP frame parser is closed');
    const incoming = bytesOf(chunk);
    if (incoming.length === 0) return [];
    const combined = new Uint8Array(this.buffer.length + incoming.length);
    combined.set(this.buffer);
    combined.set(incoming, this.buffer.length);
    this.buffer = combined;
    const frames = [];
    let offset = 0;
    while (this.buffer.length - offset >= 7) {
      const view = new DataView(this.buffer.buffer, this.buffer.byteOffset + offset, this.buffer.length - offset);
      const type = this.buffer[offset];
      validateType(type);
      const size = view.getUint32(3, false);
      const total = size + 8;
      if (this.frameMax !== 0 && total > this.frameMax) {
        this.closed = true;
        this.buffer = new Uint8Array(0);
        throw new RangeError('AMQP frame exceeds negotiated frame-max');
      }
      if (this.buffer.length - offset < total) break;
      frames.push(decodeFrame(this.buffer.subarray(offset, offset + total), this.frameMax));
      offset += total;
    }
    this.buffer = this.buffer.slice(offset);
    return frames;
  }

  reset() {
    this.buffer = new Uint8Array(0);
    this.closed = false;
  }

  close() {
    this.buffer = new Uint8Array(0);
    this.closed = true;
  }
}
