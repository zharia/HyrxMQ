import { AMQP_FRAME, AMQPFrameParser, encodeFrame, encodeProtocolHeader } from './amqp_frame_codec.js';

export const HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL = 'hyrx-amqp091';

function validWebSocketCloseCode(code) {
  if (code === 1000 || (Number.isInteger(code) && code >= 3000 && code <= 4999)) return code;
  // The WebSocket API forbids applications from sending protocol-reserved
  // close codes such as 1002/1003. Preserve the diagnostic suffix in the
  // application-defined 4xxx range instead.
  return 4000 + (Number.isInteger(code) ? Math.abs(code) % 1000 : 0);
}

/**
 * Hyrx's AMQP 0-9-1 WebSocket binding. This is deliberately distinct from
 * the OASIS AMQP 1.0 WebSocket binding, whose registered subprotocol is 'amqp'.
 *
 * This is deliberately only a byte transport: AMQP protocol header, frame
 * codec, connection negotiation, channels and method sequencing belong to the
 * protocol client above it. No JSON envelope is introduced.
 */
export class AMQPWebSocketTransport {
  constructor(url, {
    WebSocketImpl = globalThis.WebSocket,
    allowInsecureLocalhost = false,
    protocols = [HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL]
  } = {}) {
    if (typeof url !== 'string') throw new TypeError('WebSocket URL must be a string');
    const parsed = new URL(url);
    if (parsed.protocol !== 'wss:' &&
        !(allowInsecureLocalhost && parsed.protocol === 'ws:' &&
          ['localhost', '127.0.0.1', '[::1]'].includes(parsed.hostname))) {
      throw new TypeError('AMQP WebSocket transport requires wss:// (ws:// is permitted only for explicit localhost tests)');
    }
    if (typeof WebSocketImpl !== 'function') throw new TypeError('A WebSocket implementation is required');
    if (!Array.isArray(protocols) || !protocols.includes(HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL)) {
      throw new TypeError(`Hyrx AMQP 0-9-1 WebSocket binding requires the '${HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL}' subprotocol`);
    }
    this.url = parsed.href;
    this.WebSocketImpl = WebSocketImpl;
    this.protocols = [...protocols];
    this.socket = null;
    this.listeners = new Set();
    this.closeListeners = new Set();
    this.state = 'idle';
  }

  connect() {
    if (this.state !== 'idle') return Promise.reject(new Error('Transport can only be connected once'));
    this.state = 'connecting';
    return new Promise((resolve, reject) => {
      let settled = false;
      const socket = new this.WebSocketImpl(this.url, this.protocols);
      this.socket = socket;
      socket.binaryType = 'arraybuffer';
      socket.onopen = () => {
        if (socket.protocol !== HYRX_AMQP091_WEBSOCKET_SUBPROTOCOL) {
          const error = new Error(`Server did not negotiate Hyrx AMQP 0-9-1 subprotocol (selected: ${socket.protocol || 'none'})`);
          this.state = 'closed';
          try { socket.close(4002, 'AMQP subprotocol required'); } catch {}
          if (!settled) { settled = true; reject(error); }
          return;
        }
        this.state = 'open';
        if (!settled) { settled = true; resolve(this); }
      };
      socket.onmessage = event => { this._receive(event.data); };
      socket.onerror = () => {
        if (!settled) { settled = true; reject(new Error('AMQP WebSocket connection failed')); }
      };
      socket.onclose = event => {
        this.state = 'closed';
        const detail = Object.freeze({ code: event.code, reason: event.reason, wasClean: event.wasClean });
        for (const listener of this.closeListeners) listener(detail);
        if (!settled) {
          settled = true;
          reject(new Error(`AMQP WebSocket closed before opening (${event.code || 0})`));
        }
      };
    });
  }

  send(bytes) {
    if (this.state !== 'open' || !this.socket || this.socket.readyState !== 1) {
      throw new Error('AMQP WebSocket transport is not open');
    }
    if (!(bytes instanceof Uint8Array) && !(bytes instanceof ArrayBuffer)) {
      throw new TypeError('AMQP transport accepts binary frames only');
    }
    this.socket.send(bytes);
  }


  onFrame(listener) {
    if (typeof listener !== 'function') throw new TypeError('frame listener must be a function');
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  onClose(listener) {
    if (typeof listener !== 'function') throw new TypeError('close listener must be a function');
    this.closeListeners.add(listener);
    return () => this.closeListeners.delete(listener);
  }

  close(code = 1000, reason = 'normal closure') {
    if (this.state === 'closed' || this.state === 'idle') {
      this.state = 'closed';
      return;
    }
    this.state = 'closing';
    this.socket?.close(validWebSocketCloseCode(code), reason);
  }

  async _receive(data) {
    if (typeof data === 'string') {
      this.close(1003, 'binary AMQP frames required');
      const error = new TypeError('custom Hyrx AMQP 0-9-1 WebSocket binding AMQP messages must be binary');
      for (const listener of this.listeners) listener(null, { error });
      return;
    }
    let bytes;
    if (data instanceof ArrayBuffer) bytes = new Uint8Array(data);
    else if (ArrayBuffer.isView(data)) bytes = new Uint8Array(data.buffer, data.byteOffset, data.byteLength).slice();
    else if (typeof Blob !== 'undefined' && data instanceof Blob) bytes = new Uint8Array(await data.arrayBuffer());
    else {
      this.close(1003, 'unsupported AMQP message type');
      const error = new TypeError('Unsupported WebSocket message type for AMQP');
      for (const listener of this.listeners) listener(null, { error });
      return;
    }
    const owned = bytes.slice();
    for (const listener of this.listeners) listener(owned);
  }
}


/**
 * Couples the custom Hyrx AMQP 0-9-1 WebSocket binding byte transport to the AMQP frame parser. It sends the
 * AMQP 0-9-1 protocol header after subprotocol negotiation and exposes
 * complete frames to the connection/session state machine.
 */
export class AMQPWebSocketFrameStream {
  constructor(transport, { frameMax = 131072 } = {}) {
    if (!transport || typeof transport.connect !== 'function' ||
        typeof transport.send !== 'function' || typeof transport.onFrame !== 'function') {
      throw new TypeError('A compatible AMQPWebSocketTransport is required');
    }
    this.transport = transport;
    this.parser = new AMQPFrameParser({ frameMax });
    this.listeners = new Set();
    this.closeListeners = new Set();
    this.state = 'idle';
    this.heartbeatTimer = null;
    this.heartbeatSeconds = 0;
    this.monitorHeartbeats = false;
    this.lastSentAt = Date.now();
    this.lastReceivedAt = Date.now();
    this.removeRawListener = transport.onFrame((bytes, detail) => {
      if (!bytes) {
        if (detail?.error) this._fail(detail.error);
        return;
      }
      try {
        for (const frame of this.parser.push(bytes)) {
          this.lastReceivedAt = Date.now();
          for (const listener of this.listeners) listener(frame);
        }
      } catch (error) {
        this._fail(error);
      }
    });
    this.removeCloseListener = transport.onClose(detail => {
      this.parser.close();
      if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
      this.state = 'closed';
      for (const listener of this.closeListeners) listener(detail);
    });
  }

  async connect() {
    if (this.state !== 'idle') throw new Error('AMQP frame stream can only be connected once');
    this.state = 'connecting';
    await this.transport.connect();
    this.transport.send(encodeProtocolHeader());
    this.state = 'open';
    return this;
  }

  sendFrame(type, channel, payload = new Uint8Array(0)) {
    if (this.state !== 'open') throw new Error('AMQP frame stream is not open');
    this.transport.send(encodeFrame(type, channel, payload, this.parser.frameMax));
    this.lastSentAt = Date.now();
  }

  startHeartbeat(seconds) {
    if (!Number.isInteger(seconds) || seconds < 0 || seconds > 0xffff) {
      throw new RangeError('heartbeat interval must be uint16 seconds');
    }
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    this.heartbeatSeconds = seconds;
    if (seconds === 0) return;
    const intervalMs = Math.min(seconds * 250, 1000);
    this.heartbeatTimer = setInterval(() => {
      if (this.state !== 'open') return;
      const now = Date.now();
      if (this.monitorHeartbeats && now - this.lastReceivedAt >= seconds * 2000) {
        this._fail(new Error('AMQP heartbeat timeout'));
        return;
      }
      if (now - this.lastSentAt >= intervalMs) {
        try { this.sendFrame(AMQP_FRAME.HEARTBEAT, 0); }
        catch (error) { this._fail(error); }
      }
    }, intervalMs);
  }

  startHeartbeatMonitoring() {
    this.monitorHeartbeats = this.heartbeatSeconds > 0;
    this.lastReceivedAt = Date.now();
  }

  onFrame(listener) {
    if (typeof listener !== 'function') throw new TypeError('frame listener must be a function');
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  onClose(listener) {
    if (typeof listener !== 'function') throw new TypeError('close listener must be a function');
    this.closeListeners.add(listener);
    return () => this.closeListeners.delete(listener);
  }

  close(code = 1000, reason = 'normal closure') {
    if (this.state === 'closed') return;
    this.state = 'closing';
    this.removeRawListener?.();
    this.removeCloseListener?.();
    this.parser.close();
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    this.transport.close(code, reason);
    this.state = 'closed';
    for (const listener of this.closeListeners) listener({ code, reason, wasClean: false });
  }

  _fail(error) {
    if (this.state === 'closed') return;
    this.state = 'closed';
    this.removeRawListener?.();
    this.removeCloseListener?.();
    this.parser.close();
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
    this.transport.close(1002, 'invalid AMQP frame stream');
    for (const listener of this.closeListeners) listener({ error });
  }
}
