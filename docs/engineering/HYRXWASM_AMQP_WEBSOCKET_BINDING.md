# Hyrx AMQP 0-9-1 over WebSocket Binding

**Status:** repository-specific custom binding; not an IETF or OASIS standard.  
**Subprotocol:** `hyrx-amqp091`  
**Endpoint:** `/ws`  
**Security:** WSS is required outside explicit localhost-only development tests.

## 1. Protocol identity

This binding carries **AMQP 0-9-1** over WebSocket. It does not implement AMQP 1.0 and MUST NOT be described as RFC 7395.

RFC 7395 specifies XMPP over WebSocket, not AMQP. The OASIS AMQP WebSocket Binding specifies AMQP 1.0. The AMQP 1.0 WebSocket subprotocol name `amqp` is therefore not an appropriate identifier for this AMQP 0-9-1 profile. Hyrx uses the distinct, unregistered subprotocol token `hyrx-amqp091`.

References:
- [RFC 7395 — XMPP over WebSocket](https://www.rfc-editor.org/rfc/rfc7395)
- [OASIS AMQP WebSocket Binding Version 1.0](https://docs.oasis-open.org/amqp-bindmap/amqp-wsb/v1.0/amqp-wsb-v1.0.html)
- [AMQP 0-9-1 protocol specification and XML source](https://github.com/rabbitmq/amqp-0.9.1-spec)

## 2. WebSocket opening handshake

The client opens a WebSocket connection to the broker's configured WSS endpoint (currently `/ws`) and offers `hyrx-amqp091` in `Sec-WebSocket-Protocol`.

The server MUST:
1. require a valid RFC 6455 WebSocket opening handshake;
2. require the `hyrx-amqp091` subprotocol;
3. select exactly `hyrx-amqp091` in the 101 response;
4. reject a missing or unsupported subprotocol rather than silently selecting `amqp`, `json`, or another protocol;
5. enforce the configured TLS and Origin policy.

The client MUST verify that the selected subprotocol is exactly `hyrx-amqp091`. A successful WebSocket upgrade alone does not establish an AMQP connection.

### Origin deployment policy

The listener currently defaults to allow-all Origin handling for compatibility. This is not a production security boundary. Deployments exposed to browsers MUST configure the comma-separated `HYRXMQ_WSS_ORIGIN` allowlist and verify the exact browser Origin values expected for the application. When a non-empty allowlist is configured, requests with absent or unlisted Origin values are rejected with HTTP 403. Origin checks complement TLS and AMQP authentication; they do not replace either.

The live WSS integration probe exercises an allowed Origin and an unlisted Origin against a strict allowlist. Node protocol tests run separately under the default policy because non-browser clients may omit the Origin header.

## 3. Binary byte-stream mapping

After the WebSocket upgrade, the application data is a raw AMQP 0-9-1 byte stream.

The first application bytes sent by the client MUST be the AMQP 0-9-1 protocol header:

`41 4D 51 50 00 00 09 01` (`AMQP\0\0\x09\x01`).

Subsequent application bytes are ordinary AMQP 0-9-1 frames and content. The normal AMQP connection, channel, method, heartbeat, content-header, body, delivery and settlement rules apply unchanged.

WebSocket binary-message boundaries are **transport chunk boundaries only**. They MUST NOT be interpreted as AMQP frame boundaries. A binary message MAY contain:
- a partial AMQP protocol header or frame;
- exactly one complete AMQP frame; or
- multiple concatenated AMQP frames.

Receivers MUST concatenate binary-message payloads into a byte stream and feed that stream to the AMQP frame parser. They MUST tolerate AMQP frames split across WebSocket messages and multiple AMQP frames carried in one WebSocket message. WebSocket control frames are handled by the WebSocket layer and are not passed to the AMQP parser.

The current clients commonly send one encoded AMQP frame per binary message. This is an implementation choice, not a protocol requirement.

## 4. Message types and framing

- AMQP bytes MUST be carried in WebSocket **binary** messages.
- WebSocket text messages MUST be rejected.
- No JSON envelope, method-name wrapper, or application-specific payload encoding is permitted.
- Client-to-server WebSocket data frames follow RFC 6455 masking requirements; server-to-client data frames are unmasked.
- WebSocket fragmentation and message reassembly are handled by the WebSocket implementation before byte-stream delivery.
- AMQP frame size, frame terminator, channel number, heartbeat and content-frame rules remain governed by the selected AMQP 0-9-1 specification/profile.
- Implementations MUST enforce bounded WebSocket message and AMQP body sizes.

## 5. Lifecycle and errors

AMQP connection and channel negotiation occurs inside the WebSocket session. A WebSocket 101 response is not equivalent to AMQP `connection.open-ok`.

AMQP `connection.close` / `connection.close-ok` semantics take precedence. Once the AMQP close handshake is complete, the WebSocket may close normally (code 1000). Abnormal transport loss is surfaced as a transport failure and MUST NOT be reported as a successful AMQP close.

TLS certificate validation, Origin policy and WebSocket close handling belong to the transport layer. Authentication and authorization remain AMQP/SASL and broker concerns; the binding does not invent a second authentication protocol.

## 6. Compatibility and non-claims

This profile is intentionally specific to Hyrx's AMQP 0-9-1 implementation. It is not interoperable with an AMQP 1.0 WebSocket endpoint merely because both use WebSocket or the word “AMQP”. It does not claim RFC 7395 compliance, OASIS AMQP WSB compliance, or IANA registration.

Interoperability requires a peer implementing this exact custom subprotocol and the same AMQP 0-9-1 version/profile. The broker-side WSS listener and browser client must be qualified together with byte-stream boundary tests, real TLS, Origin policy, connection negotiation, heartbeat, topology, publish/get/consume, settlement and close/error cases.

## 7. Conformance test obligations

The transport suite MUST cover:
- exact subprotocol negotiation and rejection of `amqp`, `json`, missing and unrelated tokens;
- binary-only application data;
- AMQP protocol header sent after the WebSocket upgrade;
- one AMQP frame split over multiple WebSocket messages;
- multiple AMQP frames concatenated into one WebSocket message;
- heartbeat and control-frame handling;
- maximum-size and over-limit messages;
- AMQP connection/channel close mapping and normal WebSocket close;
- WSS certificate validation and Origin allow-list behaviour.

The browser client and broker-side WSS listener must pass the same binding suite before M7 can be marked complete.


## 8. Final binding qualification — 2 January 2027

The final documentation-head fast CI [#1166](https://github.com/zharia/HyrxMQ/actions/runs/53235128979) passed all four jobs. Live WSS integration passed 8/8 probes, including TLS certificate/hostname validation, custom subprotocol negotiation, AMQP session establishment, Node and Chromium publish/get/ack, publisher confirms, mandatory returns, QoS, asynchronous consume/delivery, reject/requeue/redelivery and strict Origin allowlisting. The browser compatibility job also passed Chromium, Firefox and WebKit.

The binding remains a Hyrx-specific AMQP 0-9-1 byte-stream binding using `hyrx-amqp091`; it is not RFC 7395, AMQP 1.0 WebSocket Binding or an IANA-registered standard.
