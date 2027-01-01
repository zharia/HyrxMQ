# HyrxWASM and AMQP 0-9-1 Conformance Assessment

**Assessment date:** 1 January 2027  
**Component assessed:** `src/hyrx_wasm`, raw C/WASM ABI 1.2 and JavaScript facade  
**Decision:** **Not an AMQP 0-9-1 implementation. AMQP wire-protocol conformance is not applicable to this component's declared scope.**  
**Do not advertise HyrxWASM itself as AMQP 0-9-1 compliant or as an AMQP client.**

## Executive finding

No. HyrxWASM does not implement AMQP 0-9-1, and it cannot establish protocol compliance by passing its current tests.

HyrxWASM is an embedded, in-memory messaging engine. Its JavaScript API invokes the engine's raw WASM ABI directly. It has no AMQP network client, AMQP frame codec, connection/channel state machine, method dispatcher, content-header/property decoder, heartbeat negotiation, SASL negotiation, or TCP/TLS/WebSocket transport. It cannot connect to HyrxMQ or another AMQP broker.

This is a deliberate architectural boundary, not a defect in the current HyrxWASM engine. HyrxMQ is the separate network broker product; its AMQP 0-9-1 implementation is in the native broker/protocol path. The broker's interoperability evidence must not be attributed to HyrxWASM.

## Scope and conformance classification

| Surface | Classification | Reason |
|---|---|---|
| HyrxWASM raw ABI 1.2 | **Not an AMQP interface** | Exposes engine operations, not AMQP methods or frames |
| HyrxWASM JavaScript package | **Not an AMQP client** | No socket, WebSocket, broker URI, handshake or protocol session |
| HyrxWASM message envelope | **Not AMQP message-property parity** | Caller-supplied uint64 ID and bounded string headers; no complete AMQP property or typed field-table model |
| HyrxWASM exchanges | **Engine-level subset** | Direct, fanout and topic; headers exchanges are deliberately rejected |
| HyrxWASM queue/consumer operations | **Engine-level semantics only** | Publish, consume, delivery, ACK/reject and topology methods are direct ABI calls, not AMQP method exchanges |
| HyrxMQ network broker | **Separate AMQP 0-9-1 implementation** | Conformance and interoperability are assessed against the broker's protocol adapter and wire transport |

The correct status for HyrxWASM against AMQP 0-9-1 is **INTENTIONALLY_UNSUPPORTED / NOT_APPLICABLE**, not SUPPORTED or PARTIAL. "Partial AMQP support" would be misleading: the package does not speak the protocol at all.

## Protocol requirements absent from HyrxWASM

The following AMQP 0-9-1 protocol surfaces are outside the HyrxWASM ABI and have no conformance claim:

- Protocol header and connection negotiation, including `connection.start`, `start-ok`, `tune`, `tune-ok`, `open` and close handshakes.
- Channel open/close and channel-scoped method sequencing.
- AMQP frame types, frame parsing/serialization, frame-max enforcement and heartbeat frames.
- Exchange/queue declaration and binding methods with AMQP argument and reply semantics.
- `basic.publish`, content-header/property frames, content-body fragmentation, `basic.consume`, `basic.deliver`, `basic.get`, ACK/NACK/reject and their wire-level flags.
- AMQP field tables and arrays, typed header values, message properties and mandatory/immediate semantics.
- QoS negotiation, publisher confirms, transactions and other broker/client extensions.
- SASL authentication, TLS/WSS session establishment, negotiated liveness and protocol error/closure handling.

The list is a scope comparison, not a finding that each item is defective in the embedded engine. The component has no protocol session in which these methods could be invoked.

## What current HyrxWASM qualification proves

The HyrxWASM qualification programme is relevant to the embedded engine's own contract: routing, queue lifecycle, delivery ownership, prefetch, settlement, bounded allocation, metadata validation, ABI behaviour, browser module loading and sustained in-memory operation.

At the latest inspected main-branch head, `285277cd73ceec41fdda35fba065aa3ed27f276e`, full fast CI run [#53201182358](https://github.com/zharia/HyrxMQ/actions/runs/53201182358) passed. Its HyrxWASM job passed native regression, ASan/UBSan, six seeded fuzz/model campaigns, raw WASM build, JavaScript validation, actual WASM/JS smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery. Chromium, Firefox and WebKit browser smoke also passed. These results qualify the tested embedded-engine/browser-loading envelope; none is an AMQP wire-protocol conformance test.

Separately, HyrxMQ multi-client AMQP interoperability run [#53200557279](https://github.com/zharia/HyrxMQ/actions/runs/53200557279) passed for its broker-side test suite. That result belongs to HyrxMQ's network broker and must not be used as evidence that HyrxWASM implements AMQP.

## Remaining work and disposition

### HyrxWASM as currently specified

There is no AMQP implementation defect to remediate within HyrxWASM's declared embedded-engine scope. The conformance question is closed by the scope decision above.

The separate HyrxWASM component qualification and production deployment disposition remain governed by:

- [HyrxWASM package guide](../../src/hyrx_wasm/README.md)
- [Raw ABI qualification matrix](HYRXWASM_ABI_QUALIFICATION_MATRIX.md)
- [Release disposition and deployment gates](HYRXWASM_RELEASE_DISPOSITION.md)
- [Browser compatibility evidence](HYRXWASM_BROWSER_COMPATIBILITY.md)

The latest qualification is not blanket production approval. Browser support policy, target session duration, memory budgets, instance concurrency and lifecycle ownership remain deployment-owner decisions in the release disposition.

### If browser-to-broker AMQP is required

That is a distinct product increment, not an extension implied by the current HyrxWASM API. It must be designed and qualified as one of the following:

1. A browser AMQP 0-9-1 client connecting to the HyrxMQ WSS endpoint, leaving HyrxWASM as the local embedded engine; or
2. A separately specified AMQP 0-9-1-over-WSS client/transport layer added alongside HyrxWASM, with a clear ABI and lifecycle boundary.

Either route requires protocol-level tests against the AMQP 0-9-1 specification and a pinned broker/client interoperability matrix. At minimum, qualification must cover handshake and negotiation, channels, frame bounds, heartbeats, authentication/TLS, exchange and queue methods, content properties/typed field tables, publish and delivery, QoS, settlement, mandatory returns/confirms if advertised, closure/error semantics, reconnect behaviour and browser-origin/CSP constraints. Only features actually implemented and tested may be advertised.

No such browser AMQP client or network transport is claimed by this assessment. Do not silently turn the embedded HyrxWASM API into a purported AMQP implementation or weaken the protocol boundary to make the compatibility label appear satisfied.

## Final decision

**HyrxWASM: not AMQP 0-9-1 compliant, because it is not an AMQP implementation.** This is intentional and consistent with its documented architecture. Its embedded-engine qualification is a separate matter and has substantial passing evidence within the published test envelope. HyrxMQ's broker-side AMQP compatibility must be assessed independently.
