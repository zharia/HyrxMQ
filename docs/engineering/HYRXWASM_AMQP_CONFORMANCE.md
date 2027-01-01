# HyrxWASM AMQP Semantic Conformance — Corrected Scope

**Assessment date:** 1 January 2027  
**Component:** `src/hyrx_wasm`, raw C/WASM ABI and JavaScript facade  
**Intent:** embedded AMQP 0-9-1 semantics, independent of network transport; AMQP 0-9-1 over WebSocket is a subsequent transport capability.  
**Implementation status:** partial semantic foundation; full AMQP semantic conformance is not yet established.  
**Implementation programme:** [PI-HW-AMQP-001 — HyrxWASM AMQP Semantics and WebSocket Integration](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md)

## Scope correction

The previous revision of this assessment incorrectly concluded that AMQP conformance was not applicable because HyrxWASM did not implement a network client. That conclusion conflated **wire-protocol transport** with **messaging semantics** and did not reflect the product owner's intended architecture.

HyrxWASM is intended to provide AMQP-compatible messaging semantics directly inside a web application. Its embedded mode MUST work without TCP, a broker process or any network connection. A future AMQP-over-WebSocket adapter will provide remote connectivity; it must reuse the same semantic authority rather than create a second engine.

Accordingly, AMQP semantics are in scope. The absence of a TCP client in embedded mode is deliberate; the absence of a complete AMQP semantic model is remaining work.

## Current implementation evidence

The current C/WASM engine and JavaScript facade provide a substantial in-memory foundation:

- direct, fanout and topic exchanges; queue declarations, bindings and topology lifecycle;
- FIFO queues, multiple consumers and consumer-level prefetch;
- delivery ownership, ACK, reject/requeue, cancellation and outstanding-delivery requeue;
- payload and bounded UTF-8 string-header access;
- bounded atomic fanout, topic matching, accounting and statistics;
- bounded allocation, failure handling, raw ABI guards and actual WASM/JavaScript execution.

Qualification includes native regression and sanitiser tests, six seeded fuzz/reference-model campaigns, bounded state exploration, actual-WASM smoke/soak, memory exhaustion/recovery and pinned Chromium/Firefox/WebKit browser smoke. The latest recorded HyrxWASM qualification run is [CI #53201182358](https://github.com/zharia/HyrxMQ/actions/runs/53201182358), on source commit `285277cd73ceec41fdda35fba065aa3ed27f276e`. This is evidence for the scenarios exercised, not proof of AMQP semantic conformance.

HyrxMQ broker-side AMQP interoperability results are separate and MUST NOT be attributed to HyrxWASM.

## Current semantic disposition

The implemented primitives are not yet proven equivalent to the corresponding AMQP semantics. In particular, the current bounded string-header model is not a complete AMQP field-table implementation, and the current consumer prefetch contract does not establish all channel/consumer/global QoS rules.

Outstanding work includes:

- complete typed AMQP field values, nested field tables/arrays and message content properties;
- headers exchange and full routing/declaration equivalence;
- complete queue/consumer options and lifecycle semantics;
- logical connection/channel scope, delivery-tag semantics, basic.get, no-ack, recover and complete QoS;
- mandatory returns, publisher confirms and transaction semantics;
- normative method preconditions, error mapping and channel/connection failure scope;
- an independent specification-derived conformance suite and traceability matrix;
- the separately scoped AMQP-over-WebSocket transport and browser interoperability path.

The exact status of every method and rule must be revalidated against current source in M0 of PI-HW-AMQP-001. The programme defines the required embedded profile, extension classification, verification strategy and completion gates.

## Architectural rule

```text
Embedded JavaScript API ----+
                            +--> shared AMQP semantic layer --> Hyrx engine
AMQP 0-9-1 over WebSocket --+
```

The embedded API does not perform wire handshakes or socket operations. It must nevertheless preserve the logical semantics that matter to applications, including channel-scoped delivery tags, QoS, settlement, confirms, transactions and error scope. The WSS adapter handles protocol framing, negotiation, authentication, heartbeat and transport lifecycle.

AMQP 0-9-1 over WebSocket requires an explicit, tested byte-stream/subprotocol profile. Do not assume that arbitrary WebSocket message boundaries correspond to AMQP frame boundaries, or advertise universal interoperability without independent client tests.

## Conformance decision

**HyrxWASM is an intended embedded AMQP-semantic implementation, but its current implementation is only a partial foundation. Full AMQP 0-9-1 semantic conformance is NOT YET ESTABLISHED.** This is not a statement that embedded mode requires TCP. It does not.

The programme of record is [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md). The package guide describes the present implementation envelope; this assessment must be updated as the requirement matrix and qualification evidence advance.
