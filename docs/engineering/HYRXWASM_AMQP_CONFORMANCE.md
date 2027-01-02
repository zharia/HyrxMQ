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


## M0 source-audit refinement

The source audit and initial requirement classification are recorded in [HYRXWASM_PI_M0_SOURCE_AUDIT.md](HYRXWASM_PI_M0_SOURCE_AUDIT.md) and [HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md](HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md). The audit refines the earlier gap list:

- The WASM exchange enum includes a headers value, but `hyrx_exchange_match` explicitly returns no match for it; the binding representation has no argument table and the public declaration rejects the type. Native Hyrx core routing and the AMQP adapter already support header arguments and x-match semantics. Treat this as a port/API integration task, not as completed WASM functionality.
- Native AMQP adapter code has a byte-faithful content-property path (`publish_with_props`), but ordinary publish is documented as not carrying properties. WASM currently carries only bounded string headers and an opaque caller ID.
- The native field-table implementation is a subset, not a complete AMQP field-value algebra. It must not be represented as full typed-field support.
- A Go benchmark client implements a TCP/WebSocket transport seam with custom Hyrx AMQP 0-9-1 WebSocket binding `hyrx-amqp091` subprotocol and `/ws` path. It is not a browser client and does not qualify the WSS milestone.

ABI 1.6 is the current baseline. It preserves AMQP Basic content-header bytes through the WASM message envelope and exposes queue purge; the embedded facade and WebSocket client implement substantial semantic subsets but are not full protocol conformance. The requirements matrix now classifies the major semantic domains. M0 has immutable XML/PDF pins, SHA-256 checksums and a 6-class/53-method/122-field inventory; method/field implementation disposition, final errata crosswalk and deployed WSS verification remain open.


## ABI 1.3 message-envelope evidence

The canonical field-value and Basic content-header codecs are now connected to the raw WASM message lifecycle. The additive 1.3 ABI carries opaque Basic content-header bytes, enforces a 1 MiB cap, preserves the bytes across queue/fanout cloning and exposes delivery size/read. The JS facade reconstructs Basic properties and typed headers. The new native/actual-WASM tests cover round-trip, clone ownership, invalid delivery, short-buffer no-write and allocation rollback. CI qualification is pending; see the 40-export ABI matrix.


## Current implementation status — ABI 1.6

The raw ABI is version 1.6 with 42 exports. Basic content-header bytes are preserved through publish, queue/fanout cloning and delivery. The embedded facade supports direct/fanout/topic routing plus headers exchanges with typed x-match=all/any binding arguments; atomic multi-queue headers routing; Basic properties; mandatory returns; synchronous publisher confirms; channel-scoped delivery tags; basic.get; no-ack and exclusive consumers; per-consumer and global prefetch counts; multi-ack; basic.nack/requeue/discard; basic.recover(requeue=true); queue.purge; and exclusive queue lifecycle.

The WebSocket client uses the custom Hyrx AMQP 0-9-1 WebSocket binding and now performs AMQP connection negotiation, SASL PLAIN, tune/open/channel-open, heartbeat scheduling, exchange/queue declaration and binding, Basic publish/get/consume, content-frame assembly, QoS, ack/reject/nack/recover, publisher confirms, transactions and per-channel asynchronous event dispatch.

Remaining gaps include embedded transactions, remote mandatory returns, no-local consumers, byte-based QoS, complete queue/exchange argument equivalence, complete AMQP method preconditions/error choreography, unsolicited multi-channel interleaving, additional SASL mechanisms, durable recovery (excluded by volatile product scope), and live broker/browser interoperability. The method/field inventory is a source map, not proof that every normative field rule has passed.

The XML/PDF source baseline is pinned to immutable upstream commit b8e975a762b8677263ebbbba1e70654b5263af81 with Git blob IDs and SHA-256 digests recorded in HYRXWASM_AMQP_SPEC_BASELINE.md. The artefacts are not vendored. CI for the accumulated ABI 1.6, embedded-semantic and WebSocket-client changes remains pending; no green result is claimed here.


## ABI 1.5 settlement update

ABI 1.5 adds hyrx_discard for reject/nack without requeue. The embedded facade now supports both requeue and discard settlement; the actual-WASM smoke verifies queue-depth removal and repeated-settlement rejection. The public ABI matrix now contains 41 exports.


## Custom WebSocket binding correction

The WSS carrier in this repository transports AMQP 0-9-1, not AMQP 1.0. RFC 7395 is XMPP over WebSocket; the OASIS AMQP WebSocket Binding is for AMQP 1.0. The repository therefore defines a custom binding using the `hyrx-amqp091` subprotocol and `/ws` endpoint. Its byte-stream contract and conformance obligations are specified in [HYRXWASM_AMQP_WEBSOCKET_BINDING.md](HYRXWASM_AMQP_WEBSOCKET_BINDING.md). The former `amqp` subprotocol claim was incorrect and has been removed from the active client/server code.


## ABI 1.6 atomic headers routing

The embedded headers exchange no longer performs sequential publishToQueue calls. It resolves and deduplicates matching queues, then invokes HyrxEngine.publishToQueues, backed by hyrx_engine_publish_to_queues and the additive hyrx_publish_to_queues_with_envelope ABI export. All destination queues are preflighted and all message clones are prepared before any enqueue. Native, raw ABI and actual-WASM tests cover capacity, missing destination and clone-allocation rollback. This closes the partial-routing failure mode for headers exchanges; CI qualification is pending.


## ABI 1.6 current semantic status

ABI 1.6 adds atomic explicit-destination publish. The embedded headers exchange now computes all matching destination queues and commits the message to all of them atomically; a missing/full destination or clone-allocation failure cannot leave a partial fanout. The raw ABI contains 42 exports. Queue-exclusive lifecycle and discard settlement are also present in the current embedded subset. These are implementation facts, not yet a complete normative conformance declaration.

## Current profile and implementation reconciliation — 2 January 2027

The current supported/excluded surface is defined by [HYRXWASM_AMQP_PROFILE.md](HYRXWASM_AMQP_PROFILE.md). In particular:

- Embedded queue/exchange lifecycle now includes generated names, declaration equivalence, exclusive ownership, auto-delete, conditional queue deletion and stale-binding cleanup.
- Embedded routing includes exchange-to-exchange bindings with cycle prevention and alternate-exchange fallback; atomic multi-queue publication remains backed by ABI 1.6.
- Embedded QoS now enforces byte and count budgets per consumer and channel-global scope.
- Embedded Basic.Recover(false) redelivers outstanding consumer deliveries to their original consumer with new channel tags; Basic.Get deliveries are requeued because no consumer recipient exists.
- No-local and transactions are explicit embedded profile exclusions, not silently ignored flags. WSS mode delegates transaction semantics to the AMQP broker.
- Remote exchange.bind/unbind methods are implemented. Unsupported non-empty exchange-binding arguments and queue declaration arguments fail closed in embedded mode.

The recent semantic CI run exposed a stale typed-longstr assertion, non-idempotent publisher-confirm wait behaviour and a mock-broker frame-ordering failure. The first two have been corrected; the third now has explicit mock-server frame capture for diagnosis. The later runs were cancelled by subsequent pushes before completion. No green semantic-suite result is claimed for the current source head.

Current qualification still requires a stable green CI run on the exact final commit, executable normative obligations for all in-scope methods/fields, an automated RabbitMQ differential suite, and a real browser-to-live-WSS workflow. See the PI status table in [PROGRAM_INCREMENT.md](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md).

The live broker's `connection.start` properties table exposed a nested field-table framing defect. The codec fix and exact wire vector are committed; the next uncancelled CI run must requalify the full AMQP WSS session before this gate can be closed.
