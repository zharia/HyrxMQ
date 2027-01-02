# HyrxWASM AMQP 0-9-1 Product Profile

**Programme:** PI-HW-AMQP-001  
**Normative protocol:** AMQP 0-9-1, pinned source and errata in [HYRXWASM_AMQP_SPEC_BASELINE.md](HYRXWASM_AMQP_SPEC_BASELINE.md).  
**WebSocket carrier:** repository-specific `hyrx-amqp091` binding at `/ws`; see [HYRXWASM_AMQP_WEBSOCKET_BINDING.md](HYRXWASM_AMQP_WEBSOCKET_BINDING.md).  
**Product intent:** AMQP semantic functionality embedded in a browser application without an AMQP/TCP dependency; the same message and operation model may also be used through a remote WebSocket session.

This document distinguishes protocol semantics from the capabilities of each execution mode. An operation absent from one mode is not silently approximated.

## Execution modes

### Embedded mode

- Runs in-process over the Hyrx engine and has no socket, TCP, DNS, broker process or network dependency.
- Uses logical connection and channel objects to preserve ownership, delivery-tag and QoS scope.
- Is volatile and memory-resident. A `durable` declaration flag is retained for declaration-equivalence checks; it does **not** promise persistence, restart recovery or disk durability.
- Performs operations synchronously. AMQP `no-wait` options therefore suppress no wire response; the local operation still validates and completes before returning.
- Uses the same canonical Basic properties and typed field-value model as the remote client.
- Enforces bounded engine/queue capacities and fails operations with structured AMQP errors rather than silently dropping unsupported options.

### WebSocket mode

- Carries the AMQP 0-9-1 byte stream over WSS using the custom `hyrx-amqp091` subprotocol. It is not RFC 7395 and is not the OASIS AMQP 1.0 WebSocket Binding.
- Reuses the AMQP frame, field-table and content-header codecs; WebSocket message boundaries are not AMQP frame boundaries.
- Delegates broker-side topology, consumer, settlement, transaction and durability semantics to the connected AMQP 0-9-1 server.
- The current client authentication mechanism is SASL PLAIN. TLS certificate verification is provided by the browser/runtime WebSocket implementation; the client does not disable certificate validation.
- The listener's default Origin policy is allow-all for compatibility. Exposed deployments must configure `HYRXMQ_WSS_ORIGIN` with a comma-separated strict allowlist; the live integration probe now verifies both allowed and rejected origins.
- The live WSS integration probe verifies TLS certificate/hostname rejection, the custom subprotocol upgrade and AMQP 0-9-1 session establishment. On source commit `8052fe3673e55d16b11a42cd3e92ec834cc55b01`, live Node and Chromium clients completed connect, channel open, queue declaration, publish, get, acknowledgement, queue deletion and orderly close. The expanded Chromium probe now also covers publisher confirms, mandatory returns, QoS, asynchronous consume/delivery, reject/requeue, redelivery and cancellation. The strict Origin allowlist probe verifies configured-origin acceptance and unlisted-origin rejection. The exact-head CI result is tracked in the programme and is not yet counted as passed.

## Embedded capability profile

| Feature | Disposition | Contract |
|---|---|---|
| Direct, fanout, topic and headers exchanges | Supported subset | Typed headers matching supports `x-match=all/any`; routing destinations are deduplicated and atomically committed. |
| Default exchange | Supported | Publish-only; queue name is the routing key. It cannot be explicitly declared, bound or unbound. |
| Exchange-to-exchange bindings | Supported subset | Routing graph and cycle rejection are implemented. |
| Alternate exchange | Supported subset | `alternate-exchange` is the only accepted non-empty exchange declaration argument. |
| Queue generated names, exclusive ownership, auto-delete, purge and delete preconditions | Supported | Lifecycle metadata is shared across logical connections using the same engine. |
| Queue declaration arguments | Unsupported | Non-empty argument tables fail with `NOT_IMPLEMENTED`; no TTL, max-length, dead-letter or arbitrary x-arguments are implied. |
| Exchange-binding arguments | Unsupported | Non-empty arguments fail closed. |
| Headers binding arguments | Supported subset | Typed field values and `x-match=all/any` are supported. |
| Basic properties and typed field tables | Supported subset | The implemented AMQP field-value profile and all Basic properties are represented; remaining normative boundary vectors are tracked in the conformance matrix. |
| Mandatory returns and publisher confirms | Supported subset | Returns preserve body/properties; embedded confirms are synchronous outcomes, not network acknowledgements. |
| Consumer no-ack and exclusive consumers | Supported | No-ack settles on delivery; exclusive ownership is logical-connection scoped. |
| Consumer `no-local` | Excluded | The embedded engine envelope does not yet carry a trusted publisher logical-connection identity. The operation fails closed rather than pretending to filter messages. |
| Prefetch count and size | Supported subset | Per-consumer and channel-global limits are enforced over outstanding deliveries; zero means unlimited within the engine's own hard resource bounds. |
| Basic.get | Supported | Synchronous get, no-ack and manual settlement are supported. |
| Basic.recover | Supported subset | `requeue=true` returns outstanding messages to the queue. `requeue=false` re-delivers to the original registered consumer with a new channel delivery tag; outstanding Basic.Get deliveries are requeued because no registered consumer exists to receive them. |
| Basic.ack, reject, RabbitMQ basic.nack | Supported subset | Single/multiple settlement, delivery-tag zero and requeue/discard are implemented. |
| AMQP transactions (`tx.select/commit/rollback`) | Excluded in embedded mode | The engine currently lacks an atomic multi-message plus settlement transaction primitive. The embedded capability is explicitly false; no sequential-publish emulation is permitted because it would violate rollback atomicity. The WebSocket client exposes broker-managed transaction methods. |
| Persistence and crash recovery | Excluded | The embedded profile is volatile by design. |
| Deprecated `basic.immediate` | Excluded | The embedded and WebSocket APIs reject it explicitly. |
| SASL challenge/response mechanisms other than PLAIN | Transport profile excluded | The current WSS client selects PLAIN only and rejects servers that do not offer it. |
| `channel.flow` | Not advertised | No flow-control state machine is implemented; bounded frame/body limits and WebSocket backpressure remain the transport controls. |

## Compatibility and error rules

1. Unsupported flags, argument tables and methods MUST fail explicitly. They MUST NOT be accepted and ignored.
2. `durable=true` is declaration metadata only in embedded mode. It is not a promise of persistence.
3. Publisher confirms in embedded mode mean the synchronous in-memory operation reached its terminal outcome. They are not equivalent to durable broker confirms.
4. An embedded mandatory unroutable publish returns `NO_ROUTE` with the original message envelope.
5. Queue/exchange declaration equivalence is evaluated against the metadata retained by the logical embedded engine.
6. Channel-scoped failures close the affected logical channel; connection-scoped failures close the logical connection.
7. Remote WSS operations are governed by the peer's AMQP 0-9-1 implementation. The client does not claim that every embedded profile exclusion is supported by the remote broker.

## Explicit non-claims

- Full AMQP 0-9-1 broker conformance.
- Durable queue/message storage or crash recovery in embedded mode.
- RabbitMQ-specific queue arguments beyond the explicitly listed support.
- Interoperability with AMQP 1.0 WebSocket endpoints.
- Live browser-to-broker interoperability until a real browser completes the WSS end-to-end suite.
- Complete conformance until each supported matrix obligation has a passing independent normative oracle and the remaining profile decisions are traceable.

## Qualification gates

The profile is complete only when:
- each of the 53 method and 122 field obligations is linked to an implementation, an executable test or an explicit profile disposition;
- every supported embedded feature has independent semantic tests and failure-state invariants;
- the WSS client passes mock and live HyrxMQ broker tests, including TLS, Origin, authentication, heartbeat, frame chunking, close and loss cases;
- a real browser completes the same live WSS workflow;
- the CI run for the exact final source commit passes native, sanitizer, actual-WASM, semantic, browser and broker integration jobs;
- documentation and release artefacts state the exact feature profile and do not claim blanket AMQP conformance.

## Qualification boundaries

The profile is a deliberately bounded AMQP 0-9-1 semantic surface, not a claim of complete broker parity. The following edge partitions are not claimed by PI-HW-AMQP-001 and must not be inferred from the implemented subsets:

- exhaustive connection exception choreography and every channel-flow/method-precondition precedence combination;
- multi-process owner-death races for exclusive queues and consumers, and concurrent declaration/deletion race precedence;
- allocator-failure injection at maximum fanout and unbounded routing-graph stress;
- malformed UTF-8 field-table key policy beyond the tested short-string byte/length contract;
- every overflow/oversize byte-QoS boundary and multi-consumer recover/cancel/close interleaving;
- WSS frame-loss, reconnect and close-race permutations beyond the live TLS, Origin, frame-stream and browser round-trip suite.

These are explicit qualification exclusions, not silently accepted semantics. The implemented subset remains subject to the exact test and differential evidence in [the requirements matrix](HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md). Unsupported operations/arguments fail closed. The profile makes no persistence, durable-recovery, exactly-once, full AMQP feature-parity or standard-AMQP-over-WebSocket claim.
