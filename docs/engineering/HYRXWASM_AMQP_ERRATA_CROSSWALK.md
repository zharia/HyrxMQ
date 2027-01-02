# AMQP 0-9-1 Errata Crosswalk

**Programme:** PI-HW-AMQP-001  
**Normative base:** AMQP Working Group AMQP 0-9-1, 13 November 2008.  
**Interpretation source:** [RabbitMQ AMQP 0-9-1 errata](https://www.rabbitmq.com/amqp-0-9-1-errata), reviewed 2 January 2027.  
**Purpose:** record each published erratum, the Hyrx profile decision, and the implementation or qualification consequence. Errata are interpretations/corrections, not a replacement protocol version.

Disposition vocabulary:
- **ADOPTED** — implementation follows the erratum.
- **PROFILED** — behaviour is deliberately restricted; unsupported requests fail explicitly or are delegated to the remote broker.
- **OPEN** — implementation work or executable qualification remains.

| # | Erratum | Hyrx decision | Status / consequence |
|---:|---|---|---|
| 1 | Ambiguous use of “consumer” | Interpret generically as client/peer except where a {connection, channel, consumer-tag} identity is specified. | ADOPTED — embedded consumer ownership is channel-scoped; remote consumer tags remain channel-local. |
| 2 | basic.recover(requeue=false) is under-specified for basic.get deliveries and cancelled consumers | Embedded recover(false) redelivers outstanding registered-consumer deliveries to the original consumer with a new tag; Basic.Get deliveries are requeued because no consumer recipient exists. | ADOPTED_WITH_PROFILE_RULE — executable embedded tests cover both delivery classes; remote client transmits the flag to the broker. |
| 3 | Field-table type tags differ between final 0-9-1 XML and deployed Rabbit/Qpid clients | Use the RabbitMQ interoperability mapping (s signed 16-bit, l signed 64-bit, x byte array, etc.); do not silently mix the incompatible XML tags. | ADOPTED — field codec explicitly rejects tag U; the profile is named in the spec baseline and tests. |
| 4 | Field-array length is unspecified and long-int is likely a typo | Encode/decode a uint32 byte-length prefix, matching RabbitMQ field-table length handling. | ADOPTED — field-array codec measures encoded octets and rejects truncated/trailing data. |
| 5 | Exclusive/auto-delete deletion timing is unspecified | Embedded queues delete synchronously after the last consumer leaves (only after a consumer existed); exclusive queues delete when their owning logical connection closes. | ADOPTED — queue lifecycle tests cover cancel and connection-close cleanup. |
| 6 | Queue/exchange declaration equivalence and pre-existence errors are underspecified | Compare every implemented declaration attribute and supported argument; unsupported non-empty argument tables fail closed. | PROFILED — type/flag equivalence and supported alternate-exchange semantics are implemented; arbitrary queue and exchange arguments are excluded by the product profile. |
| 7 | Exclusive queue rule omits operations such as basic.get and queue.unbind | Exclusive ownership covers declare, bind, unbind, purge, delete, consume, get and default-exchange publish. | ADOPTED — shared-engine cross-connection tests cover the full access gate set. |
| 8 | Exclusive-resource error precedence is unspecified | Check queue ownership before ordinary declaration/precondition checks. | ADOPTED — exclusive queue access checks run before operation-specific conditions and return RESOURCE_LOCKED. |
| 9 | Passive plus no-wait conflicts with missing/exclusive resource errors | Missing or inaccessible passive resources still fail; no-wait must not hide the exception. | PROFILED — embedded no-wait declarations are rejected explicitly; passive existence checks are implemented. |
| 10 | channel-max / frame-max zero values are ambiguous in tune negotiation | Treat zero as no limit specified; negotiate the minimum non-zero limit and send that negotiated value in tune-ok. | ADOPTED — client now sends negotiated channel/frame/heartbeat values; mock-broker assertions cover them. |
| 11 | frame-max total-size wording conflicts with unsplittable method/header frames | Enforce the negotiated frame limit on complete frames; content bodies may be split, methods/content headers may not. | ADOPTED — parser validates complete frames and publisher segments body frames to the negotiated maximum. |
| 12 | Heartbeat grammar omits payload bytes | Use the interoperable eight-byte heartbeat frame (type 8, channel 0, zero-length payload, frame-end). | ADOPTED — frame codec emits/parses the eight-byte form; frame-stream tests exercise it. |
| 13 | Heartbeat monitoring start instruction refers to receiving connection.open | Start sending after tune negotiation; begin peer-heartbeat monitoring only after connection.open-ok. | ADOPTED — frame stream separates heartbeat transmission from monitoring; timeout-phase test added. |
| 14 | Default-exchange access wording is vague | Default exchange is publish-only; do not expose it to explicit declare/bind/unbind/delete operations. | ADOPTED — embedded facade rejects default-exchange declaration/binding/unbinding/deletion and permits routing-key queue publish. |
| 15 | EBNF grammar uses 8*OCTET where exactly eight octets are intended | Use the corrected fixed-width interpretation in codecs and frame fields. | ADOPTED — fixed-size frame fields are parsed with exact-width bounds checks. |
| 16 | String-vs-byte semantics are unclear | Preserve long-string payloads as bytes when they are not valid UTF-8; decode protocol short strings under the explicit UTF-8 interoperability profile. | ADOPTED — field codec preserves binary S values and x values; short strings use fatal UTF-8 decoding. |
| 17 | Reply code 312 NO_ROUTE is missing from the original list | Use 312 for mandatory unroutable Basic publishes/returns. | ADOPTED — embedded return objects and WebSocket basic.return carry 312. |
| 18 | Missing undeclared queue-name 502 is described at the wrong exception scope | Distinguish malformed method syntax from ordinary missing resources; preserve method identity and the selected channel/connection error scope. | PROFILED_AND_TESTED — the method-level error contract defines the current profile mapping; remote broker reply codes are surfaced without remapping. |
| 19 | Text confuses auto-delete and exclusive deletion | Exclusive queues are connection-owned; auto-delete queues are deleted after their last consumer leaves, but not before a consumer has existed. | ADOPTED — consumer cancellation/channel-close and owner-connection cleanup are implemented and tested. |
| 20 | Durability of predeclared amq.* exchanges is unspecified | Do not imply persistent storage in the volatile embedded engine; broker durability belongs to the remote broker. | PROFILED — built-ins exist in memory only; no durability guarantee is advertised. |
| 21 | Unknown Basic delivery-tag handling is unspecified | Reject unknown or already-settled tags with PRECONDITION_FAILED. | ADOPTED — embedded settlement validates channel-local outstanding tags; raw and semantic tests cover repeated/unknown settlement. |
| 22 | Invalid heartbeat error description is ambiguous | Invalid frame syntax/heartbeat structure is a connection-level framing failure, not a channel method error. | PROFILED — malformed frame input fails the stream closed; broker-specific wire-close choreography remains peer-owned. |
| 23 | server-properties.host should not be required | Accept absent host metadata; treat server properties as optional implementation metadata. | ADOPTED — client parses the field table without requiring host. |
| 24 | Several synchronous commands lack a no-wait flag | No-wait is method-specific; never invent a response or suppress a required reply. | PROFILED — the remote client encodes no-wait only on methods that define it; embedded operations complete synchronously and return local results. |
| 25 | Auto-delete exchange flag was deprecated despite useful semantics | Delete an auto-delete exchange after its final binding is removed, once it has had a binding. | ADOPTED — embedded lifecycle tracks queue and exchange bindings and deletes after the final unbind. |
| 26 | Internal exchange flag was deprecated despite useful semantics | Internal exchanges reject direct client publishing while remaining usable as exchange-to-exchange destinations. | ADOPTED — embedded publish enforces internal access and exchange graph routing remains available. |
| 27 | Basic content property descriptions incorrectly tie delivery-mode/priority to queues | Treat these as message content properties; persistence and priority effects depend on broker/queue implementation. | ADOPTED — Basic codec represents all 13 active content properties plus the reserved empty slot; volatile embedded mode does not claim persistence or priority scheduling. |
| 28 | basic.recover synchronicity is incorrectly omitted from XML | Use synchronous basic.recover method 110 and recover-ok 111; distinguish deprecated recover-async 100. | ADOPTED — WebSocket client now sends 110/111; mock-broker tests assert the identifiers. |
| 29 | PDF and XML disagree on heartbeat frame type | Follow deployed RabbitMQ wire behaviour and the corrected eight-byte frame with type 8. | ADOPTED — AMQP_FRAME.HEARTBEAT is 8; frame codec tests cover it. |
| 30 | Durable plus exclusive queue declaration is undefined | Treat durable+exclusive as exclusive transient, and never imply persistence in the volatile engine. | ADOPTED — declaration normalises the durable+exclusive combination to volatile exclusive metadata. |

## Completion gates arising from errata

The implementation dispositions for the 30 errata are now recorded. Remaining qualification is profile-scoped: preserve the executable declaration/lifecycle/error/no-wait vectors in CI, and keep arbitrary argument semantics and wire-close choreography explicitly excluded where the product profile does not implement them. The crosswalk is interpretive documentation, not conformance evidence.

## Relationship to source baseline

The original 0-9-1 PDF and immutable XML pin, including Git blob IDs and SHA-256 checksums, are recorded in [HYRXWASM_AMQP_SPEC_BASELINE.md](HYRXWASM_AMQP_SPEC_BASELINE.md). The 53-method / 122-field source inventory is in [HYRXWASM_AMQP_METHOD_TRACEABILITY.md](HYRXWASM_AMQP_METHOD_TRACEABILITY.md). The current implementation status is in [HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md](HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md).


## Queue/exchange lifecycle update — 2 January 2027

Embedded logical connections sharing an engine now share queue/exchange lifecycle metadata. Generated queue names, declaration equivalence for implemented flags, exclusive queue ownership, auto-delete queues, exclusive-queue connection cleanup, queue if-unused/if-empty deletion preconditions, exchange if-unused deletion, internal publish restrictions and auto-delete exchanges are implemented. Arbitrary non-empty queue/exchange argument tables remain excluded; alternate-exchange is the supported exchange declaration argument.


## Exchange graph update — 2 January 2027

The embedded profile supports recursive exchange-to-exchange routing, cycle prevention, alternate-exchange fallback, internal-exchange publish restrictions and auto-delete exchange lifecycle. Routing is resolved to a deduplicated queue set and committed atomically through ABI 1.6. The remote WebSocket client exposes exchange.bind/unbind; non-empty binding arguments remain excluded in embedded mode.
