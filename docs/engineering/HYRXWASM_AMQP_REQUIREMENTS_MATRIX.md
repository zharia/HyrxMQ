# HyrxWASM AMQP 0-9-1 Semantic Requirements Matrix

**Programme:** PI-HW-AMQP-001  
**Normative baseline:** AMQP 0-9-1 specification revision and errata disposition in [HYRXWASM_AMQP_SPEC_BASELINE.md](HYRXWASM_AMQP_SPEC_BASELINE.md).  
**WebSocket profile:** custom Hyrx AMQP 0-9-1 binding, `hyrx-amqp091`, defined in [HYRXWASM_AMQP_WEBSOCKET_BINDING.md](HYRXWASM_AMQP_WEBSOCKET_BINDING.md).  
**Raw ABI:** 1.6, 42 exports; see [HYRXWASM_ABI_QUALIFICATION_MATRIX.md](HYRXWASM_ABI_QUALIFICATION_MATRIX.md).

## Status semantics

- **EXISTS_NOT_AMQP_VERIFIED** — implementation and targeted tests exist; complete normative vectors and broker differential proof are outstanding.
- **PARTIAL** — a defined subset is implemented; unsupported semantics are listed.
- **MISSING** — no implementation exists.
- **PROFILE_DECISION** — deliberately excluded or narrowed by the documented Hyrx profile.
- **EXCLUDED** — outside the volatile embedded product contract.

This matrix describes AMQP semantics, not raw C export coverage. An implemented subset is not a claim of complete AMQP 0-9-1 conformance.

## Connection and channel model

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Connection | Logical connection lifecycle and independent context | EXISTS_NOT_AMQP_VERIFIED | `AMQPEmbeddedConnection` owns channel lifecycle, exchange/binding state and engine integration; WebSocket client negotiates AMQP start/SASL/tune/open | Full connection exception choreography and broker differential tests |
| Connection | Embedded/offline operation | EXISTS_NOT_AMQP_VERIFIED | Embedded semantic API runs in-process with no TCP or network dependency | Qualification under browser/WASM memory and lifecycle limits |
| Connection | SASL PLAIN over WSS | PARTIAL | WebSocket client implements PLAIN and validates the selected custom subprotocol | Additional SASL mechanisms and live TLS/broker qualification |
| Channel | Independent channel state | EXISTS_NOT_AMQP_VERIFIED | Per-channel consumers, tags, QoS, confirms, transactions, errors and async-frame queues | Full channel-flow and method-precondition semantics |
| Channel | Channel-scoped delivery tags | EXISTS_NOT_AMQP_VERIFIED | Channel-local sequence maps to engine consumer/delivery identifiers; multi-ack and tag-zero semantics implemented | Normative cross-channel isolation vectors |
| Channel | Broker-initiated close and scoped errors | PARTIAL | Channel.close/connection.close are acknowledged and surfaced as structured AMQP errors; channel event queues are cleared | Exhaustive reply-code/class/method mapping and error precedence |

## Exchanges, queues and bindings

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Exchange | Direct routing | EXISTS_NOT_AMQP_VERIFIED | Native matcher and embedded facade; default exchange routes to same-named queue | Full routing-key, empty-key and redeclaration vectors |
| Exchange | Fanout routing | EXISTS_NOT_AMQP_VERIFIED | Native engine preflights destinations and commits fanout atomically | Exhaustive allocation/capacity/deduplication partitions |
| Exchange | Topic routing | EXISTS_NOT_AMQP_VERIFIED | Bounded dynamic-programming matcher | Normative wildcard and boundary vectors |
| Exchange | Headers routing | EXISTS_NOT_AMQP_VERIFIED | Typed `x-match=all/any` matching over Basic headers; matching destination queues deduplicated and atomically committed through ABI 1.6 | Complete field-type equality vectors and broker differential proof |
| Exchange | Default exchange | EXISTS_NOT_AMQP_VERIFIED | Empty exchange name routes the routing key to the queue with that name | Full broker-equivalence proof |
| Exchange | Declare/passive/redeclare equivalence | EXISTS_NOT_AMQP_VERIFIED | Type, durable, auto-delete, internal and arguments equivalence; alternate-exchange is the only supported non-empty declaration argument | Full normative redeclaration and broker differential vectors |
| Exchange | Delete predeclared exchanges | EXISTS_NOT_AMQP_VERIFIED | Built-in exchanges are protected from deletion | Normative reply-code/error-precedence vectors |
| Queue | Declare and passive existence | EXISTS_NOT_AMQP_VERIFIED | Generated names, passive existence and durable/exclusive/auto-delete declaration equivalence; durable remains volatile metadata | Non-empty queue arguments and full broker differential proof |
| Queue | Exclusive queue ownership | EXISTS_NOT_AMQP_VERIFIED | Logical connection owns exclusive queue; declare/bind/unbind/purge/delete/consume/get/default publish are gated; owner close deletes queue | Multi-connection broker differential and lifecycle stress vectors |
| Queue | Durable queue/message recovery | EXCLUDED | Embedded profile is intentionally volatile and in-memory | No persistence or recovery is implied |
| Queue | Auto-delete and full queue arguments | PARTIAL | Auto-delete after the last consumer leaves is implemented; non-empty queue argument tables remain unsupported | x-message-ttl, x-max-length, dead-letter and arbitrary argument semantics |
| Queue | Delete with if-unused/if-empty preconditions | EXISTS_NOT_AMQP_VERIFIED | if-unused and if-empty preconditions include active consumers and in-flight deliveries; queue cleanup spans shared channels | Full normative reply-code and race vectors |
| Queue | Purge ready messages | EXISTS_NOT_AMQP_VERIFIED | ABI 1.4 `hyrx_purge_queue`; ready inbox/outbox messages removed, in-flight deliveries preserved | Exhaustive mixed-store and concurrent-delivery partitions |
| Binding | Bind/unbind direct/fanout/topic | EXISTS_NOT_AMQP_VERIFIED | Native binding primitives and embedded facade | Full duplicate and argument equivalence |
| Binding | Typed headers binding arguments | EXISTS_NOT_AMQP_VERIFIED | Typed field table with `x-match=all/any` | Arbitrary vendor-specific binding arguments |

## Message model and publication

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Message | AMQP Basic content properties | EXISTS_NOT_AMQP_VERIFIED | All 14 Basic properties encoded/decoded; ABI 1.3 envelope preserves bytes through clone and delivery | Full byte-vector and broker differential coverage |
| Message | Typed field tables and arrays | EXISTS_NOT_AMQP_VERIFIED | RabbitMQ field-value profile, nested tables/arrays, binary long strings, decimals and timestamps | Remaining normative type/overflow vectors and cross-language proof |
| Message | Field-table key short-string semantics | EXISTS_NOT_AMQP_VERIFIED | 255-octet short-string limit; embedded NUL preserved; no invented identifier grammar | Full malformed UTF-8 and boundary vectors |
| Message | Message ID/correlation/reply metadata | EXISTS_NOT_AMQP_VERIFIED | Basic content header preserves message-id, correlation-id, reply-to and related properties | Broker interoperability proof |
| Publish | Mandatory unroutable return | EXISTS_NOT_AMQP_VERIFIED | Embedded API returns NO_ROUTE with original body/properties; WebSocket client assembles basic.return before confirm ack | Live broker and empty-body return tests |
| Publish | Atomic multi-queue routing | EXISTS_NOT_AMQP_VERIFIED | ABI 1.6 `hyrx_publish_to_queues_with_envelope` preflights all queues and allocates all clones before mutation; headers exchange uses it | Full allocation, duplicate-destination and maximum-fanout partitions |
| Publish | Publisher confirms | PARTIAL | Embedded synchronous confirms; WebSocket client confirm.select/ack/nack, cumulative and tag-zero semantics | Broker ordering, timeout and nack interleaving vectors |
| Transactions | Tx.select/commit/rollback | PARTIAL | WebSocket client implements AMQP transactions | Embedded atomic multi-operation transactions and rollback semantics |

## Consumers, delivery, QoS and settlement

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Consumer | Basic.consume/cancel | EXISTS_NOT_AMQP_VERIFIED | Generated or caller-supplied tags, cancel, broker-initiated basic.cancel event handling | Full no-wait and broker-cancel lifecycle vectors |
| Consumer | No-ack | EXISTS_NOT_AMQP_VERIFIED | Embedded no-ack consume/get auto-settles; WebSocket flags implemented | Broker differential proof |
| Consumer | Exclusive consumer | EXISTS_NOT_AMQP_VERIFIED | Ownership enforced across embedded channels | Connection owner-death and error-precedence tests |
| Consumer | No-local | MISSING | Not implemented | Implement or explicitly exclude in profile |
| Delivery | Basic.get | EXISTS_NOT_AMQP_VERIFIED | Embedded and WebSocket synchronous get; get-empty returns no message | Full broker vectors and error paths |
| Delivery | Redelivered flag | EXISTS_NOT_AMQP_VERIFIED | Embedded deliveryCount projection and WebSocket get/deliver bit decoding | Requeue/redelivery end-to-end broker proof |
| QoS | Prefetch count per consumer/channel | EXISTS_NOT_AMQP_VERIFIED | Per-consumer and channel-global count limits; zero means unlimited | Normative scope/ordering vectors |
| QoS | Prefetch size in octets | MISSING | Count-based limits only | Implement or document profile exclusion |
| Settlement | Basic.ack single/multiple | EXISTS_NOT_AMQP_VERIFIED | Channel-scoped tags, multi-ack and delivery-tag zero (= all outstanding) | Cross-channel and stale-tag vectors |
| Settlement | Basic.reject requeue/discard | EXISTS_NOT_AMQP_VERIFIED | ABI 1.5 `hyrx_discard` plus native requeue path | Dead-letter exchange routing and broker proof |
| Settlement | Basic.nack requeue/discard | EXISTS_NOT_AMQP_VERIFIED | RabbitMQ extension, multiple and delivery-tag zero supported | Dead-letter exchange routing and broker proof |
| Settlement | Basic.recover | PARTIAL | `requeue=true` implemented | `requeue=false` original-recipient semantics |

## WebSocket transport and conformance

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Transport | Custom AMQP 0-9-1 WebSocket binding | EXISTS_NOT_AMQP_VERIFIED | Broker WSS listener, Go benchmark transport and JS client negotiate `hyrx-amqp091`; binary payloads carry AMQP byte-stream chunks | Live browser/broker WSS interoperability |
| Transport | Arbitrary WebSocket message chunking | EXISTS_NOT_AMQP_VERIFIED | JS parser tests split frames across messages and combine multiple frames in one message; WSS server accumulates payload bytes | Server-side partial/multiple-message integration suite |
| Transport | Heartbeats and close mapping | PARTIAL | AMQP heartbeat send/monitor; connection/channel close acknowledgement and scoped errors | Live timeout/close and TLS-loss qualification |
| Transport | Per-channel asynchronous event dispatch | EXISTS_NOT_AMQP_VERIFIED | Separate per-channel event queues/predicates for Basic deliver/return/cancel/ack/nack | Additional async method classes and stress interleavings |
| Conformance | Normative method/field vectors | PARTIAL | Source inventory, codec vectors, native/raw ABI/actual-WASM tests | Full obligation-by-obligation executable coverage |
| Conformance | Broker differential suite | MISSING | No completed RabbitMQ differential suite for the full semantic surface | Implement and run differential matrix |
| Conformance | Browser/WSS interoperability | MISSING | Mock WebSocket and WSS listener tests exist; no completed live browser-to-broker suite | Real TLS, Origin, browser and broker qualification |

## Product boundary

The embedded semantic API is deliberately volatile and in-memory. Durable queues, persistence, crash recovery and disk-backed message retention are **EXCLUDED** from this PI's product contract. This does not excuse missing volatile AMQP semantics listed above.

**Current assessment:** substantial implementation exists through ABI 1.6 (42 exports), but PI-HW-AMQP-001 is not complete. M0 errata disposition, exhaustive M1–M6 normative qualification, live custom-binding M7 interoperability and M8 release/handover remain open.


## M2 exchange graph and alternate routing

The embedded semantic layer now resolves direct, fanout, topic and headers exchanges through a shared binding graph. RabbitMQ-style exchange-to-exchange bindings are supported with cycle prevention; alternate-exchange is supported as the single non-empty exchange declaration argument. All resolved queue destinations are deduplicated and published atomically through ABI 1.6. Remote WebSocket exchange.bind/unbind and non-empty exchange-binding arguments remain open.
