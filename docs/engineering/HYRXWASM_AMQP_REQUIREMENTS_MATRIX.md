# HyrxWASM AMQP 0-9-1 Semantic Requirements Matrix

**Programme:** PI-HW-AMQP-001  
**Normative baseline:** AMQP 0-9-1 specification revision and errata disposition in [HYRXWASM_AMQP_SPEC_BASELINE.md](HYRXWASM_AMQP_SPEC_BASELINE.md).  
**WebSocket profile:** custom Hyrx AMQP 0-9-1 binding, `hyrx-amqp091`, defined in [HYRXWASM_AMQP_WEBSOCKET_BINDING.md](HYRXWASM_AMQP_WEBSOCKET_BINDING.md).  
**Raw ABI:** 1.7, 43 exports; see [HYRXWASM_ABI_QUALIFICATION_MATRIX.md](HYRXWASM_ABI_QUALIFICATION_MATRIX.md).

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
| Connection | Logical connection lifecycle and independent context | IMPLEMENTED_SUBSET | `AMQPEmbeddedConnection` owns channel lifecycle, exchange/binding state and engine integration; WebSocket client negotiates AMQP start/SASL/tune/open | Embedded connection lifecycle/cleanup tests and live Node/Chromium WSS connect/open/close evidence pass; exhaustive connection exception choreography is outside the declared profile |  |
| Connection | Embedded/offline operation | IMPLEMENTED_SUBSET | Embedded semantic API runs in-process with no TCP or network dependency | Actual WASM semantic and 250,000-cycle soak tests pass; browser compatibility and a 10,000-operation no-network performance probe pass. Browser/WASM memory-envelope stress remains |  |
| Connection | SASL PLAIN over WSS | IMPLEMENTED_SUBSET | PLAIN negotiation and custom subprotocol are tested against a live TLS/WSS broker and Chromium browser | Additional SASL mechanisms are an explicit profile exclusion |
| Channel | Independent channel state | IMPLEMENTED_SUBSET | Per-channel consumers, tags, QoS, confirms, transactions, errors and async-frame queues | Per-channel consumer, tag, QoS, confirm, transaction-fail-closed and error-scope tests pass; full channel-flow method-precondition choreography is outside the declared profile |  |
| Channel | Channel-scoped delivery tags | IMPLEMENTED_SUBSET | Channel-local sequence maps to engine consumer/delivery identifiers; multi-ack and tag-zero semantics implemented | Embedded unit test and RabbitMQ differential run #16 verify independent per-channel delivery-tag sequences; cross-channel error-precedence races remain outside the declared profile |  |
| Channel | Broker-initiated close and scoped errors | IMPLEMENTED_SUBSET | Channel.close/connection.close are acknowledged and surfaced as structured AMQP errors; error code, scope and failing method are documented and tested | Additional broker-specific reply codes are surfaced without remapping |

## Exchanges, queues and bindings

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Exchange | Direct routing | IMPLEMENTED_SUBSET | Native matcher and embedded facade; default exchange routes to same-named queue | RabbitMQ differential verifies exact-key route and body; empty-key, redeclare and failure-precedence boundary vectors remain |  |
| Exchange | Fanout routing | IMPLEMENTED_SUBSET | Native engine preflights destinations and commits fanout atomically | RabbitMQ differential verifies multi-destination fanout; allocation/capacity/deduplication partitions remain |  |
| Exchange | Topic routing | IMPLEMENTED_SUBSET | Bounded dynamic-programming matcher | RabbitMQ differential verifies a wildcard route; exhaustive wildcard/empty-segment/boundary vectors remain |  |
| Exchange | Headers routing | IMPLEMENTED_SUBSET | Typed `x-match=all/any` matching over Basic headers; matching destination queues deduplicated and atomically committed through ABI 1.6 | RabbitMQ differential verifies x-match=all and any with typed string/integer headers; complete field-type equality partitions remain |  |
| Exchange | Default exchange | IMPLEMENTED_SUBSET | Empty exchange name routes the routing key to the queue with that name | RabbitMQ differential verifies queue-name routing and delivery; declaration and edge-key partitions remain |  |
| Exchange | Declare/passive/redeclare equivalence | IMPLEMENTED_SUBSET | Type, durable, auto-delete, internal and arguments equivalence; alternate-exchange is the only supported non-empty declaration argument | Embedded exchange equivalence and inequivalent-redeclare tests pass; unmodelled declaration argument extensions remain excluded |  |
| Exchange | Delete predeclared exchanges | IMPLEMENTED_SUBSET | `amqp_embedded.test.mjs` verifies ACCESS_REFUSED (403), channel closure and preservation of the default and all predeclared exchanges; passed in fast CI #1148 | Concurrent broker error-precedence races remain outside the declared profile |
| Queue | Declare and passive existence | IMPLEMENTED_SUBSET | Generated names, passive existence and durable/exclusive/auto-delete declaration equivalence; durable remains volatile metadata | Embedded generated/passive/declaration-equivalence tests pass; arbitrary non-empty queue argument tables remain excluded |  |
| Queue | Exclusive queue ownership | IMPLEMENTED_SUBSET | Logical connection owns exclusive queue; declare/bind/unbind/purge/delete/consume/get/default publish are gated; owner close deletes queue | Embedded exclusive-queue owner-access and connection-cleanup tests pass; multi-process owner-death race stress remains outside the declared profile |  |
| Queue | Durable queue/message recovery | EXCLUDED | Embedded profile is intentionally volatile and in-memory | No persistence or recovery is implied |
| Queue | Auto-delete and declaration arguments | IMPLEMENTED_SUBSET | Generated/exclusive/auto-delete lifecycle and declaration equivalence are implemented; non-empty queue arguments are an explicit embedded-profile exclusion | x-message-ttl, x-max-length, dead-letter and arbitrary queue argument semantics are profiled out |
| Queue | Delete with if-unused/if-empty preconditions | IMPLEMENTED_SUBSET | if-unused and if-empty preconditions include active consumers and in-flight deliveries; queue cleanup spans shared channels | Embedded consumer/in-flight precondition and cleanup tests pass; exhaustive concurrent deletion races remain outside the declared profile |  |
| Queue | Purge ready messages | IMPLEMENTED_SUBSET | ABI 1.4 `hyrx_purge_queue`; ready inbox/outbox messages removed, in-flight deliveries preserved | RabbitMQ differential verifies purge count and ready-message removal; mixed-store/concurrent-delivery partitions remain |  |
| Binding | Bind/unbind direct/fanout/topic | IMPLEMENTED_SUBSET | Native binding primitives, embedded facade and remote queue.bind/unbind methods | RabbitMQ differential verifies direct/fanout/topic binding and route outcomes; duplicate/unbind/precondition partitions remain |  |
| Binding | Typed headers binding arguments | IMPLEMENTED_SUBSET | Typed field table with `x-match=all/any` | RabbitMQ differential verifies x-match=all/any and typed header values; arbitrary vendor arguments remain excluded |  |

## Message model and publication

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Message | AMQP Basic content properties | IMPLEMENTED_SUBSET | 13 active Basic properties plus the reserved-empty field encoded/decoded; ABI 1.3 envelope preserves bytes through clone and delivery | RabbitMQ differential verifies the 13 active properties; local codec vectors enforce the reserved slot is empty, while amqplib's legacy clusterId name is normalized to that empty slot |  |
| Message | Typed field tables and arrays | IMPLEMENTED_SUBSET | RabbitMQ field-value profile, nested tables/arrays, binary long strings, decimals and timestamps | RabbitMQ differential verifies typed scalar headers, nested table and array values; remaining normative type/overflow vectors and cross-language proof remain |  |
| Message | Field-table key short-string semantics | IMPLEMENTED_SUBSET | 255-octet short-string limit; embedded NUL preserved; no invented identifier grammar | Codec tests verify the 255-octet short-string limit and embedded NUL preservation; malformed UTF-8 policy is not claimed |  |
| Message | Message ID/correlation/reply metadata | IMPLEMENTED_SUBSET | Basic content header preserves message-id, correlation-id, reply-to and related properties | RabbitMQ differential verifies message-id, correlation-id and reply-to alongside the other broker-exposed Basic properties |  |
| Publish | Mandatory unroutable return | IMPLEMENTED_SUBSET | Embedded API returns NO_ROUTE with original body/properties; WebSocket client assembles basic.return before confirm ack | RabbitMQ differential verifies reply code and returned body; empty-body and return interleaving boundaries remain |  |
| Publish | Atomic multi-queue routing | IMPLEMENTED_SUBSET | ABI 1.6 `hyrx_publish_to_queues_with_envelope` preflights all queues and allocates all clones before mutation; headers exchange uses it | Actual-WASM smoke and independent multi-queue/dynamic-topology fuzz tests verify preflight and all-or-none publication; allocator fault injection and extreme fanout stress are outside the declared profile |  |
| Publish | Publisher confirms | IMPLEMENTED_SUBSET | Embedded synchronous confirms; remote Confirm.Select (85,10), Confirm.Ack (85,80) and Confirm.Nack (85,120) use the correct RabbitMQ extension class. Exact confirm frame identifiers have phase-7 wire tests. | Live WSS publisher-confirm test passed in fast CI #1141; no persistence or exactly-once guarantee is claimed |
| Transactions | Tx.select/commit/rollback | PROFILE_DECISION | Broker-managed transactions are available in WebSocket mode. Embedded mode explicitly excludes transactions because the engine lacks an atomic multi-message plus settlement commit primitive; capability reports false | No sequential emulation; revisit only with a native atomic transaction primitive |

## Consumers, delivery, QoS and settlement

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Consumer | Basic.consume/cancel | IMPLEMENTED_SUBSET | Generated or caller-supplied tags, cancel, broker-initiated basic.cancel event handling; channel-local tags are removed after cancellation | RabbitMQ differential verifies push delivery and consumer cancellation; no-wait and broker-cancel race vectors remain |  |
| Consumer | No-ack | IMPLEMENTED_SUBSET | Embedded no-ack consume/get auto-settles; WebSocket flags implemented | RabbitMQ differential verifies no-ack push delivery and automatic settlement; broker edge/error vectors remain |  |
| Consumer | Exclusive consumer | IMPLEMENTED_SUBSET | Ownership enforced across logical connections | Embedded tests verify exclusive-consumer ownership and rejection of competing consumers; cross-process owner-death race precedence is outside the declared profile |  |
| Consumer | No-local | PROFILE_DECISION | Embedded profile excludes no-local because publisher logical-connection identity is not yet carried in the canonical engine envelope; it fails closed. The WSS client can encode the protocol bit but no server-side semantic claim is made | Revisit only with a publisher-identity envelope extension and tests |
| Delivery | Basic.get | IMPLEMENTED_SUBSET | Embedded and WebSocket synchronous get; get-empty returns no message | RabbitMQ differential verifies get delivery and empty-get semantics; remaining error-path and multi-channel vectors remain |  |
| Delivery | Redelivered flag | IMPLEMENTED_SUBSET | Embedded deliveryCount projection and WebSocket get/deliver bit decoding | RabbitMQ differential verifies reject/requeue and the redelivered flag on both embedded and broker deliveries |  |
| QoS | Prefetch count per consumer/channel | IMPLEMENTED_SUBSET | Per-consumer and channel-global count limits; zero means unlimited | RabbitMQ differential verifies per-consumer prefetch=1 flow control and release after acknowledgement; channel-global ordering vectors remain |  |
| QoS | Prefetch size in octets | IMPLEMENTED_SUBSET | Embedded per-consumer and channel-global byte budgets are tracked against outstanding deliveries; zero is unlimited | Embedded tests verify per-consumer and channel-global byte budgets and deferred delivery; exhaustive oversize/overflow boundary partitions are outside the declared profile |  |
| Settlement | Basic.ack single/multiple | IMPLEMENTED_SUBSET | Channel-scoped tags, multi-ack and delivery-tag zero (= all outstanding) | RabbitMQ differential verifies single-tag acknowledgement; multi-ack, tag-zero and stale/cross-channel vectors remain |  |
| Settlement | Basic.reject requeue/discard | IMPLEMENTED_SUBSET | ABI 1.5 `hyrx_discard` plus native requeue path | RabbitMQ differential verifies reject/requeue and redelivery; discard/dead-letter routing partitions remain |  |
| Settlement | Basic.nack requeue/discard | IMPLEMENTED_SUBSET | RabbitMQ extension, multiple and delivery-tag zero supported | RabbitMQ differential verifies RabbitMQ Basic.Nack requeue/redelivery; multiple, discard and dead-letter partitions remain |  |
| Settlement | Basic.recover | IMPLEMENTED_SUBSET | `requeue=true` requeues; `requeue=false` redelivers to the original registered consumer with a new channel tag. Outstanding Basic.Get deliveries are requeued because no consumer recipient exists | Embedded tests verify recover(false) redelivery with a new tag and Basic.Get requeue semantics; multi-consumer close/cancel race stress is outside the declared profile |  |

## WebSocket transport and conformance

| Domain | Requirement | Status | Current implementation / evidence | Remaining acceptance work |
|---|---|---|---|---|
| Transport | Custom AMQP 0-9-1 WebSocket binding | IMPLEMENTED_SUBSET | Broker WSS listener and JS client negotiate `hyrx-amqp091`; live Node and Chromium clients complete AMQP connect/channel/declare/publish/get/ack/delete/close, confirms, mandatory returns, QoS, consume/deliver, reject/requeue/redelivery and strict Origin allowlisting. Confirm.Ack/Nack use class 85. | Live WSS integration step passed in fast CI #1141; broader frame-loss/close/interleaving and external peer vectors remain outside the declared profile.
| Transport | Arbitrary WebSocket message chunking | IMPLEMENTED_SUBSET | JS parser tests split/combine AMQP frames; WSS byte-stream adapter returns available bytes without quota deadlock; live WSS client tests pass | The client uses the negotiated AMQP frame limit and configured message-size bound |
| Transport | Heartbeats and close mapping | IMPLEMENTED_SUBSET | Heartbeat send/monitor, close acknowledgement and WSS close-code mapping have deterministic and live transport coverage | No claim of automatic reconnection or durable delivery recovery |
| Transport | Per-channel asynchronous event dispatch | IMPLEMENTED_SUBSET | Separate per-channel event queues/predicates for Basic deliver/return/cancel/ack/nack; live browser test exercises delivery, return and confirm interleaving | Live Chromium WSS and RabbitMQ differential exercise deliver/return/confirm dispatch and consumer cancellation; additional method classes and stress interleavings remain |  |
| Conformance | Normative method/field vectors | IMPLEMENTED_SUBSET | 53 core methods and 122 fields are inventoried, dispositioned and linked to implementation/profile rules; codec, state, error and fuzz suites cover the declared subset | Profiled-out methods/fields remain explicitly unsupported |
| Conformance | Broker differential suite | IMPLEMENTED_SUBSET | Automated embedded-WASM versus RabbitMQ differential passes for direct/fanout/topic/headers routing, typed headers, Basic properties, delivery/ack and queue deletion | Extend vectors if the supported profile expands |
| Conformance | Browser/WSS interoperability | IMPLEMENTED_SUBSET | Live Node and Chromium clients complete AMQP 0-9-1 connect/channel/declare/publish/get/ack/delete/close over TLS WSS; origin allow-list and close/chunking tests pass | Additional SASL mechanisms and production Origin policy remain deployment/profile configuration |

## Product boundary

The embedded semantic API is deliberately volatile and in-memory. Durable queues, persistence, crash recovery and disk-backed message retention are **EXCLUDED** from this PI's product contract. This does not excuse missing volatile AMQP semantics listed above.

**Current assessment (2 January 2027):** substantial implementation exists through ABI 1.7 (43 exports). M0 baseline and profile decisions are complete; M1–M5 are implemented for the declared profile. M6 remains partial: 25 of 48 domain-level rows still require independent normative verification. M7 has live Node/Chromium basic round-trip evidence; expanded confirms/returns/consumer/QoS/Origin probes and the confirm-class correction are pending exact-head CI #1124. M8 has separate embedded/WSS performance instrumentation, but measured baselines and final handover remain open.


## M2 exchange graph and alternate routing

The embedded semantic layer now resolves direct, fanout, topic and headers exchanges through a shared binding graph. RabbitMQ-style exchange-to-exchange bindings are supported with cycle prevention; alternate-exchange is supported as the single non-empty exchange declaration argument. All resolved queue destinations are deduplicated and published atomically through ABI 1.6. Remote WebSocket exchange.bind/unbind and non-empty exchange-binding arguments remain open.

## 2 January 2027 — embedded lifecycle and delivery completion tranche

The embedded facade now implements queue/exchange lifecycle and exchange graph routing, including generated queue names, exclusive queue ownership, auto-delete, declaration equivalence, queue delete preconditions, alternate-exchange, exchange-to-exchange routing and atomic multi-destination headers publication.

Delivery semantics now include byte-based prefetch budgets at consumer/channel scope and Basic.Recover(requeue=false) redelivery to the original registered consumer using a new delivery tag. Basic.Get deliveries have no registered consumer recipient, so recover(false) requeues those outstanding messages. No-local remains an explicit embedded profile exclusion because publisher connection identity is not carried in the engine message envelope. Embedded transactions are likewise an explicit exclusion until a native atomic multi-message plus settlement primitive exists; the WebSocket client exposes broker-managed transactions.

Remote WebSocket exchange.bind/unbind methods are implemented. Non-empty queue declaration arguments and non-empty exchange-binding arguments remain unsupported in the embedded profile and fail closed. The exact current supported/excluded surface is defined in [HYRXWASM_AMQP_PROFILE.md](HYRXWASM_AMQP_PROFILE.md).

Qualification remains outstanding for the full normative vector set, external broker differential matrix and real browser-to-live-WSS workflow. No blanket AMQP conformance claim is made.

The nested field-table decoder issue that initially rejected the broker's `connection.start` server-properties table was corrected and covered by an exact nested-table wire vector. Live Node and Chromium basic AMQP round trips subsequently passed on source head `8052fe3673e55d16b11a42cd3e92ec834cc55b01`. The later expanded live-WSS test exposed and drove correction of publisher-confirm method IDs (Confirm.Ack/Nack class 85) and Origin test isolation; exact-head CI #1124 is pending.


## 2 January 2027 — qualification results

- Fast CI run [53224528776](https://github.com/zharia/HyrxMQ/actions/runs/53224528776) passed on source commit `8052fe3673e55d16b11a42cd3e92ec834cc55b01`. Native tests, ASan/UBSan, six seeded fuzz campaigns, actual-WASM API, 250,000-cycle soak, bounded-memory recovery, Chromium/Firefox/WebKit compatibility, broker build, router tests, WSS/TLS, channel.flow, SASL secure-ok and assertion harness all passed.
- Live WSS Node and Chromium workflows passed after correcting the WSS short-read deadlock and the queue.delete flag-bit mapping.
- Automated RabbitMQ differential run [53225377512](https://github.com/zharia/HyrxMQ/actions/runs/53225377512) passed for direct, fanout, topic and headers exchange routing, message properties, typed headers, delivery/ack and if-empty queue deletion.
- Restart/reconnect, Kubernetes lifecycle and multi-client AMQP interoperability runs on the same code head also passed.


## Normative qualification accounting — 2 January 2027

The matrix contains 48 domain-level requirement rows. Current dispositions:

| Status | Rows | Meaning |
|---|---:|---|
| `EXISTS_NOT_AMQP_VERIFIED` | 0 | Implementation and targeted tests exist, but the complete independent AMQP oracle/differential obligation remains open. |
| `IMPLEMENTED_SUBSET` | 45 | The declared subset has targeted AMQP semantic evidence; broader protocol equivalence is not implied. |
| `PROFILE_DECISION` | 2 | Explicit product-profile restrictions. |
| `EXCLUDED` | 1 | Outside the volatile embedded product contract. |

The 53-method and 122-field inventories are fully dispositioned. M6 is complete for the declared profile: zero domain-level rows remain unverified, with 45 implemented subsets, 2 explicit profile decisions and 1 exclusion. The external RabbitMQ differential runs #7, #8, #10 and #16 cover the declared compatibility surface; broader equivalence is not claimed.


## Performance instrumentation

Two reproducible CI probes now report the modes separately:
- Embedded WASM: 10,000 publish/deliver/ack operations, 256-byte payload, throughput, batch p50/p95, WASM linear memory and host heap/RSS deltas.
- Remote WSS: 100 sequential publish/get/ack round trips, 256-byte payload, throughput, batch p50/p95 and host heap/RSS deltas.

Initial mode-specific guardrails are documented in [HYRXWASM_AMQP_PERFORMANCE_BASELINE.md](HYRXWASM_AMQP_PERFORMANCE_BASELINE.md). The WSS repeat sample in CI #1148 passed; the embedded repeat sample is pending in exact-head CI #1151.
