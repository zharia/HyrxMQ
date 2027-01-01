# HyrxWASM AMQP Semantic Requirements Matrix

**Programme:** PI-HW-AMQP-001  
**Status:** Updated after ABI 1.4 implementation tranche; not a conformance declaration.  
**Normative authority:** pinned AMQP 0-9-1 source revision and explicit RabbitMQ interoperability profile recorded in HYRXWASM_AMQP_SPEC_BASELINE.md.  
**Implementation boundary:** embedded JavaScript/WASM semantic API; wire-only obligations are separately classified.

Status vocabulary:
- `EXISTS_NOT_AMQP_VERIFIED`: a related engine primitive exists, but normative semantic equivalence is not demonstrated.
- `PARTIAL`: only a subset of the required semantic behaviour exists.
- `MISSING`: no embedded implementation path found in inspected sources.
- `REUSE_CANDIDATE`: native Hyrx/broker implementation exists but is not exposed/qualified in WASM.
- `TRANSPORT_ONLY`: obligation belongs to remote wire transport, not embedded mode.
- `PROFILE_DECISION`: behaviour must be selected/documented before implementation.
- `NOT_APPLICABLE_EMBEDDED`: wire mechanism is not required for an in-process call, while its observable semantics may still apply.

| Domain | Requirement | Initial status | Evidence / work required |
|---|---|---|---|
| Connection | Logical connection/context ownership | EXISTS_NOT_AMQP_VERIFIED | AMQPEmbeddedConnection owns channels, exchange/binding state and lifecycle; broker equivalence still requires qualification |
| Connection | Connection lifecycle and close cleanup | PARTIAL | Engine init/shutdown exist; AMQP connection failure semantics absent |
| Channel | Logical channels and independent state | EXISTS_NOT_AMQP_VERIFIED | AMQPEmbeddedChannel isolates state, consumers, delivery tags, QoS, confirms and errors |
| Channel | Channel-local delivery tags | EXISTS_NOT_AMQP_VERIFIED | Channel sequence maps to consumer-owned engine tags; multi-ack spans channel deliveries |
| Channel | Channel close/error isolation | PARTIAL | Channel-scoped AMQPError and cleanup exist; full connection/channel exception choreography remains incomplete |
| Exchange | Direct routing | EXISTS_NOT_AMQP_VERIFIED | Embedded facade and C matcher; direct queue/default exchange and routing tests exist |
| Exchange | Fanout routing | EXISTS_NOT_AMQP_VERIFIED | Native engine preflights fanout capacity/allocations and commits all destinations atomically |
| Exchange | Topic routing | EXISTS_NOT_AMQP_VERIFIED | Bounded dynamic-programming matcher; normative edge-case qualification remains |
| Exchange | Headers routing | EXISTS_NOT_AMQP_VERIFIED | Embedded JS routes typed Basic headers against x-match=all/any binding tables; per-queue deduplication tested |
| Exchange | Default exchange | EXISTS_NOT_AMQP_VERIFIED | Empty-name default exchange routes routing key to same-named queue |
| Exchange | Exchange declare equivalence/passive | PARTIAL | Passive existence/type and redeclaration type equivalence supported; all declaration flags/arguments remain outside profile |
| Exchange | Internal/auto-delete/alternate exchange/arguments | PARTIAL | Internal publish restriction and auto-delete-on-last-unbind are implemented; alternate exchange and non-empty declaration arguments remain unsupported |
| Exchange | Exchange-to-exchange bindings | MISSING | Queue-only native binding ABI; remains outside the current implementation tranche |
| Queue | Declare/passive/equivalence | EXISTS_NOT_AMQP_VERIFIED | Generated names, passive checks and equivalence over durable/exclusive/auto-delete/arguments are implemented; non-empty queue arguments remain unsupported; durable is volatile metadata only |
| Queue | Generated queue names | EXISTS_NOT_AMQP_VERIFIED | Stable unique in-process names are generated for empty queue names and returned to the caller |
| Queue | Exclusive ownership | EXISTS_NOT_AMQP_VERIFIED | Exclusive queues are owned by the logical connection and access checks cover declare/bind/unbind/purge/delete/consume/get/default-exchange publish |
| Queue | Auto-delete | EXISTS_NOT_AMQP_VERIFIED | Auto-delete queues are removed after the last consumer leaves, but not before a consumer has existed; exclusive queues are removed when their owner connection closes |
| Queue | Purge | EXISTS_NOT_AMQP_VERIFIED | ABI 1.4 queue.purge removes ready inbox/outbox messages and preserves in-flight deliveries |
| Queue | Delete preconditions and counts | EXISTS_NOT_AMQP_VERIFIED | if-unused and if-empty preconditions include active consumers and in-flight deliveries; delete returns ready-message count and cleans shared channel state |
| Binding | Bind/unbind | EXISTS_NOT_AMQP_VERIFIED | Direct/fanout/topic use native binding API; headers bindings support typed argument tables and unbind |
| Binding | Binding argument tables | PARTIAL | Embedded headers exchange supports typed x-match arguments; arbitrary binding argument semantics remain unimplemented |
| Message | Body and bounded payload | EXISTS_NOT_AMQP_VERIFIED | Payload operations exist; verify full lifecycle limits |
| Message | Content properties | EXISTS_NOT_AMQP_VERIFIED | ABI 1.3 preserves encoded AMQP Basic content headers through message cloning/delivery; all 14 Basic properties decode |
| Message | Typed headers/field table | EXISTS_NOT_AMQP_VERIFIED | JS field-table codec supports RabbitMQ field-value profile, nested tables/arrays and binary long strings; native routing consumes typed headers |
| Message | Message ID/correlation/reply metadata | EXISTS_NOT_AMQP_VERIFIED | Basic content header carries message-id, correlation-id, reply-to and other Basic properties; opaque legacy ID remains separate |
| Message | Expiration/priority/delivery mode/timestamp | MISSING | Not represented in WASM message model |
| Publish | Exchange/routing key | EXISTS_NOT_AMQP_VERIFIED | Existing publish path |
| Publish | Mandatory unroutable return | EXISTS_NOT_AMQP_VERIFIED | Embedded and WebSocket mandatory publishes return NO_ROUTE with original body/properties; WebSocket return-before-confirm ordering is tested |
| Publish | Immediate flag | PROFILE_DECISION | Deprecated/unsupported behaviour to be explicitly specified |
| Publish | Atomic bounded routing | EXISTS_NOT_AMQP_VERIFIED | Existing fanout atomicity tests; extend to AMQP semantics |
| Consumer | Consume/cancel | EXISTS_NOT_AMQP_VERIFIED | Generated tags, cancel, no-ack and exclusive-consumer checks; no-local/arguments remain unsupported |
| Consumer | No-ack | EXISTS_NOT_AMQP_VERIFIED | Embedded facade auto-settles no-ack consume/get deliveries and rejects later settlement attempts |
| Consumer | Exclusive/no-local | PARTIAL | Exclusive consumer ownership is enforced across logical connections; no-local remains unsupported |
| Consumer | Consumer tag and generated tag | EXISTS_NOT_AMQP_VERIFIED | Stable generated channel-scoped consumer tags wrap numeric engine consumer IDs |
| Delivery | Push delivery | EXISTS_NOT_AMQP_VERIFIED | Polling next-message API; no AMQP delivery envelope |
| Delivery | Basic.get | EXISTS_NOT_AMQP_VERIFIED | Synchronous embedded basic.get with no-ack or channel-scoped settlement and temporary-consumer cleanup |
| Delivery | Redelivered flag | EXISTS_NOT_AMQP_VERIFIED | Embedded get/consume project deliveryCount > 1; WebSocket client decodes Basic.get/basic.deliver redelivered bits |
| Delivery | Delivery tags scoped to channel | EXISTS_NOT_AMQP_VERIFIED | Channel-local sequence maps to engine consumer/delivery identifiers |
| QoS | Prefetch count | EXISTS_NOT_AMQP_VERIFIED | Per-consumer and channel-global prefetch-count limits enforced by embedded facade |
| QoS | Prefetch size | MISSING | Not represented |
| QoS | Channel/global scope | PARTIAL | Per-consumer default and channel-global count supported; exact AMQP global flag interoperability pending |
| QoS | Zero/unlimited semantics | EXISTS_NOT_AMQP_VERIFIED | Prefetch count zero means unlimited in embedded facade |
| Settlement | Ack single | PARTIAL | Consumer-owned ACK exists; channel tag semantics absent |
| Settlement | Ack multiple | EXISTS_NOT_AMQP_VERIFIED | Multi-ack iterates all outstanding channel tags up to the requested tag |
| Settlement | Reject requeue/discard | EXISTS_NOT_AMQP_VERIFIED | Requeue and discard (requeue=false) are supported; dead-letter exchange routing remains absent |
| Settlement | basic.nack | EXISTS_NOT_AMQP_VERIFIED | RabbitMQ extension implemented for requeue=true/false, including multiple; dead-letter exchange routing absent |
| Settlement | basic.recover | PARTIAL | Requeue=true requeues outstanding channel deliveries; requeue=false original-recipient redelivery remains unsupported and is rejected explicitly |
| Settlement | Close/cancel outstanding delivery rules | PARTIAL | Cancellation requeue exists; AMQP channel/connection semantics absent |
| Publisher confirms | Confirm.select/ack/nack/sequence | PARTIAL | Embedded confirms acknowledge synchronous publish; WebSocket client implements confirm.select and individual/cumulative ack/nack sequences |
| Transactions | Tx.select/commit/rollback | PARTIAL | WebSocket client implements tx.select/commit/rollback; embedded atomic multi-operation transactions remain missing |
| Errors | Structured AMQP reply classes/codes | PARTIAL | Embedded API emits AMQPError with reply code/class/method/scope; exhaustive method precondition/error mapping remains |
| Errors | Precondition failure and scope | MISSING | No channel/connection scope |
| Embedded API | Typed operation facade | PARTIAL | Ergonomic methods exist, not full semantic contract |
| Embedded API | Offline execution | EXISTS | No network dependency in engine path |
| Wire protocol | AMQP handshake/SASL/frame codec | TRANSPORT_ONLY | JS client implements protocol header, SASL PLAIN, tune/open/channel-open, frame parser and negotiated heartbeat |
| Wire protocol | WebSocket custom Hyrx AMQP 0-9-1 WebSocket binding transport | EXISTS_NOT_AMQP_VERIFIED | JS WSS transport/frame stream and AMQP connection/channel client exist; per-channel asynchronous event queues and interleaving tests are implemented; live broker/browser qualification remains |
| Wire protocol | Browser WSS authentication/TLS/origin | TRANSPORT_ONLY | Implement and qualify in M7 |
| Qualification | Normative conformance oracles | MISSING | Existing models are engine-contract models |
| Qualification | Native/WASM/browser regression | EXISTS_NOT_AMQP_VERIFIED | Existing test infrastructure; extend per requirement |
| Qualification | Broker differential suite | MISSING | Build targeted parity harness |
| Durability | Durable storage/recovery | PROFILE_DECISION | Explicitly excluded; durability flags must not imply persistence |


## Normative method inventory

The full class/method/field inventory extracted from the pinned AMQP 0-9-1 XML revision is maintained in [HYRXWASM_AMQP_METHOD_TRACEABILITY.md](HYRXWASM_AMQP_METHOD_TRACEABILITY.md). The inventory contains 6 classes, 53 methods and 122 declared method fields. It is a traceability index, not evidence of implementation or conformance; each row still requires an explicit profile disposition and executable test evidence.


## ABI 1.3 message-property integration

The canonical field-table model and Basic content-header codec are now connected to the WASM message lifecycle. The message stores opaque encoded Basic content-header bytes; queue/fanout clones copy them; the JavaScript facade reads them back and decodes all 14 Basic properties, including typed nested headers. The legacy string metadata header API remains for compatibility.

This closes the prior gap where the field-table codec existed only as a standalone JavaScript utility. It does not yet expose typed field tables as queue/exchange/binding declaration arguments, nor does it implement headers-exchange routing. Those remain separate M2 acceptance items.


## M2 queue purge implementation

AMQP queue.purge is now available through the embedded facade and ABI 1.4. It removes ready messages from the queue's inbox/outbox while preserving in-flight deliveries. Queue/exchange declarations, routing, typed headers bindings, queue purge and deletion are now represented in the embedded API; durable recovery and unimplemented declaration flags remain excluded or incomplete.


## ABI 1.4 and semantic tranche status

The table above is the current disposition, superseding the initial M0 classification. Implemented subsets remain marked EXISTS_NOT_AMQP_VERIFIED or PARTIAL until normative vectors, method/field obligations and broker differential evidence pass. The 40-export ABI matrix records the C surface; this matrix records the semantic facade, including JS-only routing/settlement behaviour.

Outstanding embedded scope includes durable/exclusive queue lifecycle, generated queue names, queue/exchange declaration arguments, no-local consumers, byte-based QoS, reject-without-requeue/dead-lettering, embedded transactions, complete channel/connection error choreography and full method equivalence. Remote WebSocket scope additionally lacks additional SASL mechanisms and live broker/browser qualification and live browser/broker qualification.


## ABI 1.5 — discard settlement integration

The WASM engine now distinguishes requeue from discard for an in-flight delivery. The additive `hyrx_discard` export destroys the message, releases consumer prefetch accounting and increments rejected statistics without returning the message to the ready queue. The embedded Basic.Reject and RabbitMQ Basic.Nack operations select requeue or discard from their `requeue` flag. This closes the prior reject-without-requeue gap for the no-dead-letter profile. Basic.Recover(requeue=false), dead-letter routing and byte-based QoS remain open.


## ABI 1.5 settlement qualification

The raw ABI now includes hyrx_discard, enabling the embedded facade to implement basic.reject and basic.nack with requeue=false. The engine removes the in-flight message and releases outstanding/prefetch accounting. Actual-WASM smoke verifies discard and repeated settlement. Export inventory: 41.


## M2 queue/exchange lifecycle tranche — 2 January 2027

The embedded facade now shares lifecycle metadata across logical connections that use the same engine. It supports generated queue names, durable flags as volatile metadata, queue declaration equivalence, exclusive queue ownership, auto-delete queues after their first consumer has left, and exclusive-queue deletion when the owning connection closes. Exclusive access is checked for declare, bind, unbind, purge, delete, consume, get and default-exchange publish.

Queue.delete now enforces if-unused and if-empty preconditions, including in-flight deliveries, returns a message-count result and cleans consumer/binding state across all channels sharing the engine. Exchange declarations compare type/durable/auto-delete/internal/arguments, internal exchanges reject direct client publish, if-unused deletion is enforced, and auto-delete exchanges are removed after their final binding is removed. Non-empty queue/exchange argument tables, alternate exchanges and exchange-to-exchange bindings remain open.
