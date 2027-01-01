# HyrxWASM AMQP Semantic Requirements Matrix

**Programme:** PI-HW-AMQP-001  
**Status:** Initial classification from M0 source audit; not a conformance declaration.  
**Normative authority:** pinned AMQP 0-9-1 specification edition and selected extension profile to be recorded in M0.  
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
| Connection | Logical connection/context ownership | MISSING | No context object in raw ABI or JS facade |
| Connection | Connection lifecycle and close cleanup | PARTIAL | Engine init/shutdown exist; AMQP connection failure semantics absent |
| Channel | Logical channels and independent state | MISSING | No channel abstraction |
| Channel | Channel-local delivery tags | MISSING | Current tags are engine delivery identifiers |
| Channel | Channel close/error isolation | MISSING | Structured AMQP failure scope absent |
| Exchange | Direct routing | EXISTS_NOT_AMQP_VERIFIED | C exchange matcher; verify empty keys, duplicate bindings and declaration rules |
| Exchange | Fanout routing | EXISTS_NOT_AMQP_VERIFIED | C exchange matcher; verify duplicate destination collapse and atomic failure |
| Exchange | Topic routing | EXISTS_NOT_AMQP_VERIFIED | Bounded DP matcher; verify AMQP word semantics and edge cases |
| Exchange | Headers routing | REUSE_CANDIDATE | Native Hyrx core supports headers; WASM matcher explicitly returns false |
| Exchange | Default exchange | PARTIAL | Direct publish-to-queue helper; no full predeclared exchange model |
| Exchange | Exchange declare equivalence/passive | MISSING | Current API rejects duplicates rather than equivalence-checking |
| Exchange | Internal/auto-delete/alternate exchange/arguments | MISSING | No declaration property model in WASM |
| Exchange | Exchange-to-exchange bindings | MISSING | Queue-only binding ABI |
| Queue | Declare/passive/equivalence | PARTIAL | Named queue creation exists; AMQP flags and equivalence absent |
| Queue | Generated queue names | MISSING | No server-generated queue-name contract |
| Queue | Exclusive ownership | MISSING | No connection ownership model |
| Queue | Auto-delete | MISSING | No lifecycle trigger semantics |
| Queue | Purge | MISSING | No purge operation in public ABI |
| Queue | Delete preconditions and counts | PARTIAL | Delete exists; AMQP flags and precondition rules absent |
| Binding | Bind/unbind | PARTIAL | Queue/key binding exists; arguments absent |
| Binding | Binding argument tables | MISSING | No typed binding-argument ABI |
| Message | Body and bounded payload | EXISTS_NOT_AMQP_VERIFIED | Payload operations exist; verify full lifecycle limits |
| Message | Content properties | MISSING | No WASM properties model |
| Message | Typed headers/field table | MISSING | WASM exposes bounded string pairs only |
| Message | Message ID/correlation/reply metadata | PARTIAL | Opaque caller ID only |
| Message | Expiration/priority/delivery mode/timestamp | MISSING | Not represented in WASM message model |
| Publish | Exchange/routing key | EXISTS_NOT_AMQP_VERIFIED | Existing publish path |
| Publish | Mandatory unroutable return | MISSING | Unroutable is an error status, not return-event semantics |
| Publish | Immediate flag | PROFILE_DECISION | Deprecated/unsupported behaviour to be explicitly specified |
| Publish | Atomic bounded routing | EXISTS_NOT_AMQP_VERIFIED | Existing fanout atomicity tests; extend to AMQP semantics |
| Consumer | Consume/cancel | PARTIAL | Consumer register/unregister; AMQP tags/options absent |
| Consumer | No-ack | MISSING | Settlement always explicit |
| Consumer | Exclusive/no-local | MISSING | No AMQP consumer option model |
| Consumer | Consumer tag and generated tag | MISSING | Numeric engine consumer IDs only |
| Delivery | Push delivery | EXISTS_NOT_AMQP_VERIFIED | Polling next-message API; no AMQP delivery envelope |
| Delivery | Basic.get | MISSING | No synchronous get operation |
| Delivery | Redelivered flag | PARTIAL | Delivery count exists; explicit AMQP redelivered flag not exposed |
| Delivery | Delivery tags scoped to channel | MISSING | No channel model |
| QoS | Prefetch count | PARTIAL | Per-consumer count exists |
| QoS | Prefetch size | MISSING | Not represented |
| QoS | Channel/global scope | MISSING | No channel state |
| QoS | Zero/unlimited semantics | PROFILE_DECISION | Current JS rejects zero |
| Settlement | Ack single | PARTIAL | Consumer-owned ACK exists; channel tag semantics absent |
| Settlement | Ack multiple | MISSING | No multiple flag |
| Settlement | Reject requeue/discard | PARTIAL | Reject/requeue primitive; AMQP requeue flag absent |
| Settlement | basic.nack | PROFILE_DECISION | RabbitMQ extension, not core 0-9-1 |
| Settlement | basic.recover | MISSING | No operation |
| Settlement | Close/cancel outstanding delivery rules | PARTIAL | Cancellation requeue exists; AMQP channel/connection semantics absent |
| Publisher confirms | Confirm.select/ack/nack/sequence | MISSING | No publisher confirm state |
| Transactions | Tx.select/commit/rollback | MISSING | No transaction state |
| Errors | Structured AMQP reply classes/codes | MISSING | Generic engine error enum only |
| Errors | Precondition failure and scope | MISSING | No channel/connection scope |
| Embedded API | Typed operation facade | PARTIAL | Ergonomic methods exist, not full semantic contract |
| Embedded API | Offline execution | EXISTS | No network dependency in engine path |
| Wire protocol | AMQP handshake/SASL/frame codec | NOT_APPLICABLE_EMBEDDED | Required only for remote WSS client/server |
| Wire protocol | WebSocket RFC 7395 transport | TRANSPORT_ONLY | Go benchmark client exists; no browser JS client |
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
