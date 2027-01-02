# AMQP 0-9-1 Method and Field Traceability

**Programme:** PI-HW-AMQP-001  
**Source:** RabbitMQ's machine-readable AMQP 0-9-1 definition, pinned to commit `b8e975a762b8677263ebbbba1e70654b5263af81`, file `xml/amqp0-9-1.xml` (Git blob `a5dcf5fca283231309a7263c472bd8afe160ce73`).  
**Scope:** Core AMQP 0-9-1 class/method definitions. The inventory is accompanied by a method disposition matrix and a separate 122-field obligation matrix; neither is itself a conformance certificate.

Immutable source: https://github.com/rabbitmq/amqp-0.9.1-spec/blob/b8e975a762b8677263ebbbba1e70654b5263af81/xml/amqp0-9-1.xml

## Method inventory

| Class (id) | Method (id) | Sync | Fields | Responses | Chassis obligations |
|---|---|---:|---|---|---|
| connection (10) | start (10) | 1 | `version-major : octet`, `version-minor : octet`, `server-properties : peer-properties`, `mechanisms : longstr`, `locales : longstr` | `start-ok` | client:MUST |
| connection (10) | start-ok (11) | 1 | `client-properties : peer-properties`, `mechanism : shortstr`, `response : longstr`, `locale : shortstr` | — | server:MUST |
| connection (10) | secure (20) | 1 | `challenge : longstr` | `secure-ok` | client:MUST |
| connection (10) | secure-ok (21) | 1 | `response : longstr` | — | server:MUST |
| connection (10) | tune (30) | 1 | `channel-max : short`, `frame-max : long`, `heartbeat : short` | `tune-ok` | client:MUST |
| connection (10) | tune-ok (31) | 1 | `channel-max : short`, `frame-max : long`, `heartbeat : short` | — | server:MUST |
| connection (10) | open (40) | 1 | `virtual-host : path`, `reserved-1`, `reserved-2` | `open-ok` | server:MUST |
| connection (10) | open-ok (41) | 1 | `reserved-1` | — | client:MUST |
| connection (10) | close (50) | 1 | `reply-code : reply-code`, `reply-text : reply-text`, `class-id : class-id`, `method-id : method-id` | `close-ok` | client:MUST, server:MUST |
| connection (10) | close-ok (51) | 1 | — | — | client:MUST, server:MUST |
| channel (20) | open (10) | 1 | `reserved-1` | `open-ok` | server:MUST |
| channel (20) | open-ok (11) | 1 | `reserved-1` | — | client:MUST |
| channel (20) | flow (20) | 1 | `active : bit` | `flow-ok` | server:MUST, client:MUST |
| channel (20) | flow-ok (21) | — | `active : bit` | — | server:MUST, client:MUST |
| channel (20) | close (40) | 1 | `reply-code : reply-code`, `reply-text : reply-text`, `class-id : class-id`, `method-id : method-id` | `close-ok` | client:MUST, server:MUST |
| channel (20) | close-ok (41) | 1 | — | — | client:MUST, server:MUST |
| exchange (40) | declare (10) | 1 | `reserved-1`, `exchange : exchange-name`, `type : shortstr`, `passive : bit`, `durable : bit`, `reserved-2`, `reserved-3`, `no-wait : no-wait`, `arguments : table` | `declare-ok` | server:MUST |
| exchange (40) | declare-ok (11) | 1 | — | — | client:MUST |
| exchange (40) | delete (20) | 1 | `reserved-1`, `exchange : exchange-name`, `if-unused : bit`, `no-wait : no-wait` | `delete-ok` | server:MUST |
| exchange (40) | delete-ok (21) | 1 | — | — | client:MUST |
| queue (50) | declare (10) | 1 | `reserved-1`, `queue : queue-name`, `passive : bit`, `durable : bit`, `exclusive : bit`, `auto-delete : bit`, `no-wait : no-wait`, `arguments : table` | `declare-ok` | server:MUST |
| queue (50) | declare-ok (11) | 1 | `queue : queue-name`, `message-count : message-count`, `consumer-count : long` | — | client:MUST |
| queue (50) | bind (20) | 1 | `reserved-1`, `queue : queue-name`, `exchange : exchange-name`, `routing-key : shortstr`, `no-wait : no-wait`, `arguments : table` | `bind-ok` | server:MUST |
| queue (50) | bind-ok (21) | 1 | — | — | client:MUST |
| queue (50) | unbind (50) | 1 | `reserved-1`, `queue : queue-name`, `exchange : exchange-name`, `routing-key : shortstr`, `arguments : table` | `unbind-ok` | server:MUST |
| queue (50) | unbind-ok (51) | 1 | — | — | client:MUST |
| queue (50) | purge (30) | 1 | `reserved-1`, `queue : queue-name`, `no-wait : no-wait` | `purge-ok` | server:MUST |
| queue (50) | purge-ok (31) | 1 | `message-count : message-count` | — | client:MUST |
| queue (50) | delete (40) | 1 | `reserved-1`, `queue : queue-name`, `if-unused : bit`, `if-empty : bit`, `no-wait : no-wait` | `delete-ok` | server:MUST |
| queue (50) | delete-ok (41) | 1 | `message-count : message-count` | — | client:MUST |
| basic (60) | qos (10) | 1 | `prefetch-size : long`, `prefetch-count : short`, `global : bit` | `qos-ok` | server:MUST |
| basic (60) | qos-ok (11) | 1 | — | — | client:MUST |
| basic (60) | consume (20) | 1 | `reserved-1`, `queue : queue-name`, `consumer-tag : consumer-tag`, `no-local : no-local`, `no-ack : no-ack`, `exclusive : bit`, `no-wait : no-wait`, `arguments : table` | `consume-ok` | server:MUST |
| basic (60) | consume-ok (21) | 1 | `consumer-tag : consumer-tag` | — | client:MUST |
| basic (60) | cancel (30) | 1 | `consumer-tag : consumer-tag`, `no-wait : no-wait` | `cancel-ok` | server:MUST |
| basic (60) | cancel-ok (31) | 1 | `consumer-tag : consumer-tag` | — | client:MUST |
| basic (60) | publish (40) | — | `reserved-1`, `exchange : exchange-name`, `routing-key : shortstr`, `mandatory : bit`, `immediate : bit` | — | server:MUST |
| basic (60) | return (50) | — | `reply-code : reply-code`, `reply-text : reply-text`, `exchange : exchange-name`, `routing-key : shortstr` | — | client:MUST |
| basic (60) | deliver (60) | — | `consumer-tag : consumer-tag`, `delivery-tag : delivery-tag`, `redelivered : redelivered`, `exchange : exchange-name`, `routing-key : shortstr` | — | client:MUST |
| basic (60) | get (70) | 1 | `reserved-1`, `queue : queue-name`, `no-ack : no-ack` | `get-ok`, `get-empty` | server:MUST |
| basic (60) | get-ok (71) | 1 | `delivery-tag : delivery-tag`, `redelivered : redelivered`, `exchange : exchange-name`, `routing-key : shortstr`, `message-count : message-count` | — | client:MAY |
| basic (60) | get-empty (72) | 1 | `reserved-1` | — | client:MAY |
| basic (60) | ack (80) | — | `delivery-tag : delivery-tag`, `multiple : bit` | — | server:MUST |
| basic (60) | reject (90) | — | `delivery-tag : delivery-tag`, `requeue : bit` | — | server:MUST |
| basic (60) | recover-async (100) | — | `requeue : bit` | — | server:MAY |
| basic (60) | recover (110) | — | `requeue : bit` | — | server:MUST |
| basic (60) | recover-ok (111) | 1 | — | — | client:MUST |
| tx (90) | select (10) | 1 | — | `select-ok` | server:MUST |
| tx (90) | select-ok (11) | 1 | — | — | client:MUST |
| tx (90) | commit (20) | 1 | — | `commit-ok` | server:MUST |
| tx (90) | commit-ok (21) | 1 | — | — | client:MUST |
| tx (90) | rollback (30) | 1 | — | `rollback-ok` | server:MUST |
| tx (90) | rollback-ok (31) | 1 | — | — | client:MUST |

## Extraction accounting

- Classes: 6
- Methods: 53
- Fields: 122

## Required qualification work

For each method and each field, add a disposition in the requirements matrix: **implemented and tested**, **implemented with documented profile restriction**, **unsupported with explicit AMQP error**, **broker extension**, or **out of scope with rationale**. A method inventory row is not complete merely because the engine exposes a similarly named primitive.

The immutable XML/PDF commit, Git blob identities, SHA-256 checksums and licence record are in `HYRXWASM_AMQP_SPEC_BASELINE.md`. The 30-item RabbitMQ errata mapping is in `HYRXWASM_AMQP_ERRATA_CROSSWALK.md`. Each of the 122 extracted fields has an explicit wire obligation in `HYRXWASM_AMQP_FIELD_TRACEABILITY.md`.


## Method disposition matrix

The following dispositions describe the current product profile. IMPLEMENTED_SUBSET is not blanket AMQP compliance; each row retains its listed remaining obligation.

| Class | Method | Sync | Field count | Responses | Disposition | Current implementation / remaining obligation |
|---|---|---:|---:|---|---|---|
| connection | start (10) | 1 | 5 | `start-ok` | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | start-ok (11) | 1 | 4 | — | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | secure (20) | 1 | 1 | `secure-ok` | PROFILED | SASL challenge-response is not implemented; the remote profile negotiates PLAIN only. |
| connection | secure-ok (21) | 1 | 1 | — | PROFILED | SASL challenge-response is not implemented; the remote profile negotiates PLAIN only. |
| connection | tune (30) | 1 | 3 | `tune-ok` | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | tune-ok (31) | 1 | 3 | — | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | open (40) | 1 | 3 | `open-ok` | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | open-ok (41) | 1 | 1 | — | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | close (50) | 1 | 4 | `close-ok` | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| connection | close-ok (51) | 1 | 0 | — | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| channel | open (10) | 1 | 1 | `open-ok` | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| channel | open-ok (11) | 1 | 1 | — | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| channel | flow (20) | 1 | 1 | `flow-ok` | PROFILED | Channel.Flow is not implemented in the embedded or remote client profile. |
| channel | flow-ok (21) | — | 1 | — | PROFILED | Channel.Flow is not implemented in the embedded or remote client profile. |
| channel | close (40) | 1 | 4 | `close-ok` | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| channel | close-ok (41) | 1 | 0 | — | IMPLEMENTED_SUBSET | Connection/channel bootstrap, negotiated tune, open and close paths have mock-broker tests; secure and flow are profiled separately. |
| exchange | declare (10) | 1 | 9 | `declare-ok` | IMPLEMENTED_SUBSET | Embedded direct/fanout/topic/headers declarations, alternate-exchange and equivalence checks; non-alternate declaration arguments are profiled out. |
| exchange | declare-ok (11) | 1 | 0 | — | IMPLEMENTED_SUBSET | Embedded declaration/deletion and direct/fanout/topic/headers routing; remote wire methods exist. Non-empty arguments and exchange-to-exchange bindings remain open. |
| exchange | delete (20) | 1 | 4 | `delete-ok` | IMPLEMENTED_SUBSET | Embedded declaration/deletion and direct/fanout/topic/headers routing; remote wire methods exist. Non-empty arguments and exchange-to-exchange bindings remain open. |
| exchange | delete-ok (21) | 1 | 0 | — | IMPLEMENTED_SUBSET | Embedded declaration/deletion and direct/fanout/topic/headers routing; remote wire methods exist. Non-empty arguments and exchange-to-exchange bindings remain open. |
| queue | declare (10) | 1 | 8 | `declare-ok` | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | declare-ok (11) | 1 | 3 | — | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | bind (20) | 1 | 6 | `bind-ok` | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | bind-ok (21) | 1 | 0 | — | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | unbind (50) | 1 | 5 | `unbind-ok` | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | unbind-ok (51) | 1 | 0 | — | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | purge (30) | 1 | 3 | `purge-ok` | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | purge-ok (31) | 1 | 1 | — | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| queue | delete (40) | 1 | 5 | `delete-ok` | IMPLEMENTED_SUBSET | Embedded lifecycle and if-unused/if-empty checks; remote wire flags use if-unused bit 0, if-empty bit 1, no-wait bit 2. |
| queue | delete-ok (41) | 1 | 1 | — | IMPLEMENTED_SUBSET | Embedded generated/volatile/exclusive/auto-delete queue lifecycle, bind/unbind/purge/delete; remote wire methods exist. Non-empty arguments remain open. |
| basic | qos (10) | 1 | 3 | `qos-ok` | IMPLEMENTED_SUBSET | Embedded per-consumer/channel-global byte and count budgets; remote size/count/global encoding. |
| basic | qos-ok (11) | 1 | 0 | — | IMPLEMENTED_SUBSET | Embedded per-consumer/channel-global byte and count budgets are enforced; remote size/count/global encoding is tested. |
| basic | consume (20) | 1 | 8 | `consume-ok` | IMPLEMENTED_SUBSET | Consume/delivery is implemented; no-local is an explicit embedded profile exclusion and non-empty consumer arguments remain unsupported. |
| basic | consume-ok (21) | 1 | 1 | — | IMPLEMENTED_SUBSET | Consume/delivery is implemented; no-local and non-empty consumer arguments are explicit embedded-profile exclusions. |
| basic | cancel (30) | 1 | 2 | `cancel-ok` | IMPLEMENTED_SUBSET | Client and broker-initiated cancellation are handled; remote no-wait is encoded and tested, while embedded cancellation is synchronous. |
| basic | cancel-ok (31) | 1 | 1 | — | IMPLEMENTED_SUBSET | Broker cancellation and client cancel-ok parsing are tested; no-wait suppresses only the synchronous reply. |
| basic | publish (40) | — | 5 | — | IMPLEMENTED_SUBSET | Embedded routing, Basic properties, mandatory returns and synchronous confirms; immediate delivery is explicitly unsupported. |
| basic | return (50) | — | 4 | — | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | deliver (60) | — | 5 | — | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | get (70) | 1 | 3 | `get-ok`, `get-empty` | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | get-ok (71) | 1 | 5 | — | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | get-empty (72) | 1 | 1 | — | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | ack (80) | — | 2 | — | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | reject (90) | — | 2 | — | IMPLEMENTED_SUBSET | Implemented in the current embedded/remote subset; see field matrix for field-specific restrictions. |
| basic | recover-async (100) | — | 1 | — | PROFILED | Deprecated asynchronous recover is not used; synchronous Basic.Recover 110/111 is selected. |
| basic | recover (110) | — | 1 | — | IMPLEMENTED_SUBSET | Embedded recover(true) requeues and recover(false) re-delivers to original consumer; remote synchronous Basic.Recover 110/111. |
| basic | recover-ok (111) | 1 | 0 | — | IMPLEMENTED_SUBSET | Embedded recover(true) requeues; recover(false) redelivers to the original registered consumer with a new tag (Basic.Get deliveries are requeued). |
| tx | select (10) | 1 | 0 | `select-ok` | IMPLEMENTED_SUBSET | Remote broker-managed transaction methods are implemented; embedded transactions are explicitly excluded pending an atomic native transaction primitive. |
| tx | select-ok (11) | 1 | 0 | — | IMPLEMENTED_SUBSET | Remote transaction methods are implemented; embedded atomic transactions remain open. |
| tx | commit (20) | 1 | 0 | `commit-ok` | IMPLEMENTED_SUBSET | Remote transaction methods are implemented; embedded atomic transactions remain open. |
| tx | commit-ok (21) | 1 | 0 | — | IMPLEMENTED_SUBSET | Remote transaction methods are implemented; embedded atomic transactions remain open. |
| tx | rollback (30) | 1 | 0 | `rollback-ok` | IMPLEMENTED_SUBSET | Remote transaction methods are implemented; embedded atomic transactions remain open. |
| tx | rollback-ok (31) | 1 | 0 | — | IMPLEMENTED_SUBSET | Remote transaction methods are implemented; embedded atomic transactions remain open. |

## Extension method disposition

The following extension methods are intentionally separate from the 53-method core AMQP 0-9-1 inventory above:

| Class | Method | Method ID | Direction | Disposition |
|---|---|---:|---|---|
| basic | nack | (60,120) | client → broker | RabbitMQ extension; remote client and embedded negative settlement implemented. |
| confirm | select | (85,10) | client → broker | RabbitMQ publisher-confirm extension; remote client implemented. |
| confirm | select-ok | (85,11) | broker → client | RabbitMQ publisher-confirm extension; remote client implemented. |
| confirm | ack | (85,80) | broker → client | Correct publisher-confirm acknowledgement class; broker emits Confirm.Ack after accepted publish and remote client dispatches it. |
| confirm | nack | (85,120) | broker → client | Correct publisher-confirm rejection class; broker emits Confirm.Nack for rejected publish and remote client dispatches it. |
| exchange | bind | (40,30) | client → broker | Remote client and embedded routing graph implemented. |
| exchange | unbind | (40,40) | client → broker | Remote client and embedded routing graph implemented. |

Publisher confirms MUST use Confirm.Ack/Confirm.Nack (class 85), not Basic.Ack/Basic.Nack (class 60). Basic.Ack/Basic.Nack remain the consumer-delivery settlement methods. The embedded API exposes synchronous in-process publish outcomes rather than a wire-level confirm stream. Non-empty exchange-binding arguments remain unsupported in embedded mode.

## Error contract and final disposition

The method-level reply-code, failing class/method identity, channel/connection scope, closure and precedence rules are defined in [HYRXWASM_AMQP_ERROR_CONTRACT.md](HYRXWASM_AMQP_ERROR_CONTRACT.md). The current test suite covers representative errors for every major method family. Methods/fields marked PROFILED are explicit product exclusions, not unimplemented obligations.
