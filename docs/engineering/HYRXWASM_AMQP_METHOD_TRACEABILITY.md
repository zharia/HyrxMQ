# AMQP 0-9-1 Method and Field Traceability

**Programme:** PI-HW-AMQP-001  
**Source:** RabbitMQ's machine-readable AMQP 0-9-1 definition, pinned to commit `b8e975a762b8677263ebbbba1e70654b5263af81`, file `xml/amqp0-9-1.xml` (Git blob `a5dcf5fca283231309a7263c472bd8afe160ce73`).  
**Scope:** Core AMQP 0-9-1 class/method definitions. This is an inventory, not a conformance claim. Field lists are extracted from the XML; field rules/assertions still require explicit implementation/test disposition.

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

The XML source is immutable by commit and Git blob SHA, but the repository still needs a reproducible SHA-256 artefact checksum and the original PDF checksum/licence record. The RabbitMQ errata mapping is maintained separately in `HYRXWASM_AMQP_SPEC_BASELINE.md`.
