# HyrxWASM changelog

## 0.2.0 — PI-HW-AMQP-001

- Added an embedded-first AMQP 0-9-1 semantic API over the in-memory Hyrx engine.
- Added direct, fanout, topic and headers routing, exchange-to-exchange bindings, alternate-exchange fallback, generated queues, declaration equivalence, exclusive ownership and auto-delete lifecycle.
- Added Basic content-property and RabbitMQ-compatible typed field-table/array codecs.
- Added consumer delivery, byte/count QoS, acknowledgements, reject/nack, recovery, mandatory returns and embedded synchronous confirms.
- Added the AMQP 0-9-1 WebSocket byte-stream transport and browser-capable client, including PLAIN SASL, connection/channel negotiation, topology, publish/get/consume/settlement, publisher confirms and broker-managed transactions.
- Added live Node and Chromium WSS integration and automated RabbitMQ differential qualification.
- Documented profile exclusions: embedded durability/persistence, embedded transactions, no-local, arbitrary queue/consumer arguments and non-alternate exchange declaration arguments are not claimed.

This release is prepared in source; it has not been published to npm. See the PI handover and support matrix for qualification scope.
