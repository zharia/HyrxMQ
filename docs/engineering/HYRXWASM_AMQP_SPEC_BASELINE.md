# AMQP 0-9-1 Normative Source Baseline

**Programme:** PI-HW-AMQP-001  
**Protocol:** AMQP 0-9-1 (not AMQP 1.0)  
**Baseline selected:** original AMQP Working Group specification, version 0-9-1, dated 13 November 2008.

## Normative source

1. **Primary specification PDF:** [Advanced Message Queuing Protocol Specification, version 0-9-1, 13 November 2008](https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf). This is the original AMQP 0-9-1 specification and is published under the AMQP License. The PDF's version/date is the baseline identifier; it is not interchangeable with AMQP 0-9, 0-8 or AMQP 1.0.
2. **Machine-readable protocol definition:** [rabbitmq/amqp-0.9.1-spec](https://github.com/rabbitmq/amqp-0.9.1-spec), specifically the 0-9-1 XML under `xml/`. The project documents the XML as BSD-licensed. The exact XML file revision and SHA-256 must be recorded when the artefact is vendored or fetched into the repository; a moving `main` URL is not an immutable pin.
3. **Generated reference:** [AMQP 0-9-1 complete reference](https://www.rabbitmq.com/amqp-0-9-1-reference). Use this for navigation and method/field indexing, not as a substitute for the original normative PDF.
4. **Errata:** [RabbitMQ AMQP 0-9-1 errata](https://www.rabbitmq.com/amqp-0-9-1-errata). Record each applicable erratum against the original specification in the traceability matrix.
5. **Extension profile:** [RabbitMQ protocol extensions](https://www.rabbitmq.com/docs/extensions), [compatibility and conformance](https://www.rabbitmq.com/docs/specification), and [publisher confirms](https://www.rabbitmq.com/docs/confirms). These are implementation/extension references, not normative core AMQP 0-9-1 text.

## Interpretation rules

- The 2008 0-9-1 specification is the core normative target.
- RabbitMQ-specific extensions must be separate matrix rows and separately advertised. In particular, `basic.nack`, publisher confirms, connection.blocked/unblocked and other broker extensions must not be labelled core 0-9-1 methods.
- RabbitMQ behaviour is useful differential evidence but does not override the normative specification where a broker-specific implementation choice exists.
- Wire-level connection negotiation, frame parsing, heartbeat and SASL are transport/session obligations. They are not prerequisites for an in-process embedded operation. Observable semantic rules such as channel scope, method preconditions, delivery ownership and settlement remain applicable where the embedded API models them.
- Durability and persistence must be treated according to Hyrx's volatile product contract. Accepting an AMQP durability flag cannot create a persistence guarantee.

## Pinning status

The specification edition/date and source URLs are selected. The PDF and XML bytes have **not yet been vendored or hash-pinned** in this audit batch. M0 remains open until the XML revision and checksum, PDF checksum, licence notices and applicable errata set are committed as reproducible source artefacts. Do not call this an immutable artefact pin yet.
