# AMQP 0-9-1 Normative Source Baseline

**Programme:** PI-HW-AMQP-001  
**Protocol:** AMQP 0-9-1 (not AMQP 1.0)  
**Baseline selected:** original AMQP Working Group specification, version 0-9-1, dated 13 November 2008.

## Normative source

1. **Primary specification PDF:** [Advanced Message Queuing Protocol Specification, version 0-9-1, 13 November 2008](https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf). This is the original AMQP 0-9-1 specification and is published under the AMQP License. The PDF's version/date is the baseline identifier; it is not interchangeable with AMQP 0-9, 0-8 or AMQP 1.0.
2. **Machine-readable protocol definition:** [rabbitmq/amqp-0.9.1-spec](https://github.com/rabbitmq/amqp-0.9.1-spec), specifically the 0-9-1 XML under `xml/`. The project documents the XML as BSD-licensed. The exact XML file revision, Git blob identity and SHA-256 are pinned below; a moving `main` URL is not used as the normative source identity.
3. **Generated reference:** [AMQP 0-9-1 complete reference](https://www.rabbitmq.com/amqp-0-9-1-reference). Use this for navigation and method/field indexing, not as a substitute for the original normative PDF.
4. **Errata:** [RabbitMQ AMQP 0-9-1 errata](https://www.rabbitmq.com/amqp-0-9-1-errata). The complete 30-item disposition is recorded in [HYRXWASM_AMQP_ERRATA_CROSSWALK.md](HYRXWASM_AMQP_ERRATA_CROSSWALK.md).
5. **Extension profile:** [RabbitMQ protocol extensions](https://www.rabbitmq.com/docs/extensions), [compatibility and conformance](https://www.rabbitmq.com/docs/specification), and [publisher confirms](https://www.rabbitmq.com/docs/confirms). These are implementation/extension references, not normative core AMQP 0-9-1 text.

## Interpretation rules

- The 2008 0-9-1 specification is the core normative target.
- RabbitMQ-specific extensions must be separate matrix rows and separately advertised. In particular, `basic.nack`, publisher confirms, connection.blocked/unblocked and other broker extensions must not be labelled core 0-9-1 methods.
- RabbitMQ behaviour is useful differential evidence but does not override the normative specification where a broker-specific implementation choice exists.
- Wire-level connection negotiation, frame parsing, heartbeat and SASL are transport/session obligations. They are not prerequisites for an in-process embedded operation. Observable semantic rules such as channel scope, method preconditions, delivery ownership and settlement remain applicable where the embedded API models them.
- Durability and persistence must be treated according to Hyrx's volatile product contract. Accepting an AMQP durability flag cannot create a persistence guarantee.

## Pinning status

The source artefacts are pinned to upstream repository commit b8e975a762b8677263ebbbba1e70654b5263af81. The XML and PDF Git blob identities, SHA-256 digests and byte lengths are recorded below. The files are not vendored into this repository; the immutable upstream commit plus independently recorded digests provide the reproducible source identity. Preserve the original AMQP and RabbitMQ source licence notices if the artefacts are later vendored.

## Field-value errata profile

The field-table codec targets the RabbitMQ interoperability interpretation of AMQP 0-9-1, not an unqualified reading of the original field-tag table. The [RabbitMQ AMQP 0-9-1 errata](https://www.rabbitmq.com/amqp-0-9-1-errata) explicitly documents the deployed Rabbit/Qpid tag mapping and its differences from the final 0-9-1 specification. The implementation follows that mapping:

| Semantic value | RabbitMQ wire tag | Encoding |
|---|---|---|
| Boolean | `t` | one octet |
| Signed 8-bit / unsigned 8-bit | `b` / `B` | one octet |
| Signed 16-bit / unsigned 16-bit | `s` / `u` | two octets |
| Signed 32-bit / unsigned 32-bit | `I` / `i` | four octets |
| Signed 64-bit | `l` | eight octets |
| Float32 / float64 | `f` / `d` | four / eight octets |
| Decimal | `D` | scale octet + signed 32-bit integer |
| String | `S` | uint32 length + UTF-8 octets |
| Byte array | `x` | uint32 length + raw octets |
| Array / timestamp / table / void | `A` / `T` / `F` / `V` | compound / uint64 / compound / zero octets |

The codec does not emit the incompatible final-spec alternatives `U` for signed 16-bit, `L` for signed 64-bit, or a field-value unsigned-64 tag. The timestamp remains an unsigned 64-bit POSIX timestamp. The RabbitMQ `x` byte-array tag is treated as part of the explicit interoperability profile. Field-table keys are short strings: the codec enforces the uint8 length limit of 255 octets and preserves embedded NUL octets; it imposes no narrower identifier grammar.

This is an explicit compatibility choice and must remain visible in future source pinning and differential tests. The baseline remains AMQP 0-9-1; this does not imply AMQP 1.0 compatibility.


## Immutable XML source pin

The machine-readable XML source is now pinned to:

- Repository commit: `b8e975a762b8677263ebbbba1e70654b5263af81`
- File: `xml/amqp0-9-1.xml`
- Git blob SHA-1: `a5dcf5fca283231309a7263c472bd8afe160ce73`
- Immutable URL: https://github.com/rabbitmq/amqp-0.9.1-spec/blob/b8e975a762b8677263ebbbba1e70654b5263af81/xml/amqp0-9-1.xml

The corresponding method/field inventory is in [HYRXWASM_AMQP_METHOD_TRACEABILITY.md](HYRXWASM_AMQP_METHOD_TRACEABILITY.md). The XML and PDF are pinned by immutable repository commit, Git blob identities and independently computed SHA-256 checksums; the artefacts are not vendored.

## Reproducible artefact checksums

Both primary source artefacts are now pinned to the same immutable upstream repository revision:

| Artefact | Immutable path | Git blob SHA-1 | SHA-256 | Byte length |
|---|---|---|---|---:|
| AMQP 0-9-1 XML | [xml/amqp0-9-1.xml](https://github.com/rabbitmq/amqp-0.9.1-spec/blob/b8e975a762b8677263ebbbba1e70654b5263af81/xml/amqp0-9-1.xml) | `a5dcf5fca283231309a7263c472bd8afe160ce73` | `09e7fd9c5483b4b8adc73385915745e862ba61b587f1942fff52cbe067877902` | 118,425 |
| Original AMQP 0-9-1 PDF | [pdf/amqp0-9-1.pdf](https://github.com/rabbitmq/amqp-0.9.1-spec/blob/b8e975a762b8677263ebbbba1e70654b5263af81/pdf/amqp0-9-1.pdf) | `0231664b3e6d7f4b9d43f0e5cf519191816cded4` | `fdb2b345980f201106ccd57135a725c0fc09cb774800f57c9c4a8bb27203f56e` | 398,839 |

The SHA-256 values were calculated over the exact decoded artefact bytes from the pinned commit. The XML carries the original AMQP copyright and licence notice; the PDF is the corresponding specification artefact from the same source revision. Preserve those notices with any vendored copy. The RabbitMQ-hosted official PDF link in the normative-source section remains the human-facing reference.


## Errata crosswalk

The 30 published RabbitMQ errata are mapped to the Hyrx profile in [HYRXWASM_AMQP_ERRATA_CROSSWALK.md](HYRXWASM_AMQP_ERRATA_CROSSWALK.md). The crosswalk distinguishes adopted interpretations from deliberately profiled or still-open behaviour. It is not conformance evidence: executable tests and broker differential qualification remain required.
