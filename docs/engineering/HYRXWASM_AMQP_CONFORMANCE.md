# HyrxWASM AMQP Semantic Conformance — Current Assessment

**Assessment date:** 2 January 2027  
**Programme:** [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md)  
**Normative protocol:** AMQP 0-9-1 (13 November 2008) plus explicitly identified RabbitMQ interoperability extensions  
**Execution modes:** embedded in-process semantic API; custom AMQP 0-9-1 over WSS client  
**Raw ABI:** 1.6, 42 exports

## 1. Conformance position

HyrxWASM is an embedded AMQP-semantic implementation and a remote AMQP 0-9-1 WebSocket client. Embedded mode does not require TCP or a broker process. Remote mode carries the AMQP 0-9-1 byte stream over the custom `hyrx-amqp091` WebSocket binding.

The implementation substantially covers the declared Hyrx profile, but **qualification is not yet complete**. It is not certified as a fully conforming AMQP 0-9-1 broker. Profile exclusions are deliberate and fail closed; 0 domain-level requirement rows remain unverified, and the expanded live-WSS and performance probes await exact-head CI.

## 2. Normative baseline and traceability

- Original AMQP 0-9-1 specification, dated 13 November 2008, pinned to immutable upstream commit `b8e975a762b8677263ebbbba1e70654b5263af81`; PDF/XML Git blob IDs, SHA-256 and byte lengths are recorded in [the source baseline](HYRXWASM_AMQP_SPEC_BASELINE.md).
- Thirty RabbitMQ errata are dispositioned in [the errata crosswalk](HYRXWASM_AMQP_ERRATA_CROSSWALK.md).
- All 53 core methods are inventoried in [method traceability](HYRXWASM_AMQP_METHOD_TRACEABILITY.md).
- All 122 method fields are inventoried in [field traceability](HYRXWASM_AMQP_FIELD_TRACEABILITY.md).
- The active product boundary is [the HyrxWASM AMQP profile](HYRXWASM_AMQP_PROFILE.md).
- Reply-code, method identity, error scope and closure rules are defined in [the semantic error contract](HYRXWASM_AMQP_ERROR_CONTRACT.md).

A traceability disposition is not itself a conformance certificate. The executable test suites and CI evidence below qualify the declared subset.

## 3. Implemented semantic surface

The embedded API currently provides:
- logical connection/channel ownership and channel-scoped delivery tags;
- direct, fanout, topic and headers exchanges, default-exchange publish routing, exchange graph routing, alternate-exchange fallback and atomic multi-queue publication;
- queue declaration/equivalence, generated names, exclusive ownership, auto-delete, purge and conditional deletion;
- AMQP Basic content properties and the RabbitMQ interoperability field-value profile, including nested tables and arrays;
- consume/cancel, no-ack, exclusive consumers, basic.get, delivery metadata and redelivery;
- count- and byte-based QoS at consumer and channel-global scope;
- ack, multi-ack, reject, nack extension, discard/requeue and recover;
- mandatory unroutable return and synchronous in-process publish outcomes;
- deterministic structured errors and explicit rejection of unsupported profile features.

The WSS client implements protocol negotiation, SASL PLAIN, channel lifecycle, exchange/queue methods, publish/get/consume/delivery, QoS, settlement/recovery, publisher confirms, broker-managed transactions, heartbeat handling and per-channel asynchronous event dispatch. The remote client now dispatches publisher confirmations as Basic.Ack (60,80) and Basic.Nack (60,120). Confirm class 85 is limited to Select/Select-Ok. The exact-head rerun is pending.

## 4. Explicit embedded exclusions

These are product-profile decisions, not claims of full broker equivalence:

- persistent storage, durable recovery and disk-backed queues;
- `no-local` consumer filtering until publisher logical-connection identity is part of the canonical envelope;
- arbitrary queue declaration arguments and arbitrary exchange-binding arguments; supported alternate-exchange and headers-binding arguments are separately documented;
- atomic embedded transactions until the native engine provides an atomic multi-message plus settlement primitive;
- deprecated `basic.recover-async` and `basic.publish.immediate`.

Unsupported operations fail explicitly. The WSS client delegates broker-managed transactions and remote broker semantics to the peer; it does not make those features available in embedded mode.

## 5. Qualification evidence

The recorded source-head qualification is:
- Fast CI [run 53224528776](https://github.com/zharia/HyrxMQ/actions/runs/53224528776), commit `8052fe3673e55d16b11a42cd3e92ec834cc55b01`: native regression, ASan/UBSan, six seeded fuzz campaigns, raw WASM build and execution, 250,000-cycle soak, memory exhaustion/recovery, Chromium/Firefox/WebKit compatibility, WSS/TLS and broker checks passed.
- RabbitMQ differential [run 53225377512](https://github.com/zharia/HyrxMQ/actions/runs/53225377512): direct/fanout/topic/headers routing, Basic properties, typed headers, delivery/ack and queue deletion passed.
- Live Node and Chromium clients completed AMQP 0-9-1 connect/channel/declare/publish/get/ack/delete/close over TLS WSS on that source head.
- Restart/reconnect, multi-client AMQP interoperability and Kubernetes lifecycle qualification also passed on that head.

Further browser-live-WSS tests now cover publisher confirms, mandatory Basic.Return, QoS, asynchronous Basic.Deliver, reject/requeue, redelivery, acknowledgement and consumer cancellation. The TLS probe also verifies a strict Origin allowlist's accept/reject behaviour. Separate embedded-WASM and live-WSS performance probes report throughput, batch p50/p95 and memory deltas. Exact-head fast CI [run #1151](https://github.com/zharia/HyrxMQ/actions/runs/53230683295) is pending to re-run the complete suite after correcting the explicit localhost opt-in in one WSS unit test. The live WSS integration step already passed in #1141. Expanded RabbitMQ differential [run #7](https://github.com/zharia/HyrxMQ/actions/runs/53227873023) passed, adding headers all/any, default exchange, 13 broker-exposed Basic properties, mandatory returns and purge. All 48 domain-level requirements are now dispositioned: 45 implemented subsets, 2 profile decisions and 1 exclusion; zero remain unverified. The predeclared-exchange deletion regression passed in fast CI #1148. M6 is complete for the declared profile. The live WSS integration step passed in fast CI #1141 with publisher confirms and strict Origin checks. RabbitMQ differential run #16 passed independent delivery-tag sequences across two channels. RabbitMQ differential run #10 also passed nested field arrays/tables, empty Basic.Get and no-ack auto-settlement, in addition to prefetch-count 1, Basic.Deliver, acknowledgement, reject/requeue, redelivered flag and consumer cancellation.

## 6. Remaining closure gates

1. Obtain a complete green CI run for the new browser consumer/QoS/requeue tranche on its exact commit.
2. Confirm that the final source head has no stale or contradictory public statements about HyrxWASM being outside AMQP semantic scope.
3. Retain the explicit profile exclusions and verify the generated release/support matrix agrees with executable behaviour.
4. Record final test versions, run identifiers, resource/performance measurements and release disposition in the programme handover.

No blanket AMQP 0-9-1 conformance claim is made. Closure means completion and qualification of the declared Hyrx profile, with every exclusion explicit.
