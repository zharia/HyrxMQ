# AMQP 0-9-1 and HyrxWASM

HyrxMQ implements AMQP 0-9-1 at its broker endpoint. HyrxWASM has a distinct but related purpose: it provides an embedded, in-process AMQP-semantic API for web applications and a browser-compatible client for the repository-specific AMQP 0-9-1-over-WebSocket binding.

## HyrxWASM execution modes

- **Embedded:** messaging operations run directly against the in-memory Hyrx engine. No TCP socket, broker process, DNS lookup or network availability is required.
- **Remote WebSocket:** the JavaScript client carries AMQP 0-9-1 protocol bytes over WSS using the custom `hyrx-amqp091` subprotocol at `/ws`. This is a Hyrx-specific binding, not RFC 7395 and not the OASIS AMQP 1.0 WebSocket Binding.

Both modes use the same AMQP message and field codecs. The remote client delegates broker-managed topology, transactions, confirms and delivery behaviour to the connected AMQP 0-9-1 server; the embedded API implements the declared in-process profile.

## Declared embedded profile

The embedded API supports the profile documented in [HYRXWASM_AMQP_PROFILE.md](../docs/engineering/HYRXWASM_AMQP_PROFILE.md), including direct/fanout/topic/headers routing, the default exchange, exchange and queue lifecycle, typed message properties and field tables, consumers, get/delivery, QoS, acknowledgement/rejection/recovery, mandatory returns and synchronous in-process publish outcomes.

The following are explicit embedded exclusions, not silently approximated features:

- persistent queues, durable recovery and disk-backed state;
- consumer `no-local`, because publisher logical-connection identity is not part of the canonical envelope;
- arbitrary queue declaration and exchange-binding argument tables beyond the documented supported subset;
- atomic AMQP transactions, because the native engine has no atomic multi-message plus settlement transaction primitive;
- deprecated `basic.recover-async` and the unsupported `basic.publish.immediate` behaviour.

The WebSocket client supports broker-managed transactions and the applicable remote AMQP methods. Remote support is not a claim that the embedded profile implements the same broker-side feature.

## Qualification and conformance claims

The programme of record is [PI-HW-AMQP-001](../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md). The normative source, errata interpretation, 53-method/122-field traceability, error contract and current test evidence are linked from the [conformance assessment](../docs/engineering/HYRXWASM_AMQP_CONFORMANCE.md).

Passing a selected compatibility profile does not establish blanket AMQP 0-9-1 broker conformance. In-scope features must be backed by independent semantic tests and the declared profile exclusions must remain visible. HyrxWASM is not an AMQP 1.0 implementation.


## Final qualification status — 2 January 2027

PI-HW-AMQP-001 is complete for the declared Hyrx profile (9/9 milestones). Final fast CI #1166 passed all four jobs on the final documentation head; the 80/80 semantic suite, native/sanitizer/fuzz suites, actual-WASM soak and memory-exhaustion tests, browser compatibility and 8/8 live WSS probes passed. Multi-client interoperability, Kubernetes lifecycle and restart/reconnect workflows also passed on the final documentation head.

The requirements matrix records 48/48 dispositions (45 implemented subsets, 2 profile decisions, 1 exclusion, 0 unverified). This does not claim blanket AMQP 0-9-1 broker conformance. Embedded persistence, no-local, arbitrary argument-table and atomic transaction exclusions remain explicit. The `hyrx-wasm` 0.2.0 package is source-prepared and unpublished; publication is a separate release-owner decision.


Final-main verification: fast CI #1168, multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473 all passed on `b8a333c4586de693f2f05ec4f346018de8171218`. PI-HW-AMQP-001 is complete for the declared Hyrx profile (9/9 milestones); explicit profile exclusions remain in force.
