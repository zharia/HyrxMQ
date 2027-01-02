# HyrxWASM AMQP Semantic Conformance — Current Assessment

**Assessment date:** 2 January 2027  
**Final disposition:** COMPLETE — 48/48 declared-profile requirements dispositioned; final main fast CI #1168 passed.  
**Programme:** [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md)  
**Normative protocol:** AMQP 0-9-1 (13 November 2008) plus explicitly identified RabbitMQ interoperability extensions  
**Execution modes:** embedded in-process semantic API; custom AMQP 0-9-1 over WSS client  
**Raw ABI:** 1.6, 42 exports

## 1. Conformance position

HyrxWASM implements the declared Hyrx AMQP profile in two distinct execution modes: a volatile embedded semantic API that requires no network, and a remote AMQP 0-9-1 client over the custom `hyrx-amqp091` WebSocket binding. It is **not certified as a fully conforming AMQP 0-9-1 broker**. Profile exclusions are deliberate and fail closed.

The authoritative requirements matrix contains 48 domain-level rows: 45 implemented subsets, 2 profile decisions, 1 exclusion and 0 unverified. The method and field inventories disposition all 53 methods and 122 fields. These counts establish traceability and declared-profile closure, not universal protocol conformance.

## 2. Normative baseline and traceability

- Original AMQP 0-9-1 specification, dated 13 November 2008, pinned to immutable upstream commit `b8e975a762b8677263ebbbba1e70654b5263af81`; PDF/XML Git blob IDs, SHA-256 and byte lengths are recorded in [the source baseline](HYRXWASM_AMQP_SPEC_BASELINE.md).
- Thirty RabbitMQ errata are dispositioned in [the errata crosswalk](HYRXWASM_AMQP_ERRATA_CROSSWALK.md).
- All 53 core methods are inventoried in [method traceability](HYRXWASM_AMQP_METHOD_TRACEABILITY.md).
- All 122 method fields are inventoried in [field traceability](HYRXWASM_AMQP_FIELD_TRACEABILITY.md).
- The active product boundary is [the HyrxWASM AMQP profile](HYRXWASM_AMQP_PROFILE.md).
- Reply-code, method identity, error scope and closure rules are defined in [the semantic error contract](HYRXWASM_AMQP_ERROR_CONTRACT.md).

A traceability disposition is not itself a conformance certificate. The executable test suites and CI evidence qualify the declared subset.

## 3. Implemented semantic surface

The embedded API provides logical connection/channel ownership, channel-scoped delivery tags, direct/fanout/topic/headers/default-exchange routing, exchange graph and alternate-exchange routing, queue declaration/equivalence and lifecycle, Basic content properties, the RabbitMQ field-value profile including nested tables and arrays, consume/cancel, no-ack, exclusive consumers, Basic.Get, redelivery, count/byte QoS, ack/multi-ack/reject/nack/recover, mandatory returns, synchronous publish outcomes and structured errors.

The WSS client implements AMQP protocol negotiation, SASL PLAIN, channel lifecycle, exchange/queue methods, publish/get/consume/delivery, QoS, settlement/recovery, publisher confirms, broker-managed transactions, heartbeat handling and per-channel asynchronous event dispatch. Publisher-confirm wire messages are **Basic.Ack (60,80) and Basic.Nack (60,120)**. Confirm class 85 contains Confirm.Select (85,10) and Confirm.Select-Ok (85,11) only.

## 4. Explicit embedded exclusions

These are product-profile decisions, not claims of full broker equivalence:

- persistent storage, durable recovery and disk-backed queues;
- `no-local` consumer filtering;
- arbitrary queue declaration arguments and arbitrary exchange-binding arguments; supported alternate-exchange and headers-binding arguments are separately documented;
- atomic embedded transactions; embedded mode fails closed rather than claiming atomicity;
- deprecated `basic.recover-async` and `basic.publish.immediate`.

Unsupported operations fail explicitly. The WSS client delegates broker-managed transactions and remote broker semantics to the peer; it does not make those features available in embedded mode.

## 5. Qualification evidence

- RabbitMQ differential runs [#7](https://github.com/zharia/HyrxMQ/actions/runs/53227873023), [#8](https://github.com/zharia/HyrxMQ/actions/runs/53228292461), [#10](https://github.com/zharia/HyrxMQ/actions/runs/53228590092) and [#16](https://github.com/zharia/HyrxMQ/actions/runs/53229145912) passed their recorded routing, message, consumer, settlement, field-value and channel-isolation vectors.
- Fast CI #1148 (run [53230073410](https://github.com/zharia/HyrxMQ/actions/runs/53230073410)) passed the predeclared-exchange deletion guard in the Build and Router regression job, but the overall workflow **failed** in the HyrxWASM native/module job: 79/80 JavaScript tests passed and one localhost-only test omitted the explicit insecure-localhost opt-in. It is therefore not a green full-suite run.
- Live WSS integration evidence records 8/8 probes in #1141 and the subsequent #1148 tranche, including Node/Chromium, mandatory returns, publisher confirms, QoS, asynchronous delivery, reject/requeue/redelivery and strict Origin policy. See the PI log and performance record for exact run context.
- The initial embedded baseline measured 10,000 publish/deliver/ack operations at 85,477 ops/s, p95 0.020094 ms/op and zero WASM linear-memory growth. WSS first/repeat samples measured 1,839/1,815 round trips/s, with p95 0.671884/0.792452 ms/op. The WSS repeat remained within the provisional guardrails. These are CI workload baselines, not production capacity commitments.
- The localhost test was corrected to opt in explicitly. Fast CI #1151 (run [53230683295](https://github.com/zharia/HyrxMQ/actions/runs/53230683295)) was observed running on `129a3419098d320e3e9c2428839fe98daffc638e`. The current main head must be checked independently; a run on an earlier SHA does not qualify later commits.

## 6. Historical closure gates (superseded by final closure evidence in sections 8–10)

1. Obtain a complete green fast-CI run on the exact current `main` commit, including native/module, package dry-run and browser compatibility jobs.
2. Confirm relevant live WSS, RabbitMQ differential, multi-client interoperability and lifecycle gates on the exact final source head, or document a precise evidence-based waiver for any non-applicable workflow.
3. Re-run/retain both mode-specific performance probes on the final head and verify the provisional guardrails.
4. Reconcile all public status documents and the package README with the final observed evidence.

Closure means completion and qualification of the declared Hyrx profile, with every exclusion explicit. It does not mean blanket AMQP 0-9-1 broker conformance or npm publication.

## 7. Latest exact-head regression correction — 2 January 2027

Fast CI #1163 (run [53231576776](https://github.com/zharia/HyrxMQ/actions/runs/53231576776), commit `b148a3a16ae93a9bffd6a323d4f418432bbececc`) passed browser compatibility, broker-image qualification and Build/Router regression. Its native/module job passed native regression, sanitizers, six fuzz campaigns, WASM compilation, package-content validation and JS syntax checks, then failed in one semantic-model test. The failing fixture called nonexistent `AMQPWebSocketClient.createChannel()`; the actual public method is `openChannel(channelId)`. The fixture now calls `client.openChannel(1)` in commit [074a8f33](https://github.com/zharia/HyrxMQ/commit/074a8f33dac009d5e0cc8079d9a19179dde3a11e).

This is a test-harness API mismatch, not a demonstrated production AMQP defect. The corrected test has not yet been executed by GitHub Actions: no workflow run is associated with `074a8f33` in the current run listing. Trigger `Hyrx fast CI` manually on that exact main revision before treating the test correction, embedded performance repeat or full release qualification as passed. Multi-client interoperability, restart/reconnect and Kubernetes lifecycle workflows passed on parent `b148a3a`; the correction changes only a test call.

The previously documented credential/localhost setup corrections remain in place. Do not treat the #1163 failure as a credentials failure; its actual error was `client.createChannel is not a function`.

## 8. Final exact-source acceptance evidence — 2 January 2027

The Basic.Get-Empty reserved-field regression fixture was corrected to use the public `AMQPWebSocketClient.openChannel(1)` API. The production client and transport were unchanged.

Fast CI passed in full on both the corrected source and its package-documentation successor:
- [#1164](https://github.com/zharia/HyrxMQ/actions/runs/53233771615), `074a8f33dac009d5e0cc8079d9a19179dde3a11e`: all four jobs successful.
- [#1165](https://github.com/zharia/HyrxMQ/actions/runs/53233817543), `ae74399666a9ae54a76ba435ab2f6b7b06867503`: all four jobs successful.

The native/module job passed 80/80 canonical semantic tests, native tests, ASan/UBSan, six seeded fuzz campaigns, WASM compilation, npm package dry-run/content validation, actual-WASM smoke, 250,000-cycle soak and bounded memory-exhaustion/recovery. Browser compatibility passed on Chromium, Firefox and WebKit. Build/Router and ephemeral broker-image jobs also passed, including WSS/TLS, authentication, volatile-state reset and heartbeat checks.

The exact-source multi-client interoperability runs #581 (`074a8f33`) and #582 (`ae743996`) passed; Kubernetes lifecycle runs #479 and #480 passed on those same respective commits; restart/reconnect run #470 passed on `ae743996`. The declared Hyrx profile remains the conformance claim; these results do not imply blanket AMQP 0-9-1 broker parity.


## 9. Final closure evidence — 2 January 2027

The final documentation head `febb2e31c661cba3d488f11070cb18e7ece8ae23` passed [fast CI #1166](https://github.com/zharia/HyrxMQ/actions/runs/53235128979), with all four jobs successful. The native/module job passed 80/80 canonical JavaScript tests, native regression, ASan/UBSan, six seeded fuzz campaigns, package-content validation, actual-WASM API smoke, 250,000-cycle soak and bounded memory exhaustion/recovery. Chromium, Firefox and WebKit compatibility passed. Build/Router and broker-image qualification passed, including live WSS 8/8.

The final-head multi-client interoperability #583, Kubernetes lifecycle #481 and restart/reconnect #471 workflows passed. The embedded profile remains fully dispositioned at 48/48 requirement rows (45 implemented subsets, 2 profile decisions, 1 exclusion, 0 unverified). This closes the declared Hyrx profile only; blanket AMQP 0-9-1 broker conformance is not claimed.

Performance evidence and recalibrated guardrails are recorded in [HYRXWASM_AMQP_PERFORMANCE_BASELINE.md](HYRXWASM_AMQP_PERFORMANCE_BASELINE.md). The final documentation head's embedded and WSS samples both pass those guardrails.


## 10. Final main-head verification

Final main commit `b8a333c4586de693f2f05ec4f346018de8171218` passed fast CI #1168, all four jobs successful. Multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473 passed on the same head. This closes the declared Hyrx profile only; the explicit exclusions and non-claims in this assessment remain unchanged.
