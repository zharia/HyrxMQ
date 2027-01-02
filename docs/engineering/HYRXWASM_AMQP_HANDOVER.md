# HyrxWASM AMQP Programme Handover

**Programme:** PI-HW-AMQP-001  
**Status:** Final exact-head qualification pending; M0–M6 complete for the declared profile, M7 live integration qualified, performance repeat sample passed  
**Package:** `hyrx-wasm` 0.2.0 source-prepared; not published

## Product contract

HyrxWASM provides volatile, embedded AMQP-compatible messaging semantics inside a web application without TCP or network access. The separate remote client speaks AMQP 0-9-1 over the project's custom `hyrx-amqp091` WebSocket binding. This is not RFC 7395 and is not the OASIS AMQP 1.0 WebSocket binding.

The embedded engine remains the semantic authority for in-process mode. Remote WSS uses AMQP 0-9-1 frames and the shared canonical message/property model. No persistence, durable recovery, exactly-once delivery or full AMQP feature parity is claimed.

## Implemented surface

- Typed AMQP field values, nested field tables and arrays, Basic properties and content headers.
- Direct, fanout, topic, headers and default-exchange routing; exchange graph and alternate-exchange routing; queue/exchange lifecycle and binding semantics.
- Consumers, Basic.Get, no-ack, delivery tags, prefetch count/size, acknowledgement, reject/nack, recover and redelivery.
- Mandatory returns and synchronous embedded publish outcomes; remote publisher confirms and broker-managed transactions. Embedded atomic transactions are explicitly excluded and fail closed.
- Structured AMQP errors with reply code, scope and failing method identity.
- Custom AMQP 0-9-1 WSS client with TLS, SASL PLAIN, per-channel asynchronous dispatch, Origin allowlisting, heartbeat and close handling.

The exact declared subset and exclusions are defined in [HYRXWASM_AMQP_PROFILE.md](HYRXWASM_AMQP_PROFILE.md) and [HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md](HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md).

## Qualification evidence

- Normative source pinned to immutable AMQP 0-9-1 XML/PDF artefacts with SHA-256 and Git blob identities; 30 errata dispositions; all 53 methods and 122 fields dispositioned.
- Requirements matrix: 48/48 domain requirements dispositioned — 45 implemented subsets, 2 profile decisions, 1 exclusion, 0 unverified. M6 is complete for the declared profile; this is not blanket AMQP broker certification.
- RabbitMQ differential runs #7, #8, #10 and #16 passed, covering routing, headers all/any, default exchange, Basic properties, typed/nested field values, mandatory return, purge, consume, prefetch, ack, reject/requeue, redelivery, no-ack, empty Basic.Get and channel-scoped delivery tags.
- Predeclared-exchange deletion guard passed in fast CI #1148.
- Live WSS integration passed 8/8 probes in fast CI #1141 and again in #1148, covering Node and Chromium, Confirm.Select plus Basic.Ack/Basic.Nack, mandatory returns, QoS, asynchronous consume/deliver, reject/requeue/redelivery and strict Origin checks.
- Embedded performance repeat sample is still to be confirmed on the final source head. Initial embedded baseline: 10,000 publish/deliver/ack operations at 85,477 ops/s, p95 0.020094 ms/op, zero WASM linear-memory growth. WSS first/repeat samples: 1,839/1,815 round trips/s; p95 0.671884/0.792452 ms/op. The repeat WSS sample remained within the documented provisional guardrails.
- Full fast CI run #1151 (run ID 53230683295) was observed running on commit `129a3419098d320e3e9c2428839fe98daffc638e`; it is not evidence for the current `main` head unless the commit SHA matches. The current main head must have its own complete green suite.

## Remaining closure gates

1. Run the complete fast-CI/native/module/browser/package qualification against the exact current `main` head; inspect all jobs and require success.
2. Run/confirm the relevant multi-client interoperability and lifecycle workflows on the same exact source head, or explicitly justify any workflow that is not part of this PI's acceptance gate.
3. Re-run the embedded and WSS performance probes on that head and compare results with the provisional mode-specific guardrails.
4. Reconcile the PI, package README, conformance assessment, performance record and this handover to the final observed CI evidence.
5. Close PI-HW-AMQP-001 only after all gates above pass. Do not publish npm or create a release merely because package version 0.2.0 is prepared; publication remains a separate release-owner action.

## Deployment notes

- Configure TLS with a trusted certificate and correct hostname.
- Configure `HYRXMQ_WSS_ORIGIN` with the explicit browser Origin allowlist for production. Empty allowlist is the development/test permissive mode.
- Use the `hyrx-amqp091` WebSocket subprotocol and configured WSS listener endpoint.
- Keep volatile-only semantics explicit; AMQP durability metadata does not imply persistence.
- Treat delivery as at-least-once where redelivery is possible; do not promise exactly-once processing.

## Support and exclusions

Unsupported methods and arguments fail closed. Embedded exclusions include persistence/durable recovery, no-local, arbitrary queue/exchange-binding argument tables and atomic transactions. Alternate SASL mechanisms and broader AMQP broker parity are not claimed. The profile also excludes exhaustive owner-death races, allocator-fault fanout permutations and WSS frame-loss/reconnect races; these are residual robustness work, not silently qualified capabilities.
