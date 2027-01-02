# HyrxWASM AMQP Programme Handover

**Programme:** PI-HW-AMQP-001  
**Status:** Release qualification remains open; M0–M6 complete for the declared profile, M7 live integration qualified, M8 exact-head CI/performance/handover gate open  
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

## Normative and semantic qualification

- Normative AMQP 0-9-1 source artefacts are pinned with SHA-256 and Git blob identities; 30 errata are dispositioned; 53 methods and 122 fields are traced.
- Requirements matrix: 48/48 domain requirements dispositioned — 45 implemented subsets, 2 profile decisions, 1 exclusion, 0 unverified. M6 is complete for the declared profile; this is not blanket AMQP broker certification.
- RabbitMQ differential runs #7, #8, #10 and #16 passed the recorded routing, message, consumer, settlement, field-value and channel-isolation vectors.
- Predeclared-exchange deletion guard passed in the Build and Router regression job of fast CI #1148.
- Live WSS integration passed 8/8 probes in fast CI #1141 and the #1148 qualification tranche: Node and Chromium, publisher confirms, mandatory returns, QoS, asynchronous consume/deliver, reject/requeue/redelivery and strict Origin checks.
- Publisher confirmations use Basic.Ack (60,80) and Basic.Nack (60,120); Confirm class 85 contains Confirm.Select/Select-Ok only.

## Performance evidence

- Embedded baseline: 10,000 publish/deliver/ack operations at 85,477 ops/s, p95 0.020094 ms/op, zero WASM linear-memory growth.
- WSS first/repeat samples: 1,839/1,815 round trips/s; p95 0.671884/0.792452 ms/op. The WSS repeat remained within provisional guardrails.
- Embedded repeat sample on the final head remains outstanding. The recorded numbers are workload-specific CI measurements, not production capacity commitments.

## Exact-head CI status

- Fast CI #1148 (run 53230073410) overall failed in the native/module job: 79/80 JavaScript tests passed; the remaining localhost-only test did not explicitly opt in to insecure localhost.
- Fast CI #1151 (run 53230683295, commit `129a3419098d320e3e9c2428839fe98daffc638e`) also failed in the native/module job: the same test now opted into insecure localhost but omitted the username/password required by the client.
- The test fixture now explicitly supplies both credentials and retains `allowInsecureLocalhost: true`. The production WSS secure-URL requirement was not weakened.
- Fast CI #1154 (commit `72b8853c3d0b1db44d847f8ef51e15555728a391`) and #1157 (commit `51cb40cc1f62322d4bfdcb621bd46805d3817b62`) were cancelled before completion as the branch advanced. Other intervening runs were likewise cancelled.
- Therefore there is **no green complete fast-CI run on the current source/documentation head**. Earlier green runs on other SHAs do not satisfy this gate.

## Remaining closure gates

1. Allow the next full fast-CI run on the stable current main head to complete without cancellation; inspect all native/module, package, browser, broker/router jobs and require success.
2. Confirm the relevant multi-client interoperability and lifecycle workflows on the same stable head, or record an explicit evidence-based waiver.
3. Repeat the embedded and WSS performance probes on the final qualified head and verify both mode-specific guardrails.
4. Reconcile the final run IDs, exact commit SHA, metrics and any residual exclusions in this handover and the PI record.
5. Close PI-HW-AMQP-001 only after all gates pass. Do not publish npm or create a release merely because package version 0.2.0 is prepared; publication remains a separate release-owner action.

## Deployment notes

- Configure TLS with a trusted certificate and correct hostname.
- Configure `HYRXMQ_WSS_ORIGIN` with an explicit browser Origin allowlist for production. Empty allowlist is the development/test permissive mode.
- Use the `hyrx-amqp091` WebSocket subprotocol and configured WSS listener endpoint.
- Keep volatile-only semantics explicit; AMQP durability metadata does not imply persistence.
- Treat delivery as at-least-once where redelivery is possible; do not promise exactly-once processing.

## Support and exclusions

Unsupported methods and arguments fail closed. Embedded exclusions include persistence/durable recovery, no-local, arbitrary queue/exchange-binding argument tables and atomic transactions. Alternate SASL mechanisms and broader AMQP broker parity are not claimed. Exhaustive owner-death races, allocator-fault fanout permutations and WSS frame-loss/reconnect races are residual robustness work outside the declared profile.
