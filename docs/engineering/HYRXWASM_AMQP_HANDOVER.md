# HyrxWASM AMQP Programme Handover

**Programme:** PI-HW-AMQP-001  
**Status:** Draft — M6 complete for the declared profile; final exact-head CI and repeat performance sample pending  
**Package:** `@hyrx/hyrx-wasm` 0.2.0 source-prepared; not published

## Product contract

HyrxWASM provides volatile, embedded AMQP-compatible messaging semantics inside a web application without TCP or network access. The separate remote client speaks AMQP 0-9-1 over the project's custom WebSocket binding. This is not RFC 7395 and is not the OASIS AMQP 1.0 WebSocket binding.

The embedded engine remains the semantic authority for in-process mode. Remote WSS uses AMQP 0-9-1 frames and the same canonical message/property model. No persistence, durable recovery, exactly-once delivery or full AMQP feature parity is claimed.

## Implemented surface

- Typed AMQP field values, nested field tables and arrays, Basic properties and content headers.
- Direct, fanout, topic, headers and default-exchange routing; queue/exchange lifecycle and binding semantics.
- Consumers, Basic.Get, no-ack, delivery tags, prefetch count/size, acknowledgement, reject/nack, recover and redelivery.
- Mandatory returns, publisher confirms and broker-managed transaction support in remote mode; embedded transactions fail closed.
- Structured AMQP errors with reply code, scope and failing method identity.
- Custom AMQP 0-9-1 WSS client with TLS, SASL PLAIN, per-channel asynchronous dispatch, Origin allowlisting and close/heartbeat handling.

The exact declared subset and exclusions are defined in [HYRXWASM_AMQP_PROFILE.md](HYRXWASM_AMQP_PROFILE.md) and [HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md](HYRXWASM_AMQP_REQUIREMENTS_MATRIX.md).

## Qualification evidence

- RabbitMQ differential runs #7, #8, #10 and #16 passed. They cover routing, headers all/any, default exchange, message properties, mandatory return, purge, consume, prefetch, ack, reject/requeue, redelivery, no-ack, empty Basic.Get, nested field tables/arrays and channel-scoped delivery tags.
- Live WSS integration in fast CI #1141 passed 8/8 TLS, Node, Chromium and strict-Origin probes. The broker now emits Confirm.Ack (85,80) and Confirm.Nack (85,120), not Basic.Ack/Basic.Nack.
- Embedded performance baseline: 10,000 publish/deliver/ack operations at 85,477 ops/s, p95 0.020094 ms/op, zero WASM linear-memory growth.
- Remote WSS baseline: 100 publish/get/ack round trips at 1,839 round trips/s, p95 0.671884 ms/op.
- Initial mode-specific CI guardrails are documented in [HYRXWASM_AMQP_PERFORMANCE_BASELINE.md](HYRXWASM_AMQP_PERFORMANCE_BASELINE.md).

## Remaining closure gates

1. Exact-head fast CI run #1151 must pass the complete suite after the explicit localhost opt-in correction in the WSS unit test.
2. The repeat embedded/WSS performance sample must remain within the documented guardrails; recalibrate only if runner variance demonstrates the thresholds are unstable.
3. Update this handover and the PI status to COMPLETE only after those gates pass.

## Deployment notes

- Configure TLS with a trusted certificate and correct hostname.
- Configure `HYRXMQ_WSS_ORIGIN` with the explicit browser Origin allowlist for production. Empty allowlist is the development/test permissive mode.
- Use the `hyrx-amqp091` WebSocket subprotocol and the configured WSS listener endpoint.
- Keep volatile-only semantics explicit in deployment configuration; do not infer persistence from AMQP durability metadata.
- Treat delivery as at-least-once where redelivery is possible; do not promise exactly-once processing.

## Support and exclusions

See the normative baseline, errata crosswalk, method/field traceability, error contract and compatibility policy linked from the programme increment. Unsupported methods and arguments fail closed. Broader AMQP broker parity, persistence, alternate SASL mechanisms, arbitrary binding/queue argument tables, exhaustive owner-death races, allocator-fault fanout permutations and WSS frame-loss/reconnect races are not part of this profile.
