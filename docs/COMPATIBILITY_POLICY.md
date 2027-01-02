# Compatibility Policy

HyrxMQ distinguishes:

1. **AMQP compatibility** — can a client communicate?
2. **AMQP semantics** — does behavior conform?
3. **RabbitMQ interoperability** — has behavior been demonstrated against a
   pinned RabbitMQ reference?

A feature is never labelled "compatible" merely because it appears implemented.

## Component boundaries

AMQP compatibility claims apply to the HyrxMQ network broker and its protocol
adapter/transport. They do not automatically apply to Hyrx Core, embedded
bindings, or HyrxWASM.

HyrxWASM has two separately assessed AMQP 0-9-1 surfaces: an embedded,
in-process AMQP-semantic API (no TCP or broker dependency) and a remote
JavaScript AMQP 0-9-1 client over Hyrx's custom `hyrx-amqp091` WSS binding.
The current raw ABI is version 1.6 with 42 exports. The active feature profile,
including explicit embedded exclusions, is recorded in
[HYRXWASM_AMQP_PROFILE.md](engineering/HYRXWASM_AMQP_PROFILE.md).

Do not conflate profile qualification with blanket AMQP broker conformance.
The embedded API's selected semantic subset and the remote client's wire
interoperability are independently tested. Passing native/WASM/browser smoke
alone is not AMQP evidence; broker differential and live WSS evidence must be
cited for the exact scenarios exercised. See the
[HyrxWASM AMQP conformance assessment](engineering/HYRXWASM_AMQP_CONFORMANCE.md).

## Status vocabulary

- `SUPPORTED` — implemented and tested.
- `PARTIAL` — implemented with documented semantic differences.
- `INTENTIONALLY_UNSUPPORTED` — deliberately outside the product scope.
- `NOT_IMPLEMENTED` — planned but absent.
- `NOT_TESTED` — implementation may exist but evidence is absent.
- `NOT_PROVEN` — assumption has not been experimentally established.

## Differential testing

Where RabbitMQ behavior is used as an interoperability reference:

- pin the RabbitMQ version;
- record the test fixture;
- execute the same scenario;
- compare observable behavior;
- preserve differences;
- update the compatibility matrix.

Do not infer undocumented behavior.
