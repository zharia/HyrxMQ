# AMQP 0-9-1

HyrxMQ targets AMQP 0-9-1 for external interoperability. The AMQP wire-protocol endpoint is the HyrxMQ network broker, not every component in this repository.

**HyrxWASM is not an AMQP 0-9-1 client, server, or protocol implementation.** It is an embedded in-memory messaging engine with a direct JavaScript-to-WASM ABI. It has no AMQP frame/session state machine or network transport. AMQP conformance is therefore not applicable to HyrxWASM's declared scope; do not describe it as AMQP-compliant or partially AMQP-compliant. See the [HyrxWASM AMQP conformance assessment](../docs/engineering/HYRXWASM_AMQP_CONFORMANCE.md).

AMQP 0-9-1 and AMQP 1.0 are different protocols. Do not assume compatibility with AMQP 1.0 from AMQP 0-9-1 support.

Consult the project compatibility matrix for the currently supported features and RabbitMQ extensions. Broker interoperability evidence applies to the broker-side protocol implementation and must not be attributed to the embedded HyrxWASM engine.
