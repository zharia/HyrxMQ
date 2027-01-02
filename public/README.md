# HyrxMQ

HyrxMQ is the standalone native Mojo broker assembly built on **Hyrx**, a
messaging engine designed to keep the message operation independent of the
transport used to reach it.

Hyrx provides the in-process message model, queues, exchanges, routing,
delivery and settlement semantics. Applications can use the embedded engine
without a broker process or network hop. HyrxMQ composes those semantics into
a broker service and exposes AMQP 0-9-1 for network interoperability. The
project is a standalone Linux product; it does not require the simulation
project that originally motivated some early workloads.

## Architectural boundary

- **Hyrx Core** owns canonical message and delivery semantics.
- **Embedded API** exposes those semantics in-process.
- **AMQP 0-9-1** is an external protocol adapter, not the Core's internal
  message model.
- **Transport implementations** move bytes over supported transport paths;
  transport details must not leak into Core.
- **HyrxMQ** is the broker assembly: configuration, AMQP service, listeners,
  health/status, logging and shutdown.
- **HyrxWASM** packages the engine for WebAssembly. Its JavaScript facade is
  the supported application interface; the raw ABI is a trusted-host boundary.

HyrxMQ is a complete broker with selectable `disabled`, `memory`, `file` and `rust-wal` persistence modes. Persistence defaults to `disabled` and can be explicitly enabled with a storage path for file-backed modes. Startup logs identify the effective mode. HyrxWASM embedded execution is a separate in-memory-only environment.

## Why Hyrx?

Most messaging stacks begin at the network. Hyrx begins with the messaging
operation itself. A local message can therefore use a direct in-process route
without paying for socket, framing and network serialisation costs
unnecessarily. When interoperability is needed, HyrxMQ adds the AMQP protocol
and selected transports around the same Core semantics.

## Technical navigation

- [Repository README and latest measured results](../README.md)
- [Source component map](../docs/COMPONENTS.md)
- [Product mandate](../docs/PROJECT_MANDATE.md)
- [HyrxWASM distribution and interface](../src/hyrx_wasm/README.md)
- [HyrxMQ vs HyrxWASM performance profile](../docs/engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md)
- [AMQP broker performance methodology](../benchmarks/perf/README.md)
- [Broker certification and soak methodology](../benchmarks/certification/README.md)

The current full comparative measurements are recorded against their exact
source revision and workload. Later optimisation commits are not silently
attributed those older numbers; use the linked profile and its CI artifact for
the measured revision and qualification boundaries.
