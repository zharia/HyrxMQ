# Hyrx and HyrxMQ — source component map

This document describes the purpose and responsibility of the principal source
areas. It is a navigation guide, not a substitute for the normative product
contract in [PROJECT_MANDATE.md](PROJECT_MANDATE.md), architecture rules or
module-level invariants.

## System composition

Hyrx is the semantic messaging substrate. HyrxMQ is the standalone broker
assembly using that substrate. The dependency direction is intentionally
one-way:

```text
Application
   ├── embedded API ───────────────────────────┐
   ├── local/network transport + protocol ─────┤
   └── HyrxWASM JavaScript facade ──────────────┤
                                                v
                                       Hyrx Core semantics
                                                ^
                                                |
                           HyrxMQ product assembly
                           ├── configuration / identity
                           ├── AMQP service adapter
                           ├── listeners / lifecycle
                           └── logs / status / shutdown
```

The Core defines messages, topology, routing and delivery semantics.
Transports move bytes; protocol adapters map external wire contracts to
those semantics; HyrxMQ composes the standalone broker product, including selectable persistence backends. No AMQP or
HyrxMQ dependency is permitted to flow back into the Core.

## Principal source areas

| Path | Purpose | Responsibility / boundary |
|---|---|---|
| `src/hyrx/core/` | Canonical messaging engine | Message identity and ownership, buffers/pools, queues, exchanges, consumers, routing, delivery, settlement, snapshots and feature switches. This is where semantic invariants live. |
| `src/hyrx/amqp/` | AMQP 0-9-1 protocol layer | Frame codec, constants/method identifiers, field-table encoding, connection state and protocol adapter. It translates wire semantics; it is not the canonical internal messaging model. |
| `src/hyrx/embedded/` | In-process API | Public embedded entry point over Hyrx Core. It allows applications to use messaging without a broker process or network socket. |
| `src/hyrx/transport/` | Transport implementations | TCP, Unix-domain sockets, WebSocket Secure, polling/readiness, framing and flow control. Transport code must depend on provider abstractions, not leak provider details into Core. |
| `src/hyrxmq/` | HyrxMQ broker product | Standalone configuration/bootstrap, AMQP service composition, broker wrapper, listener serving state, status/health, structured logging, signal/shutdown integration and startup selection of persistence mode. |
| `src/hyrx_wasm/` | WebAssembly distribution of Hyrx | WASM build/ABI, WIT contract files, JavaScript facade, remote WSS AMQP client and native/WASM tests. Embedded operation and remote WSS operation are distinct modes. |
| `src/hyrxmq_web/` | Optional browser management application | Separate Mojo executable that embeds its own `HyrxMQBroker` and AMQP listener, then serves the read-only HTTP API and React dashboard on a separate HTTP port. It is neither the standalone `hyrxmq-listen` process nor a second message store/Core. |
| `vendor/flare/` | External transport provider | Vendored networking/TLS implementation used behind Hyrx transport adapters. Provider-specific imports belong at the transport boundary. |

## Key files

### Hyrx Core — `src/hyrx/core/`

- `message.mojo`: message data, identity and ownership representation.
- `buffer.mojo`, `buffer_pool.mojo`, `buffer_snapshot.mojo` and
  `pool_stats.mojo`: payload storage, reusable allocations, snapshot and pool
  accounting. Shared immutable fan-out buffers use explicit reference
  ownership; mutable envelope metadata remains independent.
- `queue.mojo`: bounded FIFO queue behaviour and message insertion/removal.
- `exchange.mojo`: exchange topology, binding and routing-type state.
- `consumer.mojo`: consumer registration, outstanding deliveries, QoS,
  acknowledgement/rejection and redelivery ownership.
- `router.mojo`: routing decisions across exchanges, bindings and destinations.
- `feature_flags.mojo`: explicit runtime switches for engine behaviour.
- `checkpoint.mojo`, `storage.mojo`, `persistence_ffi.mojo` and
  `persistence_migration.mojo`: storage/checkpoint/FFI interfaces, native
  journal implementations, Rust WAL integration and migration support used by
  HyrxMQ's selectable persistence modes. HyrxWASM embedded execution remains
  independent of these broker persistence facilities.

### AMQP and transport layers

- `src/hyrx/amqp/frame_codec.mojo` owns AMQP frame parsing/encoding;
  `field_table.mojo` owns typed field-table values; `connection_state.mojo`
  tracks protocol negotiation; `adapter.mojo` maps protocol events to Core.
- `src/hyrx/transport/transport.mojo` defines transport contracts;
  `tcp.mojo` and `uds.mojo` provide stream transports;
  `wss.mojo` provides the WebSocket Secure endpoint;
  `poll.mojo` drives readiness; `framing.mojo` and
  `flow_control.mojo` provide shared transport mechanics.
- `src/hyrxmq/listener.mojo` contains the broker's transport-agnostic AMQP
  connection-serving state machine with thin TCP/UDS/WSS wrappers. The
  protocol-serving path is centralised so transport alternatives do not
  fork AMQP lifecycle and message semantics.

### HyrxMQ assembly — `src/hyrxmq/`

| File | Role |
|---|---|
| `main.mojo` | Non-listening/self-check entry point. |
| `main_listen.mojo` | Standalone network listener entry point, configuration resolution, listener selection, persistence-mode bootstrap and signal policy. |
| `broker.mojo` | Broker/product composition around the Hyrx engine. |
| `amqp_service.mojo` | AMQP service facade over broker semantics; authentication, vhost permissions, exchanges, queues, consumers and AMQP methods. |
| `config.mojo` | Typed configuration model, parsing, defaults and validation. |
| `listener.mojo` | AMQP serving state machine, accept/connection lifecycle, heartbeat/idle handling and transport wiring. |
| `status.mojo` | Status/health snapshot model. |
| `logging.mojo` | Structured event emission for listener and broker lifecycle. |
| `shutdown.mojo`, `shutdown_shim.c` | Signal hand-off and bounded shutdown integration. |

The AMQP service is an adapter boundary over the broker and Hyrx engine; it
must not become a second message store or a separate routing authority.

### HyrxWASM — `src/hyrx_wasm/`

| Path | Purpose |
|---|---|
| `src/` | Native engine and ABI implementation compiled into the WASM module; ABI declarations and allocation/ownership contract. |
| `js/hyrx.js` | Low-level JavaScript binding: module lifecycle, ABI version gate, reusable scratch allocation, message/topology calls and owned payload copies. |
| `js/amqp_semantics.js` | Canonical JS AMQP message/property model, typed field values, field tables, reply codes and capability declaration. |
| `js/amqp_content_header.js` | AMQP Basic class content-property header encode/decode and width validation. |
| `js/amqp_field_codec.js` | Typed AMQP field-table wire codec. |
| `js/amqp_embedded.js` | In-process AMQP semantic facade over HyrxEngine: topology, routing, publish/get/consume, QoS, delivery settlement, returns and confirms. It has no network dependency. |
| `js/amqp_websocket.js`, `js/amqp_websocket_client.js` | Remote AMQP frame/handshake handling and WSS client transport; separate from embedded operation. |
| `wit/` | Component Model interface proposal; current raw module build does not generate its ABI from WIT. |
| `tests/` | Native/WASM contract tests, fuzz harnesses, browser smoke, performance matrices, WSS broker integration and lifecycle/soak tests. |
| `Makefile`, `package.json` | Native/WASM build and package metadata. |

The raw ABI is trusted-host-only. The supported application boundary is the
JavaScript facade. The embedded engine remains single-threaded and per-instance;
shared-memory WASM and cross-instance synchronisation are not part of ABI 1.x.

### Browser management application — `src/hyrxmq_web/`

`hyrxmq-web` is an optional companion executable, not an HTTP feature of the
standalone `hyrxmq-listen` process. Its `hyrxmq_web.mojo` entry point creates
its own `HyrxMQBroker`, starts an AMQP listener, and binds a separate
`HYRXMQ_WEB_PORT` HTTP service. The service exposes the read-only routes
`GET /health`, `GET /ready`, `GET /stats`, `GET /queues` and
`GET /exchanges`; it does not expose a Prometheus `/metrics` endpoint.

- `frontend/src/main.tsx` mounts the React application;
  `App.tsx` owns the theme/shell; `Dashboard.tsx` contains the five
  observational views; `api.ts` defines typed API responses and polling;
  `theme.ts` owns the dark Hyrx palette.
- The dashboard is not a second message store or broker authority. Its
  connections view is aggregate-only; it does not claim per-connection
  remote-address or channel inspection. Its own
  [frontend README](../src/hyrxmq_web/frontend/README.md) documents endpoints,
  configuration, build and current UI limits.

### Engineering evidence

| Path | Purpose |
|---|---|
| `tests/unit/`, `tests/phase*/`, `tests/protocol/` | deterministic unit, engine, protocol and phase regression suites |
| `tests/integration/`, `tests/interop/` | live process, transport and external-client compatibility tests |
| `tests/fuzz/` | generated state, routing, metadata and reference-model fuzz campaigns |
| `tests/performance/`, `benchmarks/` | empirical workloads, profiling, fan-out, transport and regression investigation |
| `benchmarks/perf/` | fair RabbitMQ/HyrxMQ Pika comparison, transport matrix and rating/regression gate |
| `benchmarks/certification/` | broker throughput/latency/memory thresholds and soak qualification |
| `docs/` | normative product, architecture, operation, invariants and engineering evidence |
| `program-increments/` | bounded implementation increments, acceptance criteria and completion evidence |

## Performance reading rules

The 2 January 2027 measured HyrxWASM/HyrxMQ profile is reported in
[HYRXWASM_VS_HYRXMQ_PERFORMANCE.md](engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md).
Embedded raw ABI, embedded AMQP facade, native in-process Core, WSS remote
round trips and broker-to-broker AMQP throughput are different workloads.
Do not compare their absolute rates without preserving the semantic and
transport boundary. The separate benchmark guides document the exact
measurement contracts.
