# HyrxWASM Compatibility Increment — Chronos Aquarium Federation

**Consumer programme:** [PI-CA-001 — Deterministic Cross-Simulation Organism Migration](https://github.com/zharia/UEWS_experiments_hyperdimensional_boids/blob/main/docs/PROGRAM_INCREMENT_CA001.md)  
**Repository:** HyrxMQ  
**Status:** Planned; no implementation is implied  
**Scope:** HyrxWASM and the minimum HyrxMQ AMQP 0-9-1 browser-facing capabilities required by the Chronos Aquarium federation test case.

## Objective

Use cross-simulation organism migration as a demanding, concrete browser/WASM workload for HyrxWASM. Hyrx must remain a general messaging technology: no simulation-specific concepts, identity schemas, ownership state machines or biological policy belong in Hyrx Core, HyrxWASM's generic messaging contract or the AMQP adapter.

The target is **AMQP 0-9-1 only**. Extend existing implementation where justified; do not expand into another protocol or claim complete AMQP conformance without a separate qualification programme.

## Scope boundaries

### In scope

- Audit the existing WASM exports and JavaScript wrapper.
- Establish whether HyrxWASM is currently an embedded in-memory queue API, an AMQP client, or both; document the exact distinction.
- Add the minimal AMQP 0-9-1 functionality needed for browser-based producers and consumers, reusing existing HyrxMQ protocol semantics.
- Preserve message payload bytes and expose required AMQP message properties/headers, including message/correlation IDs, content type/encoding and delivery metadata.
- Explicit publish/consume/get and ack/nack/reject outcomes; bounded prefetch/backpressure and payload limits.
- Browser-compatible remote transport through an existing supported HyrxMQ endpoint (WSS where the implementation and browser client path are proven).
- Error reporting, memory safety, reconnect semantics and focused interoperability tests.
- Local embedded-WASM and remote-broker qualification reported as separate deployment modes.

### Out of scope

- Any simulation-specific schema or API in Hyrx.
- New wire protocol or non-AMQP transport protocol.
- Broker clustering, distributed consensus, multi-broker federation or a generic service mesh.
- General-purpose browser dashboard work unrelated to this test case.
- Full AMQP 0-9-1 conformance claims beyond the tested subset.
- Changes to unrelated Hyrx Core semantics or performance work not required by a demonstrated gap.

## Required engineering rules

1. The current in-memory WASM queue API must not be represented as cross-tab or network messaging. Separate WASM instances have separate memory and state unless explicitly bridged.
2. The AMQP 0-9-1 remote path must use the existing HyrxMQ protocol implementation and a supported transport. Do not invent a parallel simulation transport.
3. A broker delivery acknowledgement is not a distributed ownership transaction. The consumer decides when to ACK after application-level acceptance; application-level handoff correctness belongs to the consumer.
4. Payload size, allocation, memory growth, return codes and shutdown behaviour must be explicit and tested.
5. No broker credentials or secrets are embedded in a GitHub Pages bundle.
6. Use external AMQP clients for interoperability tests where applicable; report the exact client/version and feature exercised.
7. Every unverified browser, WSS, TLS, authentication or interoperability claim is labelled NOT PROVEN.

## Milestones and sprints

### HCA-M0 — WASM and AMQP capability audit

- **HCA-M0.1:** inventory source modules, exports, build artefacts, wrapper methods, memory ownership and existing tests.
- **HCA-M0.2:** map required AMQP 0-9-1 operations/properties to existing HyrxMQ code and identify true gaps.
- **HCA-M0.3:** prove browser execution topology: in-memory single instance, explicitly bridged local contexts, and remote broker path.
- **Exit:** source-linked capability matrix and bounded implementation backlog. No code rewrite.

### HCA-M1 — Safe, explicit WASM messaging API

- **HCA-M1.1:** define stable result/error contracts for initialization, declaration, publish, consume, delivery, ack/reject and shutdown.
- **HCA-M1.2:** audit allocation/free paths, memory growth, typed-array views, payload bounds, integer conversions and repeated lifecycle use.
- **HCA-M1.3:** expose only the message metadata required by AMQP 0-9-1; preserve payload bytes exactly.
- **Exit:** focused tests prove API outcomes, metadata round trips, payload limits and no memory corruption/leak in repeated cycles.

### HCA-M2 — AMQP 0-9-1 browser path

- **HCA-M2.1:** specify and implement the minimal AMQP 0-9-1 browser producer/consumer feature subset by reusing existing protocol code.
- **HCA-M2.2:** implement/test the supported browser transport path to HyrxMQ; qualify WSS, TLS, authentication and origin restrictions individually.
- **HCA-M2.3:** test exchange/queue routing, publish, consume/get, delivery tags, ack/nack/reject, properties/headers and bounded prefetch as applicable.
- **Exit:** browser producer and consumer exchange messages with HyrxMQ using AMQP 0-9-1; no proprietary wire format.

### HCA-M3 — Delivery, backpressure and recovery qualification

- **HCA-M3.1:** test duplicate delivery, requeue, consumer cancellation, reconnect and broker restart behaviour supported by the chosen deployment mode.
- **HCA-M3.2:** test bounded queues/payloads, slow consumers and overload outcomes.
- **HCA-M3.3:** verify ACK is application-controlled and document that broker ACK does not provide cross-system atomic commit.
- **Exit:** repeatable failure matrix, bounded resource behaviour and explicit supported/unsupported matrix.

### HCA-M4 — Consumer-project integration and evidence

- **HCA-M4.1:** integrate the generic API with the Chronos Aquarium transport adapter without importing simulation concepts into Hyrx.
- **HCA-M4.2:** run local embedded and remote AMQP paths as distinct test profiles.
- **HCA-M4.3:** publish reproducible test/performance report with browser, runtime, broker configuration, client version, payload sizes and exact revision.
- **Exit:** HyrxWASM is qualified for the tested use case and its limitations are documented. No broader conformance or performance claim.

## Required acceptance tests

- Payload bytes are unchanged end-to-end, including binary payloads.
- Required AMQP message properties and headers survive the supported path.
- Publish/consume/get and acknowledgement outcomes are explicit.
- Requeue and duplicate delivery are observable and do not corrupt message state.
- Slow consumers and configured limits produce bounded, documented behaviour.
- Repeated allocation/delivery/shutdown cycles do not leak or corrupt WASM memory.
- A single in-memory WASM instance is correctly distinguished from cross-context and remote broker topologies.
- Browser-to-HyrxMQ communication uses AMQP 0-9-1 over a proven supported transport.
- Existing Hyrx Core and HyrxMQ tests remain green; unrelated semantics are unchanged.

## HyrxWASM implementation gate

Do not begin feature additions until HCA-M0 identifies the actual gap. If the required AMQP 0-9-1 browser client path already exists, reuse it and limit work to proven wrapper, memory-safety or interoperability gaps. If it does not exist, implement only the minimal path required by HCA-M2, using existing HyrxMQ AMQP semantics. Keep the embedded in-memory API useful and backward-compatible where feasible.

**Evidence rule:** report source files changed, exact commit, tests and external clients used, browser/runtime, transport, and any NOT PROVEN items. The Chronos Aquarium project is a consumer test case, not authority to weaken Hyrx's protocol or core semantic boundaries.
