# HyrxWASM Compatibility Increment — Chronos Aquarium Federation

**Consumer programme:** [PI-CA-001 — Deterministic Cross-Simulation Organism Migration](https://github.com/zharia/UEWS_experiments_hyperdimensional_boids/blob/main/docs/PROGRAM_INCREMENT_CA001.md)  
**Repository:** HyrxMQ  
**Status:** HyrxWASM stabilisation is now the active prerequisite; network integration is deferred  
**Scope:** First stabilise and qualify the existing embedded HyrxWASM engine and its public interfaces. Only after that gate passes may the separate AMQP 0-9-1 browser/network work for Chronos Aquarium begin.

## Objective

Use cross-simulation organism migration as a demanding, concrete browser/WASM workload for HyrxWASM. The preferred remote browser interconnection is **WSS carrying AMQP 0-9-1**: WebSocket is the secure, persistent browser-compatible carrier, while AMQP 0-9-1 remains the messaging protocol. Do not substitute a proprietary JSON-over-WebSocket protocol. Hyrx must remain a general messaging technology: no simulation-specific concepts, identity schemas, ownership state machines or biological policy belong in Hyrx Core, HyrxWASM's generic messaging contract or the AMQP adapter.

The target is **AMQP 0-9-1 only**. Extend existing implementation where justified; do not expand into another protocol or claim complete AMQP conformance without a separate qualification programme.

**Important topology distinction:** the existing HyrxWASM JavaScript wrapper exposes an embedded in-memory queue API; that alone does not provide a network connection between browser tabs or devices. HyrxMQ's WSS transport is a broker-side listener. Hyrx also contains example client implementations for its supported transports. Those in-repository examples are the first reference implementation for this work: M0 must inventory them, identify their transport abstractions and protocol responsibilities, and determine which patterns can be reused for the browser/WSS path. Do not begin by introducing an unrelated client architecture. M0 must then determine whether the cleanest supported topology is (a) a browser AMQP 0-9-1 client connecting directly to the HyrxMQ WSS endpoint while HyrxWASM remains the local embedded/test engine, or (b) adding a narrowly scoped AMQP 0-9-1-over-WSS client/transport capability to HyrxWASM. The examples are evidence of existing client patterns, not proof that a browser AMQP 0-9-1 client or WSS interoperability is already implemented. Only use an external standards-compatible browser client as a supplementary interoperability fixture if the in-repository examples do not already cover the required browser path.

## Priority reset — stabilise HyrxWASM first

The immediate work is **HyrxWASM itself**, not remote transport, WebSocket, AMQP client work or Chronos Aquarium integration. HyrxWASM must first become a coherent, memory-safe, correctly behaving embedded messaging component with an accurate public contract and repeatable tests. No networking is to be added during this prerequisite.

### Source-audit defects requiring resolution

The following are confirmed by source inspection and are implementation defects or contract mismatches, not merely future enhancements:

| Area | Current source condition | Required correction |
|---|---|---|
| WASM allocation | `freestanding.h` uses a monotonic bump allocator and makes `free()` a no-op, while the JS wrapper allocates temporary strings, payloads and output buffers on every operation | Establish a bounded, reclaiming allocator or another explicit memory strategy; prove growth/exhaustion behaviour and repeated lifecycle stability |
| Delivery tags | Queue delivery tags begin at zero; zero is also the no-delivery sentinel used by the C API and JS wrapper | Make absence unambiguous and keep the public JS API ergonomic |
| Consumer cancellation | `hyrx_engine_unregister_consumer` removes only the consumer record; outstanding deliveries remain unowned in the queue | Track delivery ownership and requeue that consumer's unacknowledged messages on cancellation |
| Prefetch | Consumer prefetch is initialised but not enforced by `hyrx_engine_next_message` | Enforce bounded outstanding deliveries and test the limit |
| Payload reads | JS wrapper reads into a fixed 64 KiB buffer; the C return value cannot distinguish a valid empty body from failure and silently truncates larger bodies | Provide a length-aware, status-bearing read contract and test empty, boundary and oversized payloads |
| Allocation failures | Engine topology creation can increment counts even if queue/exchange allocation fails; pool/default resource creation is not comprehensively checked | Make construction transactional and propagate allocation failures without leaving invalid entries |
| Queue bounds | Queue storage arrays have fixed 65,536-entry bounds, while configured queue capacity is not clamped to those bounds | Enforce validated capacities and ensure all enqueue/requeue paths remain within allocated storage |
| Message ownership | Multi-route publish has ambiguous ownership when some routes succeed and another fails; fanout copies omit message headers/IDs | Define ownership on every publish outcome and preserve the complete message envelope in routed copies |
| WIT/ABI | `world.wit` advertises resource operations and methods (including bulk ack/nack and headers) that are not implemented by the raw C export layer; current Makefile does not generate a component from WIT | Choose and document one authoritative public ABI, then make generated artifacts, WIT and JS bindings agree; do not claim Component Model support until actually built and tested |
| JS lifecycle | Failed fetch/instantiation and shutdown/reinitialisation leave ambiguous wrapper state; helper allocations are not protected by `finally` | Define idempotent init/shutdown, consistent error behaviour and exception-safe temporary allocation handling |

The list is an initial source audit, not permission to patch each symptom independently. The implementation must be tested at the C engine, WASM ABI and JavaScript package layers, with shared behavioural expectations.

### Implementation progress — active stabilisation tranche

The first implementation tranche has been committed to `main`. This is progress evidence, **not a qualification result**; the current CI run must complete before any of these changes are marked verified.

Implemented in source:

- Delivery tags now start at one; zero is the no-delivery sentinel.
- Queue deliveries carry consumer ownership. Payload reads and ACK/reject validate the owning consumer, cancellation requeues that consumer's outstanding deliveries, and prefetch is enforced. A follow-up audit found that payload reads had not yet applied the ownership check; the queue/engine path now enforces it, with native and WASM smoke regressions for cross-consumer reads and settlement.
- Fan-out creates independent copies of the complete message envelope, including headers. The C engine no longer has ambiguous caller/queue ownership for publish operations.
- Queue arrays are allocated to configured capacity; capacities above the physical maximum are rejected. Queue construction cleans up partial allocation failures.
- Queue deletion removes its exchange bindings and consumers, preventing stale bindings from reactivating when a queue name is reused.
- Empty payload buffers are valid. Message creation validates payload size and routing-key length. The JavaScript payload read path obtains the exact length rather than using a fixed 64 KiB buffer.
- The WASM allocator now maintains a reusable free list and can grow linear memory. Explicit `hyrx_alloc`/`hyrx_free` exports are used by the JS wrapper.
- Queue/exchange name listing reports required buffer capacity, allowing the wrapper to retry rather than silently truncate.
- JS initialisation, shutdown, input encoding and temporary allocation cleanup have been hardened.
- The raw C/WASM ABI is the current operative interface. The WIT file is explicitly labelled a Component Model proposal, not an implemented component. The authoritative raw ABI declarations are now in `src/hyrx_wasm/src/hyrx_wasm.h`, with a runtime ABI version check in the JavaScript wrapper. Headers exchanges are rejected until their message-header binding semantics are implemented; the embedded API currently exposes direct, fanout and topic exchanges only.
- Topic `*`/`#` matching now uses bounded dynamic programming rather than recursive backtracking. A destination-set overflow returns a failure sentinel; fan-out prepares all copies and validates all destinations before queue mutation, so capacity/allocation failure cannot silently produce a partial fan-out. The 64-destination ceiling is an explicit fail-closed limit.

Qualification work added:

- Native regression coverage for delivery ownership, prefetch, cancellation/requeue, empty payloads, fan-out envelope fidelity, queue deletion and unsupported headers exchanges.
- A Node-based smoke test that builds and exercises the actual WASM module, including a 96 KiB payload and 10,000 repeated allocate/deliver/read/ack cycles. It asserts that linear memory does not grow after warm-up.
- A dedicated CI job for native tests, WASM compilation, JS syntax validation and the actual WASM/JS smoke test.

**Verification state (2026-12-31):** CI run [52997139424](https://github.com/zharia/HyrxMQ/actions/runs/52997139424) completed with overall success on commit `6a17eda2652e5de305bc75377ffc9fbeda5ca8ec`. The HyrxWASM job passed 8 native tests, AddressSanitizer/UndefinedBehaviorSanitizer, raw WASM compilation, JS syntax and runtime smoke; the Docker job passed authenticated AMQP and persistent-volume restart recovery; Core/router passed all persistence, TLS/WSS and protocol checks. The subsequent ABI 1.2 prefetch/redelivery/counter-saturation tranche is the current qualification target.

**Follow-up hardening (2026-12-31):** the JS facade now validates unsigned 64-bit identifiers without lossy Number coercion, rejects payloads above 16 MiB before allocating WASM memory, and has boundary regression tests. A second ownership audit found that payload reads did not enforce consumer ownership even though ACK/reject did; `hyrx_queue_read_payload_for_consumer` now enforces the same ownership boundary, with native and WASM tests covering cross-consumer reads and settlement. The workspace version was corrected from `0.1.0-dev` to Pixi/Conda-compatible `0.1.0.dev0`. The follow-up identifier/ownership changes are included in successful CI run [52981892291](https://github.com/zharia/HyrxMQ/actions/runs/52981892291). The subsequent topic-matching/fan-out hardening in commit [6174681](https://github.com/zharia/HyrxMQ/commit/6174681cbc083db7e16ec72aba7b762d9b875ff7) is awaiting its own CI result.



**Routing safety tranche (2026-12-31):** topic matching now uses bounded dynamic programming, avoiding exponential wildcard backtracking; exchange matching returns an explicit overflow sentinel rather than silently truncating the destination set; fan-out validates and allocates every destination copy before enqueue, with rollback protection. The 64-destination ceiling is deliberately fail-closed. Null-pointer guards were added at public buffer/message/queue/engine boundaries. The CI run for commit `6174681cbc083db7e16ec72aba7b762d9b875ff7` is pending, so this tranche is implemented but not yet verified.



**Versioned C ABI and native-test integration (2026-12-31):** added `src/hyrx_wasm/src/hyrx_wasm.h` as the authoritative exported function declaration, with ABI version `1.0`. The JavaScript loader rejects incompatible artifacts before initialising the engine. The native test target now compiles `hyrx_wasm.c` as a separate translation unit and links it against the same public header. Run 52994287546 exposed the missing link step; the revised Makefile corrects this rather than including a C implementation file inside another C file. The implementation tree has been reconciled with the last verified revision so the metadata C exports, hardened allocator, consumer ownership logic and atomic routing code remain present.



**ABI error and native sanitiser tranche (2026-12-31):** the raw ABI is bumped to 1.2 and exposes a per-instance last-error register while retaining prior return values. Status codes distinguish uninitialised engine, invalid argument, missing/duplicate resource, capacity/allocation failure, unroutable publish, invalid delivery, unsupported feature, input limit, empty queue, prefetch limit, short output buffer and identifier exhaustion. Engine reinitialisation now constructs a replacement before swapping it into service, so an invalid capacity or allocation failure cannot destroy the existing engine. Payload reads reject insufficient output capacity without partially copying a message. The native suite gains ASan/UBSan execution in CI. This tranche is implemented; the new CI run is the qualification gate.



**Consumer prefetch and delivery-attempt tranche (2026-12-31):** added `hyrx_consume_with_prefetch` and the compatible JavaScript `consume(queueName, prefetch=256)` overload. Valid prefetch is 1..65,536; the existing default is unchanged. Reaching the outstanding limit reports `PREFETCH_LIMIT`, not `NO_MESSAGE`. Delivery metadata now exposes `deliveryCount`, starting at one and saturating at `UINT32_MAX`. Published, delivered, acknowledged and rejected counters saturate at `UINT64_MAX` instead of wrapping. Native and real-WASM tests cover prefetch validation, in-flight backpressure, ACK/reject release, redelivery count and counter saturation. This tranche is implemented and awaits CI.

### Stabilisation milestones

- **HW-S0 — Baseline and contract:** identify the actual shipped artifact, compiler/runtime assumptions, exported symbols, WIT status, package entry points and existing test coverage. Capture reproducible baseline build/test results.
- **HW-S1 — Engine correctness:** fix delivery identity/sentinel semantics, per-consumer delivery ownership, cancellation/requeue, prefetch, routing-copy fidelity, publish ownership and allocation-failure handling.
- **HW-S2 — Memory and bounds:** replace or constrain the monotonic WASM allocation model; bound queue/payload/topology sizes; handle memory growth/exhaustion; prove repeated create/use/destroy cycles.
- **HW-S3 — Stable C/WASM ABI:** define status/result conventions, payload length handling, empty-body semantics, integer widths, pointer validation and lifecycle guarantees.
- **HW-S4 — JavaScript package:** make all wrapper methods conform to the ABI, validate inputs, handle errors and lifecycle safely, avoid silent truncation, and test browser-compatible loading.
- **HW-S5 — WIT and build truth:** either generate and qualify a real Component Model artifact from WIT, or explicitly label WIT as a non-operative interface specification and align it with the supported raw WASM ABI. No false equivalence.
- **HW-S6 — Qualification and documentation:** add native, WASM-runtime and JS tests to automated CI; document installation, build, supported API, limits, ownership and examples; publish a verified capability matrix.

**Stabilisation exit gate:** all public operations have specified outcomes; the native and WASM implementations pass equivalent behavioural tests; memory use remains bounded under repeated operations; cancellation does not strand deliveries; payloads round-trip without truncation; package loading and shutdown are repeatable; WIT/ABI claims match the actual artifact; CI runs the package tests. HCA-M1 and all network/browser AMQP work remain blocked until this gate is met.

## HyrxWASM and client-example audit findings (source inspection)

The repository source distinguishes three things that must not be conflated:

1. **HyrxWASM is an embedded engine binding, not a network client library.** `src/hyrx_wasm/src/hyrx_wasm.c` exports operations against one process-local `g_engine`; `src/hyrx_wasm/js/hyrx.js` instantiates the WASM module and calls those exports directly. The WIT world exports engine, queue, exchange, message, buffer and pool resources. These interfaces contain no socket, WebSocket, AMQP connection, broker URL, authentication or remote transport operations. Separate WASM instances therefore do not communicate through this API.
2. **Hyrx has an in-repository AMQP client/transport example, but it is a benchmark fixture rather than a reusable production client library.** `benchmarks/interfaces/go/amqp.go` is explicitly a minimal raw AMQP 0-9-1 client implementing the benchmark's subset. `benchmarks/interfaces/go/transport.go` supplies a byte-stream `Transport` seam with TCP and WebSocket implementations. Its WebSocket dialer uses `/ws` and negotiates the required `amqp` subprotocol; its TLS switch selects `wss://`. This is the closest in-repository reference for the proposed browser carrier, but it is Go-specific and not directly importable by browser JavaScript.
3. **The language interoperability clients are independent AMQP client libraries, not HyrxWASM transports.** The repository includes Node.js `amqplib`, Java `com.rabbitmq:amqp-client`, Go `amqp091-go`, and Python/Pika examples or probes. The checked-in Node, Java and Go interop gates connect using ordinary AMQP TCP URLs. The Python inter-agent example uses Pika against the live broker. These demonstrate broker interoperability over their configured connection paths; they do not establish browser/WSS support.

### Client and transport reference matrix

| Reference | Client/runtime | Transport evidenced in source | What it proves | Limitation for Chronos Aquarium |
|---|---|---|---|---|
| `benchmarks/interfaces/go/transport.go` + `amqp.go` | In-repo Go raw AMQP 0-9-1 benchmark client | TCP; WebSocket; WSS selectable | A single AMQP client can use a byte-stream transport seam; WS upgrade requests `amqp` | Benchmark subset, not production library; Go networking stack, not browser JS |
| `scripts/interop/node_interop.js` | Node `amqplib` | AMQP over TCP | Independent Node client interoperability | Not a browser runtime or WSS proof |
| `scripts/interop/JavaInterop.java` | Java RabbitMQ AMQP client | AMQP over TCP | Independent Java client interoperability | Not a browser runtime or WSS proof |
| `scripts/interop/go_interop/main.go` | Go `amqp091-go` | AMQP over TCP | Independent Go client interoperability | Not a browser runtime or WSS proof |
| `tools/inter_agent_com/examples/ping_pong.py` | Python AgentBus/Pika | AMQP broker connection (configured by AgentBus) | Application-level request/reply and messaging example | Not a browser client; not evidence of WSS |
| `scripts/interop/wss_tls_probe.py` | Python socket/TLS probe | WSS handshake | TLS and RFC 6455 upgrade, including `amqp` subprotocol | Does not perform AMQP connection negotiation or message exchange |
| `src/hyrx_wasm/js/hyrx.js` + `src/hyrx_wasm/wit/world.wit` | Browser JavaScript + WASM | In-memory engine calls only | Embedded queue/exchange/consumer operations in one WASM instance | No remote client or cross-tab/device transport |

**WSS qualification is not complete.** `benchmarks/interfaces/REPORT.md` explicitly records the WSS tier as BLOCKED: the shipped listener could not serve the tested request/response path, and the benchmark-only WS launcher timed out because the server-side WebSocket read waited for a full frame quota. The WSS TLS probe proves only TLS plus the WebSocket upgrade. Consequently, the presence of a Go WSS-capable example client is not evidence that HyrxMQ currently supports a successful end-to-end AMQP 0-9-1 browser session over WSS.

### Consequence for the implementation decision

Do not add networking to HyrxWASM merely because it is the WASM package. Keep its embedded engine API distinct. For the first remote-browser proof, use the existing Go transport/client fixture as the protocol/transport reference, but qualify and fix the broker-side WSS path first. Then choose the smallest browser-compatible AMQP 0-9-1 client route: prefer a maintained browser client for the actual browser interoperability gate; only add a HyrxWASM-specific remote adapter if a concrete integration requirement justifies it. Any browser client must be treated as a client of HyrxMQ, not as a way to share the WASM instance's in-memory queues.

## Scope boundaries

### In scope

- Audit the existing WASM exports and JavaScript wrapper.
- Establish whether HyrxWASM is currently an embedded in-memory queue API, an AMQP client, or both; document the exact distinction.
- Add the minimal AMQP 0-9-1 functionality needed for browser-based producers and consumers, reusing existing HyrxMQ protocol semantics.
- Preserve message payload bytes and expose required AMQP message properties/headers, including message/correlation IDs, content type/encoding and delivery metadata.
- Explicit publish/consume/get and ack/nack/reject outcomes; bounded prefetch/backpressure and payload limits.
- Browser-compatible remote transport through HyrxMQ's WSS endpoint carrying AMQP 0-9-1 (RFC 7395 WebSocket binding); prove interoperability with a real browser AMQP 0-9-1 client.
- Explicit TLS, origin allowlisting, authentication and least-privilege credential handling for browser connections.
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

- **HCA-M0.1:** inventory source modules, exports, build artefacts, wrapper methods, memory ownership, existing tests, and every in-repository example client for each supported transport. Record the example's language/runtime, transport, protocol layer, connection lifecycle and reusable code. The source-inspection findings and client/transport matrix above are the current baseline; verify remaining transport/example coverage during execution.
- **HCA-M0.2:** map required AMQP 0-9-1 operations/properties to existing HyrxMQ code and identify true gaps.
- **HCA-M0.3:** prove browser execution topology: in-memory single instance, explicitly bridged local contexts, and remote broker path. Compare the browser/WSS requirements against the existing transport example clients and identify the closest reusable implementation. Treat the existing WSS benchmark result as BLOCKED and the TLS/upgrade probe as handshake-only evidence until a full AMQP exchange succeeds.
- **Exit:** source-linked capability matrix and bounded implementation backlog. No code rewrite.

### HCA-M1 — Safe, explicit WASM messaging API

- **HCA-M1.1:** define stable result/error contracts for initialization, declaration, publish, consume, delivery, ack/reject and shutdown.
- **HCA-M1.2:** audit allocation/free paths, memory growth, typed-array views, payload bounds, integer conversions and repeated lifecycle use.
- **HCA-M1.3:** expose only the message metadata required by AMQP 0-9-1; preserve payload bytes exactly.
- **Exit:** focused tests prove API outcomes, metadata round trips, payload limits and no memory corruption/leak in repeated cycles.

### HCA-M2 — AMQP 0-9-1 over WSS browser path

The transport stack is fixed for this test case: browser native WebSocket → WSS/TLS → AMQP 0-9-1 byte stream → HyrxMQ protocol/broker. Use Hyrx's existing Go benchmark client and transport seam as the protocol/transport reference, while recognising that it is not a browser library. Do not port the Go client wholesale or create a second production AMQP implementation without a demonstrated need. The browser client must complete a real AMQP session against the HyrxMQ WSS endpoint. The WebSocket handshake must negotiate the `amqp` subprotocol and the documented WSS endpoint; the AMQP protocol remains responsible for connection/channel setup, heartbeats, frames, methods, content and delivery semantics. Hyrx's current WSS transport source documents `/ws` and `Sec-WebSocket-Protocol: amqp`; this is source evidence, not yet proof of a working browser end-to-end path. An independent browser AMQP 0-9-1 client may be used as a supplementary interoperability fixture if needed, not as an automatic production dependency or a substitute for understanding and reusing Hyrx's own examples.

The existing WSS source documents an allow-all origin policy by default. For any exposed deployment, configure a strict origin allowlist, TLS certificates, authentication and least-privilege vhost/queue permissions. Do not place long-lived broker credentials in the GitHub Pages application bundle.

- **HCA-M2.1:** specify and implement the minimal AMQP 0-9-1 browser producer/consumer feature subset by reusing existing protocol code.
- **HCA-M2.2:** qualify the WSS handshake and AMQP WebSocket binding: endpoint, `amqp` subprotocol, binary frames, byte-stream semantics across frame boundaries, close/error propagation and AMQP negotiation.
- **HCA-M2.3:** qualify TLS, strict origin allowlisting, authentication, vhost isolation and least-privilege permissions; verify no secrets are embedded in the browser bundle.
- **HCA-M2.4:** test exchange/queue routing, publish, consume/get, delivery tags, ack/nack/reject, properties/headers, heartbeat and bounded prefetch as applicable.
- **Exit:** an actual browser AMQP 0-9-1 client exchanges messages with HyrxMQ over WSS; interoperability and security settings are demonstrated; no proprietary wire format.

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
- Browser-to-HyrxMQ communication uses AMQP 0-9-1 over WSS with a verified `amqp` WebSocket subprotocol handshake.
- Existing Hyrx Core and HyrxMQ tests remain green; unrelated semantics are unchanged.

## Financial-message suitability boundary

**HyrxWASM is not qualified to carry financially consequential messages as a durable or authoritative transport.** The component is a volatile, in-memory queue engine scoped to one WASM instance. It has no disk journal, fsync guarantee, replication, crash recovery, authenticated remote channel, transaction coordinator, durable audit log, encryption-at-rest/key-management service or exactly-once processing guarantee. Instance/process/tab termination destroys enqueued and unacknowledged messages. Acknowledge is an in-memory state transition, not a durable commit.

Accordingly, do not use this component as the sole carrier or system of record for payment instructions, settlement, ledger postings, balances or other financial events. It can serve as an ephemeral local staging/compute component only where message loss is explicitly tolerable and a durable authoritative copy already exists.

A future financial deployment must be qualified end-to-end around the durable broker and application boundary. Required controls include:
- Durable broker persistence with documented write/fsync semantics, crash consistency, backup/restore and disaster-recovery testing.
- Transactional outbox/inbox patterns, stable business idempotency keys, replay-safe consumers and explicit duplicate/reordering semantics.
- Authenticated TLS/mTLS, identity lifecycle and rotation, least-privilege permissions, secrets handling and network/origin controls.
- Versioned schemas, strict validation, canonical encodings, bounded payloads and explicit rejection/dead-letter policy.
- Tamper-evident audit records, observability, alerting, operational runbooks, retention and evidence capture.
- Fault injection, sustained load/soak, process and host failure tests, recovery-point/recovery-time objectives and independent security review.

The successful HyrxMQ CI run is useful engineering evidence, not a claim of financial-sector compliance or suitability. Financial business rules and ledger truth remain outside Hyrx's generic messaging engine.

## HyrxWASM implementation gate

Do not begin feature additions until HCA-M0 identifies the actual gap. If the required AMQP 0-9-1 browser client path already exists, reuse it and limit work to proven wrapper, memory-safety or interoperability gaps. If it does not exist, implement only the minimal path required by HCA-M2, using existing HyrxMQ AMQP semantics. Keep the embedded in-memory API useful and backward-compatible where feasible.

**Evidence rule:** report source files changed, exact commit, tests and external clients used, browser/runtime, transport, and any NOT PROVEN items. The Chronos Aquarium project is a consumer test case, not authority to weaken Hyrx's protocol or core semantic boundaries.
