# HyrxWASM Compatibility Increment — Chronos Aquarium Federation

**Consumer programme:** [PI-CA-001 — Deterministic Cross-Simulation Organism Migration](https://github.com/zharia/UEWS_experiments_hyperdimensional_boids/blob/main/docs/PROGRAM_INCREMENT_CA001.md)  
**Repository:** HyrxMQ  
**Status:** HyrxWASM stabilisation is now the active prerequisite; network integration is deferred  
**Scope:** First stabilise and qualify the existing embedded HyrxWASM engine and its public interfaces. Only after that gate passes may the separate AMQP 0-9-1 browser/network work for Chronos Aquarium begin.


## Document status and precedence

This plan is a chronological engineering record. Earlier milestone and progress sections preserve the outstanding gates as they stood at the time of each update; their historical references to pending work or remaining tasks are not the current status. The authoritative current qualification state is the **Latest qualification update — FSM-03B and ABI allocation sweeps passed** at the end of this document. It supersedes earlier snapshots. Full-repository CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936), source commit `f69ff69287bc811f1c43e54ab9e13c219357ba12`, passed all four jobs. Remaining work is residual per-export argument/error partitions, larger exhaustive topology/failure state spaces, browser support-policy decisions and deployment-specific session/memory sign-off.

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

**Earlier verification state (2026-12-31):** full CI run [52998678686](https://github.com/zharia/HyrxMQ/actions/runs/52998678686) completed successfully on commit `3a9fae25c77f62ce2b347000517d7cacf2f1766b`. All three jobs passed. The HyrxWASM job passed 9 native tests, AddressSanitizer/UndefinedBehaviorSanitizer, raw WASM compilation, JavaScript syntax and actual runtime smoke. The smoke includes metadata, malformed UTF-8/NUL handling, ownership isolation, allocator invalid/double-free rejection, per-consumer prefetch, redelivery count and 10,000 repeated 1 KiB publish/read/ack cycles; linear memory remained at 1,638,400 bytes after warm-up. The Docker job passed production credential rejection, authenticated AMQP, persistent-volume restart recovery and heartbeat expiry. Core/router passed all 39 steps, including persistence crash boundaries, TLS/mTLS, WSS handshake and protocol regressions. This is evidence for those CI scenarios, not a financial-grade certification, extended soak or end-to-end browser/WSS AMQP session.

**Follow-up hardening (2026-12-31):** the JS facade validates unsigned 64-bit identifiers without lossy Number coercion, rejects payloads above 16 MiB before allocating WASM memory, and preserves BigInt results. Delivery and metadata reads, ACK and reject enforce consumer ownership; cancellation requeues a consumer's outstanding messages in their original relative order. A follow-up audit corrected a reverse-order bug and added native plus actual-WASM multi-delivery cancellation regressions. The workspace version was corrected from `0.1.0-dev` to Pixi/Conda-compatible `0.1.0.dev0`. These changes are covered by the successful CI baseline and subsequent full run 52998678686.



**Routing safety tranche (2026-12-31):** topic matching uses bounded dynamic programming, avoiding exponential wildcard backtracking; destination-set overflow fails closed rather than silently truncating; and fan-out validates and allocates all destination copies before enqueue, with defensive rollback. The 64-destination ceiling is explicit. This tranche is verified by full CI run 52998678686.



**Versioned C ABI and native-test integration (2026-12-31):** `src/hyrx_wasm/src/hyrx_wasm.h` is the authoritative raw export declaration and the current ABI is version 1.2. The JavaScript loader rejects incompatible artifacts before initialising the engine. The native test target compiles `hyrx_wasm.c` as a separate translation unit and links it against the public header. The complete export layer, metadata functions, allocator hardening, consumer ownership and atomic routing implementation pass the current full CI run.



**ABI error and native sanitiser tranche (2026-12-31):** ABI 1.1 introduced a per-instance last-error register while preserving compatibility return values. Codes distinguish uninitialised engine, invalid argument, missing/duplicate resource, capacity/allocation failure, unroutable publish, invalid delivery, unsupported feature, input limit, empty queue, prefetch limit, short output buffer and identifier exhaustion. Reinitialisation constructs a replacement before swapping it into service, and insufficient payload buffers fail without partial copies. ASan/UBSan is part of CI. This tranche is verified by run 52998678686.



**Consumer prefetch and delivery-attempt tranche (2026-12-31):** added `hyrx_consume_with_prefetch` and the compatible JavaScript `consume(queueName, prefetch=256)` overload. Valid prefetch is 1..65,536; the existing default is unchanged. Reaching the outstanding limit reports `PREFETCH_LIMIT`, not `NO_MESSAGE`. Delivery metadata exposes `deliveryCount`, starting at one and saturating at `UINT32_MAX`. Published, delivered, acknowledged and rejected counters saturate at `UINT64_MAX`. Native and actual-WASM tests cover invalid bounds, in-flight backpressure, ACK/reject release, redelivery count and counter saturation. This tranche is verified by full CI run 52998678686.

**Consumer cancellation ordering correction (2026-12-31):** inspection of the requeue loop found that reverse traversal combined with inbox stack reversal inverted the delivery order when a consumer was cancelled with multiple outstanding messages. Requeue now shifts/removes from the unacked list in forward order and appends the messages as an ordered batch. Native engine coverage and the actual WASM/JS smoke exercise three outstanding deliveries, cancel, redeliver and assert original order plus incremented delivery count. A deterministic 4,096-operation native reference-model test now exercises publish, consume, read, ACK, reject/requeue and queue accounting; interleaved two-consumer cancellation is also covered. **Verification:** full CI run [53001223394](https://github.com/zharia/HyrxMQ/actions/runs/53001223394) on commit `dab49cf293fb09a941a3ce3f6e2b61df165c194a` completed successfully. The HyrxWASM job passed the deterministic 4,096-operation native reference-model test, interleaved two-consumer cancellation coverage, the ASan/UBSan suite, WASM compilation, JS syntax validation and the real WASM/JS smoke (`HYRXWASM_SMOKE=PASS memory_bytes=1638400`). The broker-image and Core/router jobs also passed. This verifies the deterministic model test, not a broad randomised fuzz campaign or long-duration soak.

### Stabilisation milestones

- **HW-S0 — Baseline and contract:** identify the actual shipped artifact, compiler/runtime assumptions, exported symbols, WIT status, package entry points and existing test coverage. Capture reproducible baseline build/test results.
- **HW-S1 — Engine correctness:** fix delivery identity/sentinel semantics, per-consumer delivery ownership, cancellation/requeue, prefetch, routing-copy fidelity, publish ownership and allocation-failure handling.
- **HW-S2 — Memory and bounds:** replace or constrain the monotonic WASM allocation model; bound queue/payload/topology sizes; handle memory growth/exhaustion; prove repeated create/use/destroy cycles.
- **HW-S3 — Stable C/WASM ABI:** define status/result conventions, payload length handling, empty-body semantics, integer widths, pointer validation and lifecycle guarantees.
- **HW-S4 — JavaScript package:** make all wrapper methods conform to the ABI, validate inputs, handle errors and lifecycle safely, avoid silent truncation, and test browser-compatible loading.
- **HW-S5 — WIT and build truth:** either generate and qualify a real Component Model artifact from WIT, or explicitly label WIT as a non-operative interface specification and align it with the supported raw WASM ABI. No false equivalence.
- **HW-S6 — Qualification and documentation:** add native, WASM-runtime and JS tests to automated CI; document installation, build, supported API, limits, ownership and examples; publish a verified capability matrix.

**Stabilisation exit gate:** all public operations have specified outcomes; the native and WASM implementations pass equivalent behavioural tests; memory use remains bounded under repeated operations; cancellation does not strand deliveries; payloads round-trip without truncation; package loading and shutdown are repeatable; WIT/ABI claims match the actual artifact; CI runs the package tests. HCA-M1 and all network/browser AMQP work remain blocked until this gate is met.

## ABI 1.2 qualification matrix

| Capability | Status | Evidence / boundary |
|---|---|---|
| Raw ABI version and JS compatibility check | **Verified** | ABI 1.2; incompatible artifacts rejected by loader |
| Native C engine and export layer | **Verified in CI** | 9 native tests; actual export layer linked into the native test binary |
| Native memory diagnostics | **Verified in CI** | AddressSanitizer and UndefinedBehaviorSanitizer test target |
| Raw WASM build and JS syntax | **Verified in CI** | Dedicated HyrxWASM job |
| WASM/JS runtime semantics | **Verified within test envelope** | Metadata, binary payload, ownership, allocator, prefetch and redelivery smoke tests |
| Allocation stability | **Verified within smoke envelope** | 10,000 repeated 1 KiB publish/read/ack cycles; memory stable at 1,638,400 bytes after warm-up |
| Queue/exchange routing | **Verified within bounded limits** | Direct/fanout/topic; atomic fan-out; 64-destination fail-closed bound; bounded topic matcher |
| Consumer flow control | **Verified within bounded limits** | Default prefetch 256; override 1..65,536; delivery count saturates |
| Full AMQP message properties / headers exchange | **Not implemented** | Only message ID and bounded UTF-8 string headers; no typed field tables or header-exchange semantics |
| Deterministic reference-model testing | **Verified in CI** | 4,096-operation native model trace and interleaved two-consumer cancellation; run 53001223394 |
| Randomised fuzz/property testing and extended soak | **Not yet qualified** | Current CI includes deterministic model tests and a 10,000-cycle smoke, not broad seeded fuzz campaigns or long-duration soak |
| Hostile raw-pointer input | **Not a supported threat model** | Raw ABI requires valid pointers/lengths; prefer the JS facade |
| Browser AMQP 0-9-1 over WSS | **Not proven** | WSS TLS/upgrade checks are handshake-level, not an end-to-end browser AMQP exchange |
| Durable financial message transport | **Not suitable** | Embedded state is volatile; use a separately qualified durable broker and transactional application patterns |
## HyrxWASM and client-example audit findings (source inspection)

The repository source distinguishes three things that must not be conflated:

1. **HyrxWASM is an embedded engine binding, not a network client library.** `src/hyrx_wasm/src/hyrx_wasm.c` exports operations against one process-local `g_engine`; `src/hyrx_wasm/js/hyrx.js` instantiates the WASM module and calls those exports directly. The WIT world exports engine, queue, exchange, message, buffer and pool resources. These interfaces contain no socket, WebSocket, AMQP connection, broker URL, authentication or remote transport operations. Separate WASM instances therefore do not communicate through this API.
2. **Hyrx has an in-repository AMQP client/transport example, but it is a benchmark fixture rather than a reusable production client library.** `benchmarks/interfaces/go/amqp.go` is explicitly a minimal raw AMQP 0-9-1 client implementing the benchmark's subset. `benchmarks/interfaces/go/transport.go` supplies a byte-stream `Transport` seam with TCP and WebSocket implementations. Its WebSocket dialer uses `/ws` and negotiates the required `hyrx-amqp091` subprotocol; its TLS switch selects `wss://`. This is the closest in-repository reference for the proposed browser carrier, but it is Go-specific and not directly importable by browser JavaScript.
3. **The language interoperability clients are independent AMQP client libraries, not HyrxWASM transports.** The repository includes Node.js `amqplib`, Java `com.rabbitmq:amqp-client`, Go `amqp091-go`, and Python/Pika examples or probes. The checked-in Node, Java and Go interop gates connect using ordinary AMQP TCP URLs. The Python inter-agent example uses Pika against the live broker. These demonstrate broker interoperability over their configured connection paths; they do not establish browser/WSS support.

### Client and transport reference matrix

| Reference | Client/runtime | Transport evidenced in source | What it proves | Limitation for Chronos Aquarium |
|---|---|---|---|---|
| `benchmarks/interfaces/go/transport.go` + `amqp.go` | In-repo Go raw AMQP 0-9-1 benchmark client | TCP; WebSocket; WSS selectable | A single AMQP client can use a byte-stream transport seam; WS upgrade requests `hyrx-amqp091` | Benchmark subset, not production library; Go networking stack, not browser JS |
| `scripts/interop/node_interop.js` | Node `amqplib` | AMQP over TCP | Independent Node client interoperability | Not a browser runtime or WSS proof |
| `scripts/interop/JavaInterop.java` | Java RabbitMQ AMQP client | AMQP over TCP | Independent Java client interoperability | Not a browser runtime or WSS proof |
| `scripts/interop/go_interop/main.go` | Go `amqp091-go` | AMQP over TCP | Independent Go client interoperability | Not a browser runtime or WSS proof |
| `tools/inter_agent_com/examples/ping_pong.py` | Python AgentBus/Pika | AMQP broker connection (configured by AgentBus) | Application-level request/reply and messaging example | Not a browser client; not evidence of WSS |
| `scripts/interop/wss_tls_probe.py` | Python socket/TLS probe | WSS handshake | TLS and RFC 6455 upgrade, including `hyrx-amqp091` subprotocol | Does not perform AMQP connection negotiation or message exchange |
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
- Browser-compatible remote transport through HyrxMQ's WSS endpoint carrying AMQP 0-9-1 (custom Hyrx AMQP 0-9-1 WebSocket binding); prove interoperability with a real browser AMQP 0-9-1 client.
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

The transport stack is fixed for this test case: browser native WebSocket → WSS/TLS → AMQP 0-9-1 byte stream → HyrxMQ protocol/broker. Use Hyrx's existing Go benchmark client and transport seam as the protocol/transport reference, while recognising that it is not a browser library. Do not port the Go client wholesale or create a second production AMQP implementation without a demonstrated need. The browser client must complete a real AMQP session against the HyrxMQ WSS endpoint. The WebSocket handshake must negotiate the `hyrx-amqp091` subprotocol and the documented WSS endpoint; the AMQP protocol remains responsible for connection/channel setup, heartbeats, frames, methods, content and delivery semantics. Hyrx's current WSS transport source documents `/ws` and `Sec-WebSocket-Protocol: hyrx-amqp091`; this is source evidence, not yet proof of a working browser end-to-end path. An independent browser AMQP 0-9-1 client may be used as a supplementary interoperability fixture if needed, not as an automatic production dependency or a substitute for understanding and reusing Hyrx's own examples.

The existing WSS source documents an allow-all origin policy by default. For any exposed deployment, configure a strict origin allowlist, TLS certificates, authentication and least-privilege vhost/queue permissions. Do not place long-lived broker credentials in the GitHub Pages application bundle.

- **HCA-M2.1:** specify and implement the minimal AMQP 0-9-1 browser producer/consumer feature subset by reusing existing protocol code.
- **HCA-M2.2:** qualify the WSS handshake and AMQP WebSocket binding: endpoint, `hyrx-amqp091` subprotocol, binary frames, byte-stream semantics across frame boundaries, close/error propagation and AMQP negotiation.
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
- Browser-to-HyrxMQ communication uses AMQP 0-9-1 over WSS with a verified `hyrx-amqp091` WebSocket subprotocol handshake.
- Existing Hyrx Core and HyrxMQ tests remain green; unrelated semantics are unchanged.

## Reliability and financial-use assurance

The financial-use requirement for HyrxWASM is **reliability and assurance**, not persistence. The embedded engine is intentionally volatile and scoped to one WASM instance. Durability, replication and recovery after instance destruction are not acceptance criteria for this component. They must not be used as proxies for software correctness or crash resistance.

The qualification programme must establish, with reproducible evidence, that HyrxWASM:

1. Preserves message and queue invariants across publish, routing, delivery, ACK, reject, requeue, cancellation and redelivery.
2. Prevents cross-consumer access and maintains payload and metadata integrity.
3. Avoids out-of-bounds access, use-after-free, double-free, allocator corruption, leaks and undefined behaviour within the supported host/API contract.
4. Handles malformed inputs, invalid state transitions and exhausted bounded resources by returning defined errors rather than corrupting state or trapping.
5. Maintains correct behaviour through repeated initialisation, shutdown, failed initialisation and recovery.
6. Remains stable under deterministic model tests, seeded fuzz/property campaigns, allocator fragmentation/reuse, maximum-topology tests and extended soak workloads.
7. Produces reproducible evidence tied to exact commits, toolchain/runtime versions, fixed seeds, test commands and CI artefacts.

### Current evidence and outstanding assurance gates

The deterministic 4,096-operation reference-model test, interleaved-consumer cancellation, native ASan/UBSan, actual WASM/JS smoke, metadata/payload checks and 10,000-cycle allocation/delivery loop passed CI run 53001223394. That establishes only the tested envelope.

Full-repository CI run [53003683097](https://github.com/zharia/HyrxMQ/actions/runs/53003683097) completed successfully on commit `75d4bd1279aa1edbaeb0ffbec12b5e8459a50e55`; all three jobs passed. The HyrxWASM job passed 12 native tests and 12 ASan/UBSan tests, raw WASM compilation, JS syntax and actual WASM/JS runtime smoke. Its evidence includes a 256-block allocator fragmentation/reuse campaign with live-block guard verification, invalid/interior/out-of-range/double-free rejection, exact topology exhaustion for queues/exchanges/consumers/bindings, and 128 C-ABI init/shutdown cycles. The broker image and Core/router regression jobs also passed.

The next source batch passed the HyrxWASM job in [run 53013276123](https://github.com/zharia/HyrxMQ/actions/runs/53013276123): 13 native tests, 13 ASan/UBSan tests, eight deterministic reference-model seeds (32,768 operations total), 40,000 topic-matcher differential cases against an independent recursive oracle, a 50,000-cycle actual-WASM publish/read/ack soak with stable post-warm-up linear memory, and failed-module replacement preserving the active engine. The full workflow was cancelled when subsequent work was pushed, so its broker-image and Core/router jobs are not claimed as passed.

A dedicated 16 MiB-limited WASM build and actual runtime exhaustion test passed in HyrxWASM job [53013943223](https://github.com/zharia/HyrxMQ/actions/runs/53013943223): the allocator returned a defined failure after 14 one-megabyte allocations, then reused released space (7 half-megabyte reuse allocations); memory remained within the 16 MiB module ceiling. This job's broader workflow was cancelled by a subsequent push, so the other jobs were not claimed as passed.

A native-only deterministic allocator-failure hook (`HYRX_TEST_ALLOCATOR`) and rollback test now exercise every allocation position in engine construction, every allocation position in queue construction (record, inbox, outbox, unacked array), and exchange construction. The test asserts failed constructors leave counts and lookup state unchanged, and that later valid construction succeeds. The HyrxWASM job in [run 53014673761](https://github.com/zharia/HyrxMQ/actions/runs/53014673761) passed 14 native tests and 14 ASan/UBSan tests, the 50,000-cycle runtime smoke, the bounded-memory exhaustion/recovery test and WASM compilation. The allocation-failure test was then extended to inject failure at every allocation in a two-destination fan-out clone, asserting all-or-nothing queue state and a successful subsequent publish. The HyrxWASM job in [run 53015009358](https://github.com/zharia/HyrxMQ/actions/runs/53015009358) passed 14 native and 14 sanitizer tests, 50,000-cycle smoke and bounded-memory exhaustion/recovery. The allocation-failure matrix was then extended to the single-queue publish clone path (all three allocation failure points, no queue/counter mutation, successful recovery); the updated HyrxWASM job passed again in [run 53015846906](https://github.com/zharia/HyrxMQ/actions/runs/53015846906), with 14 native and 14 ASan/UBSan tests plus the WASM smoke and exhaustion campaign. Its full workflow was still running when this evidence was recorded.

The weekly/manual qualification workflow includes a 250,000-cycle actual-WASM soak using the same runtime smoke with a parameterised operation count. Its first completed execution is recorded in the final qualification update below; the regular fast-CI smoke remains 50,000 cycles.

A coverage-guided libFuzzer target now differentially tests the topic matcher against an independent recursive oracle. The fixed CI campaign runs 50,000 inputs with seed `20261231`, AddressSanitizer and UndefinedBehaviorSanitizer; the latest HyrxWASM job [53016280557](https://github.com/zharia/HyrxMQ/actions/runs/53016280557) completed the campaign without a mismatch, sanitizer finding or crash (76 coverage counters, 358 feature edges, 86-entry transient corpus). This is routing-specific fuzz evidence, not yet broad engine-state fuzzing; the generated corpus is not currently retained as a release artifact.

Full-repository workflow [53016280557](https://github.com/zharia/HyrxMQ/actions/runs/53016280557) completed with all three jobs successful: HyrxWASM, production broker image and Core/router regression. This is the latest end-to-end CI confirmation for the routing fuzzer and single-queue/fan-out allocation rollback additions.

### Qualification matrix

| Invariant / failure class | Evidence in completed CI | Remaining gap |
|---|---|---|
| Publish/deliver/ACK/reject/requeue accounting | Eight-seed reference model, 32,768 operations; multi-consumer cancellation | More operation distributions and longer soak with invariant checks |
| Topic wildcard correctness | 40,000 seeded differential cases plus 50,000 coverage-guided libFuzzer inputs against an independent recursive oracle; ASan/UBSan clean | Retain generated corpus as CI artifact; broaden fuzzing to engine state transitions and message metadata |
| Allocator integrity | 256-block fragmentation/reuse, guard checks, invalid/interior/out-of-range/double-free rejection; adjacent-block coalescing; 16 MiB-limited actual-WASM exhaustion and recovery; ASan/UBSan | Broader allocation-failure injection during partial engine/topology construction; long-duration allocator soak |
| Topology bounds | Queue/exchange/consumer/binding maximums and fail-closed overflow; deterministic allocation-failure injection at every engine, queue and exchange construction allocation; single-queue and fan-out clone failure at every allocation position; rollback and subsequent recovery | Allocation-failure injection for future paths if/when they allocate; consumer delivery/read currently performs no allocation |
| Lifecycle | 128 C-ABI init/shutdown cycles; failed HTTP fetch and invalid-module instantiation preserve active engine | Broader JS/WASM lifecycle fault injection under host/runtime failures remains |
| Sustained runtime | 50,000-cycle WASM smoke with stable post-warm-up linear memory | Weekly/manual 250,000-cycle soak added; first execution and longer resource-trend evidence pending |
| Compiler/sanitizer hygiene | No HyrxWASM C warnings identified in the latest job log; ASan/UBSan clean | Continue reviewing findings; unrelated Mojo deprecation/unused-value warnings remain in broader repository builds |

### Remaining gates

- Add coverage-guided fuzzing for engine state transitions, message metadata and malformed API sequences; retain generated corpus and minimized regressions as CI artifacts. Current libFuzzer target covers topic routing only.
- Extend deterministic allocation-failure injection to any future allocation-bearing delivery/read paths; current dequeue and payload-read operations are allocation-free. Keep the tested publish clone paths fail-closed.
- Prove allocator non-overlap across larger mixed-size churn and monitor free-list fragmentation/coalescing over a longer soak.
- Inject allocation failures during partial queue/exchange/consumer/topology construction and assert no count/pointer inconsistency remains.
- Broaden JS/WASM lifecycle fault injection to malformed module, instantiation failure, shutdown during failed init, repeated recovery and resource cleanup.
- A weekly/manual 250,000-cycle actual-WASM soak has now been added to `.github/workflows/hyrx-qualification.yml`; its first scheduled/manual execution is pending. Extend the soak to include periodic invariant snapshots and longer duration once baseline runtime and resource use are measured.
- Retain a release evidence bundle mapping each invariant and failure mode to a named test, fixed seed, exact commit, toolchain/runtime and CI result.

A finite test suite cannot prove that crashes are impossible. The release claim must therefore be precise: no unexpected crash/trap or invariant violation was observed within the documented test envelope. Never state absolute “crash-free” or financial-sector compliance without evidence supporting that exact claim.

Volatile in-memory operation is an explicit scope characteristic, not a disqualifier for this reliability programme. Persistence, replication, durable commit, cross-instance transport and disaster recovery are separate capabilities and are deliberately excluded from HyrxWASM's reliability acceptance criteria. Financial-sector compliance and deployment governance are also separate assessments; this programme establishes the component's software correctness and operational robustness.

## Raw C ABI trust boundary and idempotency semantics

The raw C ABI is designed for calls from a trusted host wrapper. String parameters must be valid, in-bounds, NUL-terminated strings in the module's linear memory. Buffer pointer/length pairs must describe in-bounds memory. The exported functions are not a general hostile-pointer validation layer. The allocator validates its own managed allocation range and rejects ordinary invalid/double frees, but callers must not pass arbitrary pointer values. The supported JavaScript facade validates application strings, numeric values, payload lengths and metadata before crossing the ABI.

Application-supplied `messageId`, correlation IDs and `idempotency-key` header values are carried as opaque metadata. HyrxWASM does not guarantee uniqueness, persist an ID registry, suppress duplicate publishes, perform deduplication or atomically commit a message with a business database. Requeue and consumer cancellation can cause redelivery; duplicate application publishes remain possible. Consumers processing consequential events must implement idempotency at the durable transaction boundary (for example, an inbox/unique-key record in the same transaction as the business update). Broker ACK is not an atomic commit with an external ledger.

The per-instance last-error register and engine are single-threaded. The status register is not thread-local or an independent result channel for concurrent/reentrant callers. This component must not be represented as thread-safe until an explicit concurrency model and tests exist.

## HyrxWASM implementation gate

Do not begin feature additions until HCA-M0 identifies the actual gap. If the required AMQP 0-9-1 browser client path already exists, reuse it and limit work to proven wrapper, memory-safety or interoperability gaps. If it does not exist, implement only the minimal path required by HCA-M2, using existing HyrxMQ AMQP semantics. Keep the embedded in-memory API useful and backward-compatible where feasible.

**Evidence rule:** report source files changed, exact commit, tests and external clients used, browser/runtime, transport, and any NOT PROVEN items. The Chronos Aquarium project is a consumer test case, not authority to weaken Hyrx's protocol or core semantic boundaries.


## Progress update — engine-state fuzzing and retained corpus (31 December 2026)

The next assurance batch has been implemented on `main`:

- Added `src/hyrx_wasm/tests/engine_state_fuzz.c`, a coverage-guided libFuzzer harness that drives the real engine implementation through bounded, mixed operation sequences. The sequence covers direct-queue publication, direct/topic/fanout exchange routing, caller-supplied message IDs and headers, consumer creation, delivery under prefetch, ACK, reject/requeue, cancellation, payload/metadata access, invalid consumer identifiers, duplicate topology declarations/bindings, and exchange deletion/recreation.
- The harness checks engine invariants after every operation: bounded queue accounting, valid unacked message ownership, consumer-to-queue association, exact correspondence between each consumer's outstanding counter and its unacked entries, prefetch bounds, metadata limits, and consistency of aggregate statistics. Any invariant violation traps the fuzz target and is therefore reported by libFuzzer/sanitizers.
- Added `make -C src/hyrx_wasm test-fuzz-engine`: 50,000 coverage-guided operations, fixed seed `20261231`, maximum input length 1,024 bytes, five-second per-input timeout, and 1 GiB RSS ceiling, compiled with libFuzzer, ASan and UBSan.
- The existing topic matcher campaign now writes its evolving corpus to `build/fuzz-corpus-topic`; the new engine campaign writes to `build/fuzz-corpus-engine`. The fast CI workflow uploads both directories even when a job fails, with a 30-day retention period. This also retains any minimized crash/regression inputs generated by libFuzzer.
- Source commit: `4133d447ba2474b744c7ca3e978789a86adc6860`. Makefile commit: `6f312a51d0baa47446cedbb31b75d578c1e2a494`. CI/artifact workflow commit: `c35fe2afd1e79f1cc8c3e837a82b9339f356bbbd`.

**Verification status at the time of this update:** the fast-CI run triggered by the final workflow commit is pending. The earlier run for the harness-only commit was superseded/cancelled by the subsequent commits, so no passing result is claimed yet for the new engine-state campaign or artifact upload. The previous full green baseline remains run [53016280557](https://github.com/zharia/HyrxMQ/actions/runs/53016280557), which predates this batch.

### Updated qualification matrix

| Invariant / failure class | New engine-state fuzz coverage | Remaining gap |
|---|---|---|
| Queue accounting and ownership | Invariant checks after each mixed operation; every unacked entry must map to a live consumer attached to that queue | Independent reference model for generated multi-queue operation traces; broaden state-space and run-duration based on CI findings |
| Delivery and settlement | Generated delivery, prefetch, ACK, reject/requeue, cancellation and invalid-tag sequences | Extend model comparison to message ordering and exact expected delivery outcomes, not merely structural invariants |
| Metadata | Generated IDs, payload bytes, header writes and bounded header-count checks | Fuzz raw ABI header-blob decoding and JS UTF-8/BigInt boundary cases separately |
| Routing and topology | Direct/topic/fanout routing, duplicate declarations/bindings and exchange deletion/recreation | Queue deletion and rebinding state sequences need explicit inclusion after their invariants are modelled |
| Memory and runtime failure | ASan/UBSan-enabled engine-state campaign; retained evolving corpus and crash regressions | Allocation-failure injection is still deterministic/native-only; inject failures into fuzzed operation paths where the test allocator can safely control them |
| Reproducibility | Fixed seed, bounded input size/time/RSS and 30-day CI corpus artifact | Record exact Clang/libFuzzer/Node versions and preserve the CI run/artifact reference in the release evidence bundle |

### Remaining HyrxWASM gates

1. Obtain and inspect a complete green fast-CI run containing both fuzz campaigns and the artifact-upload step. Review any crashes, invariant traps, sanitizer findings or corpus growth before treating the batch as passed.
2. Execute the scheduled/manual 250,000-cycle actual-WASM soak. Capture start/end linear-memory size, queue depth, delivery/ACK/reject counters and elapsed time; a fixed-memory result alone is insufficient to establish queue-accounting stability.
3. Add a stateful reference model for generated multi-queue delivery order and settlement outcomes, and include queue deletion/rebinding and raw ABI metadata decoding in targeted fuzz/property tests.
4. Extend lifecycle fault injection to malformed modules, instantiation failures, failed reinitialisation, shutdown after failed init, and repeated recovery while preserving the prior live engine where the API contract promises it.
5. Produce the release evidence bundle: invariant-to-test traceability, exact source revision, compiler and sanitizer versions, Node/WASM runtime version, fixed seeds, CI run URLs and retained corpus artifact identifiers.

The component remains **not fully qualified for production financial messaging** until these gates are closed and reviewed. This statement concerns the current evidence boundary, not the intentional in-memory architecture: persistence, replication, durable commit, cross-instance transport and disaster recovery remain outside HyrxWASM's reliability acceptance scope.


### Verification result for the engine-state fuzz batch

The HyrxWASM job in [fast-CI run 53017837681](https://github.com/zharia/HyrxMQ/actions/runs/53017837681) completed successfully for the new batch:

- Topic matcher fuzz: 50,000 runs.
- Engine-state fuzz: 50,000 runs; libFuzzer reported 943 coverage counters, 4,697 feature edges, a 314-entry corpus (10,842 bytes), and approximately 103 MiB peak RSS in the final campaign log. No invariant trap, crash, ASan finding or UBSan finding was reported.
- The corpus artifact was successfully uploaded: [hyrxwasm-fuzz-corpora-53017837681](https://github.com/zharia/HyrxMQ/actions/runs/53017837681/artifacts/18352030636), artifact ID `18352030636`, 90,208 bytes, 30-day retention.
- The same job also passed the 50,000-cycle actual-WASM smoke (linear memory 1,703,936 bytes after warm-up) and 16 MiB bounded-memory exhaustion/recovery (14 one-MiB allocations, seven reuse allocations, final memory 15,990,784 bytes).

At the time of this entry, the HyrxWASM job was green but the other two full-repository jobs (broker image and Core/router regression) were still running. Therefore this is a successful HyrxWASM qualification batch, **not yet a complete full-repository CI pass**. The new campaign is an invariant-driven stress harness, not a complete independent oracle for all possible message-ordering outcomes.


## Progress update — extended WASM soak and accounting invariants (31 December 2026)

After the engine-state fuzz batch passed, the soak programme was strengthened rather than merely increasing the loop count:

- `wasm_smoke.mjs` now snapshots aggregate statistics immediately before and after the soak and asserts exact deltas: published, delivered and acknowledged must each increase by precisely the configured cycle count; rejected, queue count and consumer count must remain unchanged.
- The test records elapsed runtime and reports the final published/delivered/acknowledged/rejected counters alongside linear-memory size. This makes the 250,000-cycle run useful as an accounting and resource-trend observation, not just an allocation loop.
- The fast CI workflow now executes both the normal 50,000-cycle smoke and a 250,000-cycle actual-WASM extended soak on every qualifying push, followed by the bounded-memory exhaustion/recovery test. The weekly/manual qualification workflow retains its independent 250,000-cycle soak.
- Test change commit: `a7ff33b975218f73ad56a7d27ca255725d453f5a`. CI workflow commit: `5bf0fde30c73ba2dc6209b2b7bd45eea1dfe38bb`.

**Verification pending:** fast-CI run [53018527447](https://github.com/zharia/HyrxMQ/actions/runs/53018527447) was queued at the time of this update. The preceding full-repository run [53017837681](https://github.com/zharia/HyrxMQ/actions/runs/53017837681) completed successfully across all three jobs, validating the engine-state fuzzer and retained corpus upload, but predates these new soak assertions and the per-push 250,000-cycle step. No 250,000-cycle success is claimed until run 53018527447 completes and its logs are inspected.


### Extended-soak execution result

The HyrxWASM job in [run 53018527447](https://github.com/zharia/HyrxMQ/actions/runs/53018527447) passed the new 250,000-cycle extended soak and all other HyrxWASM checks:

- 250,000 cycles completed in 1,458.9 ms.
- Exact per-soak deltas: 250,000 published, 250,000 delivered and 250,000 acknowledged; rejected, queue count and consumer count were unchanged.
- Linear memory was 1,703,936 bytes both after warm-up and after the soak.
- The same job passed the 50,000-cycle smoke, both 50,000-run fuzz campaigns, corpus artifact upload, native tests, ASan/UBSan, raw WASM build and 16 MiB exhaustion/recovery.
- Bounded-memory exhaustion remained contained: 14 one-MiB allocations, seven successful reuse allocations, final linear memory 15,990,784 bytes.

At this point the HyrxWASM job was green, while the broker-image and Core/router jobs in run 53018527447 were still executing. Their result is deliberately not represented as green until GitHub reports completion.


### Full-repository confirmation and published status

Full-repository CI [run 53018527447](https://github.com/zharia/HyrxMQ/actions/runs/53018527447) completed successfully on `5bf0fde30c73ba2dc6209b2b7bd45eea1dfe38bb). All three jobs passed: HyrxWASM, production broker image, and Core/router regression. This confirms the 250,000-cycle soak assertions and the two fuzz campaigns within the same full-repository run. The README has been updated to make this the current completed CI reference and to distinguish the completed gates from the outstanding qualification work (documentation commit `efc4696de92890d1823ab5604458dfb37eb2aa73`).


## Progress update — topology deletion and first-load lifecycle faults (31 December 2026)

A further targeted batch extends the state and lifecycle coverage:

- The engine-state fuzzer now includes queue deletion and recreation. It verifies that deleting a queue removes its consumer ownership and stale exchange bindings, then recreates the queue and explicitly rebinds it to the exchanges that still exist. The invariant checker runs after the transition.
- Exchange deletion/recreation is now a separate fuzz operation that rebuilds topic bindings for all live queues. This distinguishes stale-binding cleanup from queue deletion and exercises both topology mutation directions.
- The JavaScript/WASM smoke now tests failed first-time module loads (HTTP failure and malformed module bytes) on a fresh `HyrxEngine`, verifies that the facade remains uninitialised, and then proves successful recovery. It also exercises repeated shutdown and reinitialisation. The existing active-engine replacement test remains in place.
- Commits: queue/exchange state fuzz `6c8618ea0edb9e9bd5288701d73492cff7cb46c5`, settlement opcode correction `8ef794f01e8b9aba72792d55d628f70da4d2d2b1`, first-load lifecycle recovery `f051509de4bf3cd8850bc8d431dd35cbe69cb4d3`.

**Verification pending:** [run 53019469529](https://github.com/zharia/HyrxMQ/actions/runs/53019469529) is queued for the final source commit. The previous 50,000-run engine-state campaign and 250,000-cycle soak passed run 53018527447, but these newly added topology and first-load lifecycle cases must pass their own CI before they are marked complete.


### Verification result — topology mutation and first-load lifecycle recovery

The HyrxWASM job in [run 53019469529](https://github.com/zharia/HyrxMQ/actions/runs/53019469529) passed with the expanded harness and lifecycle tests:

- Engine-state fuzz: 50,000 runs, 1,038 coverage counters, 4,950 feature edges, 326-entry corpus (9,795 bytes), approximately 103 MiB RSS; no invariant trap, crash, ASan finding or UBSan finding.
- The fuzzed operation set now includes queue deletion/recreation and binding reconstruction, as well as exchange deletion/recreation. The invariant checker remained clean across the campaign.
- Fresh-instance failed HTTP load and malformed-module initialisation, followed by valid recovery, passed. Repeated shutdown and reinitialisation also passed; the active-engine failed-replacement checks remain green.
- Both topic and engine-state corpora were uploaded in artifact [18351993880](https://github.com/zharia/HyrxMQ/actions/runs/53019469529/artifacts/18351993880), 30-day retention.
- The 250,000-cycle soak passed again (1,700.6 ms; exact 250,000 publish/delivery/ACK deltas; 1,703,936-byte stable linear memory); bounded 16 MiB exhaustion/recovery also passed.

The full-repository workflow's broker-image and Core/router jobs were still in progress when this HyrxWASM job evidence was recorded. The final workflow conclusion remains to be checked before recording an all-jobs pass.


### Full-repository confirmation — topology and lifecycle batch

Full-repository CI [run 53019469529](https://github.com/zharia/HyrxMQ/actions/runs/53019469529) completed successfully on source commit `f051509de4bf3cd8850bc8d431dd35cbe69cb4d3`. All three jobs passed: HyrxWASM, production broker image and Core/router regression. The HyrxWASM job therefore confirms the queue deletion/recreation fuzz operation, exchange binding reconstruction, failed first-load recovery and repeated shutdown/reinitialisation tests, in addition to the 50,000-run campaigns and 250,000-cycle soak. The README was synchronised to this evidence in commit `543f7a36ec2e0d81b528fca2f042c6703ea307ea`.

### Revised remaining gates

The following are still open; they are not to be treated as completed merely because the current fuzz and soak campaigns are green:

1. Build an independent stateful reference model that compares expected per-queue message order, ownership, delivery attempts and settlement outcomes against generated engine operation sequences. The current harness checks structural invariants but does not independently predict every operation's expected result.
2. Add targeted fuzz/property tests for raw ABI metadata/header-blob decoding and JavaScript UTF-8/BigInt boundary handling. The JS facade already has deterministic boundary tests; the raw ABI still needs malformed encoded metadata coverage.
3. Broaden lifecycle fault injection to runtime instantiation and resource failures beyond failed HTTP fetch, malformed module bytes and recovery. Include failed replacement while preserving a live engine, repeated shutdown/reinit and cleanup evidence under the supported Node/WASM runtime.
4. Prove longer-run allocator behaviour with mixed-size churn and fragmentation/free-list snapshots, not only the existing 50,000/250,000 message cycles and bounded exhaustion/reuse.
5. Assemble the release evidence bundle: invariant-to-test traceability, exact commit, compiler/libFuzzer/ASan/UBSan versions, Node/WASM runtime version, fixed seeds, CI URLs and corpus artifact IDs.
6. Review and explicitly document the remaining unsupported concurrency model, raw ABI trust boundary, header-exchange semantics and lack of remote networking before any release claim.

The latest full CI pass is evidence of these exact campaigns and revisions. It does not establish production qualification or an absolute absence of crashes.

## Progress update — independent queue reference-model fuzzing (31 December 2026)

The next outstanding assurance gate is now being implemented as a separate differential campaign rather than relying solely on structural invariant checks:

- Added `src/hyrx_wasm/tests/state_model_fuzz.c`. It maintains an independent bounded FIFO/reference state for a queue, up to four consumers, per-consumer prefetch, message IDs, delivery tags, delivery counts, outstanding deliveries and aggregate counters.
- Generated operations include publish at and beyond capacity, consumer creation, prefetch-limited delivery, ACK, reject/requeue, cross-consumer settlement attempts, consumer cancellation, payload/metadata reads and invalid/stale identifiers.
- After every operation, the harness compares engine counters, consumer ownership/outstanding counts, unacked delivery tags, message identity and delivery counts against the independent model. At delivery time it compares the actual payload/message ID with the expected head of the model FIFO. This supplies an oracle for FIFO order and settlement, rather than only checking structural consistency.
- Added `make -C src/hyrx_wasm test-fuzz-model`: 50,000 seeded libFuzzer runs under ASan/UBSan, with a bounded input, timeout and RSS ceiling. Its evolving corpus is retained as a separate CI artifact directory.
- CI now runs topic, engine-state and independent reference-model fuzz campaigns and uploads all three corpora, including minimized crash regressions.
- Commits: harness `79461266cee7deab7134b3a9acfa791d56a17e24`, Makefile target `73df5776187b930325bd8b2fa74fd28d8fd3ce26`, CI/artifact integration `a80a4104175cf86f6d96d86b6e64c982b63259b8`, delivery identity assertion `263906c154bda6d65bca100b1359ad07ead1123c`.

**Verification pending:** the final commit has triggered a new fast-CI run. No passing result is claimed for this new model fuzzer until the independent campaign completes and its logs/artifact are inspected. The previously completed run [53019469529](https://github.com/zharia/HyrxMQ/actions/runs/53019469529) remains the green baseline for the topology/lifecycle batch.


## Qualification update — reference model, raw ABI, allocator churn and release evidence (31 December 2026)

The prior status snapshots above are superseded by the completed qualification evidence in CI [run 53021968723](https://github.com/zharia/HyrxMQ/actions/runs/53021968723), source commit `1750e37fd2c664f45ec1c8e9557f0c5bf4bb8b1e). All three repository jobs passed.

### Completed in this tranche

- Added `tests/state_model_fuzz.c`, an independent single-queue FIFO oracle covering message identity/order, multiple consumers, prefetch, delivery tags, ownership, ACK, reject/requeue, cancellation and accounting. Its 50,000-run seeded ASan/UBSan campaign passed: 731 coverage counters, 3,358 feature edges, 245 corpus entries / 9,706 bytes.
- The first model campaign found a defect in the harness's assumption that its four-consumer model limit was the engine's consumer limit. The harness was corrected to stop generating additional tracked consumers at its own model bound. This was an oracle defect; no engine defect was demonstrated by that failure. The corrected campaign passed.
- Added `tests/metadata_abi_fuzz.c` and `test-fuzz-metadata`. It fuzzes the raw ABI's repeated UTF-8 key-NUL/value-NUL encoding, verifies exact round trips for accepted metadata, checks fail-closed errors and queue immutability for rejected metadata, and proves the instance remains usable after rejection. The 50,000-run campaign passed: 670 coverage counters, 1,067 feature edges, 96 corpus entries / 2,528 bytes.
- CI retains four separate corpora (topic, engine state, reference model and metadata ABI) in [artifact 18351924287](https://github.com/zharia/HyrxMQ/actions/runs/53021968723/artifacts/18351924287), with 30-day retention.
- Extended actual-WASM smoke with 8,192 deterministic mixed-size allocator churn operations per execution, checking live guard patterns and overlap. Added injected host-side `WebAssembly.instantiate` failure tests for both a live engine and a fresh facade.
- Added CI reporting for compiler/linker/runtime versions: Clang 21.1.8, LLD 21.1.8 and Node.js 22.24.0.
- Actual-WASM 250,000-cycle soak passed in 1,840.7 ms with stable 1,638,400-byte linear memory. The 16 MiB exhaustion/recovery test passed (14 one-MiB allocations, seven reuse allocations; 15,990,784-byte final linear memory).
- The complete repository workflow passed: HyrxWASM, production broker image and Core/router regression.

### Invariant-to-evidence traceability

| Assurance claim | Primary evidence |
|---|---|
| FIFO ordering and message identity | `tests/state_model_fuzz.c`, `test-fuzz-model` |
| Consumer ownership, prefetch and outstanding accounting | `tests/state_model_fuzz.c`, `tests/engine_state_fuzz.c`, `tests/wasm_smoke.mjs` |
| ACK/reject/requeue/cancellation behaviour | `tests/state_model_fuzz.c`, native tests, WASM smoke |
| Topic wildcard correctness | `tests/topic_match_fuzz.c`, `test-fuzz` |
| Topology mutation and stale-binding cleanup | `tests/engine_state_fuzz.c`, native tests |
| Metadata parser bounds, UTF-8 and round-trip correctness | `tests/metadata_abi_fuzz.c`, `test-fuzz-metadata`, WASM smoke |
| Allocation rollback and memory safety | native allocation-failure tests, ASan/UBSan, WASM allocator guard/churn tests |
| Bounded-memory exhaustion and recovery | `tests/wasm_exhaustion.mjs`, `test-wasm-exhaustion` |
| Host load/instantiation and lifecycle recovery | `tests/wasm_smoke.mjs` |
| Sustained in-memory accounting and memory stability | 50,000/250,000-cycle actual-WASM smoke and soak |

### Remaining work — explicit exit gates (position at this historical tranche; superseded by the final qualification update below)

1. Extend the independent reference model from one queue to multiple queues, with direct/topic/fanout routing, per-destination FIFO order and all-or-nothing fan-out publication.
2. Run a longer multi-seed allocator churn/soak campaign and expose allocator statistics (live bytes, free bytes, largest free block, free-list block count and linear-memory high-water mark) so fragmentation trends can be assessed rather than inferred from a stable heap size alone.
3. Decide and document whether single-threaded execution is the permanent supported concurrency contract. Until a separate synchronisation design and test programme exists, shared-memory and concurrent callers remain unsupported.
4. Complete the raw ABI trust-boundary review, especially pointer/length validity and memory lifetime assumptions for untrusted hosts. The JS facade's validation must not be mistaken for protection of direct C callers.
5. Conduct final release sign-off against the traceability matrix, including explicit non-goals: persistence, replication, remote transport, cross-instance delivery, idempotency/deduplication and external ledger commit semantics.

**Qualification status:** the current stabilisation tranche is green and reproducible. Production financial-message deployment is not yet signed off; the remaining multi-queue model, longer allocator soak and release-boundary review are the outstanding gates.


## Qualification update — multi-queue oracle and multi-seed allocator campaign (31 December 2026)

That tranche was green in full-repository CI [run 53023543483](https://github.com/zharia/HyrxMQ/actions/runs/53023543483), source commit `912b223f9f6554d5139149bf731c4603a9da601b`. HyrxWASM, production broker image and Core/router regression all passed.

### New completed work

- Added `tests/multi_queue_model_fuzz.c`: an independent two-queue oracle for direct publication, fan-out to both destinations, all-or-nothing fan-out rejection when either queue is full, independent FIFO order and delivery-tag sequences, consumers on different queues, prefetch, ACK/reject/requeue, cancellation and per-queue ownership/accounting.
- Added `test-fuzz-multi-queue-model` to Makefile and CI, with its own retained corpus.
- Multi-queue model campaign: 50,000 seeded ASan/UBSan runs, 829 coverage counters, 3,787 feature edges, 248 corpus entries / 9,923 bytes. No crash, model mismatch, invariant trap or sanitizer finding.
- Expanded allocator churn from one fixed seed to four fixed seeds, each executing 8,192 mixed-size allocate/free operations. Each smoke invocation therefore exercises 32,768 allocator churn operations, with live-allocation guard checks and overlap detection. CI executes both the normal smoke and the 250,000-cycle soak invocation.
- The updated allocator/lifecycle smoke passed, including injected `WebAssembly.instantiate` failure, old-instance preservation, first-load recovery, fragmentation/coalescing and bounded-memory exhaustion.
- The four previous fuzz campaigns remain green. The new five-campaign suite completed 50,000 runs each; all five corpora are retained in [artifact 18354820432](https://github.com/zharia/HyrxMQ/actions/runs/53023543483/artifacts/18354820432) (30-day retention).
- Actual-WASM soak: 250,000 cycles in 1,714.1 ms; stable linear memory 1,638,400 bytes. Bounded 16 MiB exhaustion/recovery passed (14 one-MiB allocations, seven reuse allocations, final linear memory 15,990,784 bytes).
- Toolchain evidence remains recorded: Clang 21.1.8, LLD 21.1.8 and Node.js 22.24.0.

### Current remaining gates (position at this historical tranche; superseded by the final qualification update below)

1. Extend the independent multi-queue oracle to topic routing and dynamic bind/unbind/delete/recreate transitions, plus larger fan-out destination sets. The separate engine-state fuzzer already checks topology mutation structurally.
2. Decide whether the four-seed, 32,768-operation allocator campaign per smoke is sufficient for the target browser-session lifetime. If a longer-lived deployment is intended, add a production-duration soak and explicit free-list telemetry (live bytes, free bytes, largest free block, free-list block count and linear-memory high-water mark).
3. Preserve the single-threaded per-instance contract. Shared-memory WASM, concurrent callers and cross-instance synchronisation remain unsupported and require a separate design before introduction.
4. Complete the raw ABI trust-boundary review. Direct C callers are trusted to supply valid pointers, lengths and memory lifetimes; the JS facade's validation does not harden arbitrary raw-ABI callers.
5. Complete release sign-off against the invariant-to-evidence matrix, preserving explicit non-goals: persistence, replication, remote transport, cross-instance delivery, message-ID uniqueness/deduplication and external ledger commit semantics.

**Status:** all five seeded fuzz campaigns and the current allocator/lifecycle/soak suite pass. The remaining work is now concentrated in broader independent topology modelling and release-boundary sign-off, not basic queue correctness or memory-safety regression.


## Qualification update — dynamic topology model and release-boundary decisions (31 December 2026)

### CI result — passed in full-repository run 53026183944

Added `src/hyrx_wasm/tests/topology_model_fuzz.c`, an independent four-queue topology/routing oracle. Unlike the existing two-queue delivery oracle, this campaign isolates routing and topology semantics and evaluates topic matching independently of the production matcher. It covers:

- Direct, topic and fanout routing across four destinations, including duplicate route matches to one queue.
- Binding creation, duplicate binding rejection, unbinding and absent-binding behaviour.
- Queue deletion/recreation, including loss of queued contents and removal of every binding targeting the deleted queue.
- Exchange deletion/recreation, including removal of stale bindings.
- Capacity checks and all-or-nothing fanout when one or more matched destinations are full.
- Per-operation comparison of queue depths and the complete engine binding set against the independent model.

The Makefile exposes `test-fuzz-topology-model`; Hyrx fast CI runs 50,000 seeded ASan/UBSan executions and retains its corpus. The campaign passed with 659 coverage counters, 3,438 feature edges and 341 corpus entries / 10,822 bytes. The corrected source was qualified in full-repository CI run [53026183944](https://github.com/zharia/HyrxMQ/actions/runs/53026183944), commit `2b937bbbb344de73c54c556968a403886c71a3fa`. All six campaigns passed.

### Raw ABI trust-boundary review

The public header was reviewed by pointer-bearing function class:

| ABI input/output class | Export families | Required caller obligation |
|---|---|---|
| NUL-terminated strings | exchange/queue declaration, bind/unbind/delete/lookup, publish routing key and destination names | Pointer must address a readable, in-bounds NUL-terminated string of permitted length. |
| Pointer plus explicit length | publish payload and encoded metadata headers | Non-null when length is non-zero; the entire range must be readable and remain valid for the call. |
| Output pointer plus capacity | payload/header reads and queue/exchange listing | Writable in-bounds range of the supplied capacity; sufficient capacity must be established from the returned required size where applicable. |
| Fixed-width output pointers | `hyrx_stats` | All six output pointers must be writable and non-null. |
| Allocator pointers | `hyrx_alloc` / `hyrx_free` | Free only a pointer returned by this instance's allocator, exactly once; never pass arbitrary host pointers. |

WASM traps on linear-memory accesses outside the module's bounds; this is not semantic pointer validation. An in-bounds pointer can still refer to the wrong object, an overlapping region, or a string without a terminator. The raw C ABI is therefore trusted-host-only. The JS facade is the supported application-facing boundary and validates strings, lengths, encodings and identifiers before invoking exports. This review does not claim that arbitrary raw C callers are hardened against hostile pointers.

### Concurrency contract decision

ABI 1.x is single-threaded and per-instance. Calls to one engine must not overlap. Shared-memory WASM, worker-shared calls, concurrent mutation and cross-instance synchronisation are unsupported. A future concurrency requirement is a separate architectural and qualification change.

### Allocator soak decision

The current evidence remains four deterministic allocator seeds (32,768 mixed-size operations per smoke invocation), guard/overlap checking, bounded-memory exhaustion/recovery, and the 250,000-cycle actual-WASM operation soak. A longer deployment-duration allocator soak with free-list telemetry is conditional on a defined browser-session lifetime and memory budget. Until those deployment parameters exist, this remains an explicitly conditional deployment gate rather than a fabricated test duration.

### Updated exit gates

1. **CI evidence — complete:** all six 50,000-run campaigns passed; the full-repository run passed all three jobs; six corpora are retained in artifact 18355640740. The topology campaign's observed coverage and corpus metrics are recorded above.
2. **Independent topology model — complete for this envelope:** the four-queue model and both minimized oracle reproducers are committed; no unresolved mismatch remains in the completed campaign.
3. **Deployment envelope — conditional:** define expected browser-session lifetime, memory ceiling and restart policy before deciding whether production-duration allocator telemetry is required.
4. **Release review — remaining:** reconcile the invariant-to-evidence matrix against the complete test suite, raw ABI trust boundary and ABI 1.x single-threaded contract. Production financial-workload sign-off remains separate from software test qualification and must not be inferred from a green CI run.


The first CI attempt (run 53025046806) stopped before compiling HyrxWASM because the newly inserted Makefile recipes contained literal backslash-t characters instead of tab indentation. The job log confirmed GNU Make's `missing separator` at line 77; this was a build-file formatting defect, not a model finding or engine failure. The recipe indentation was corrected, and the final corrected source passed all three jobs in run 53026183944.

The first completed topology-oracle run (CI run 53025408725) passed the existing five fuzz campaigns, then found a false positive in the new oracle at its post-operation binding-set assertion. The minimized input `wCUpKQ==` bound a fanout queue; the engine correctly treats fanout's empty routing key as one binding per queue, while the oracle initially compared that same empty key against four model pattern slots. The oracle now canonicalises fanout to one slot and checks that binding once. The minimized four-byte input is retained as a committed regression seed and will be replayed by every topology campaign. This was a model defect, not evidence of an engine routing defect.

The retained regression seed is the UTF-8-safe equivalent operation sequence `00 25 29 29` (`ACUpKQ==`): its first byte has the same `action % 8 == 0` bind operation as the original minimized input, and the remaining bytes select the same queue/fanout binding. This avoids storing an invalid UTF-8 byte in a text-oriented Git blob while preserving the reproducing operation.

A second topology-oracle failure (CI run 53025860727) was likewise an oracle mismatch, not an engine defect. The fuzzer found that the direct-routing model compared a binding against `direct_keys[]` while the test publisher supplied a key from the separate topic-routing set. The model now publishes direct messages with the direct-key vocabulary it predicts. The minimized two-operation reproducer is retained as a second portable corpus seed (`AAABAQUDAAE=`).

## Final qualification update — six seeded campaigns passed (31 December 2026)

Full-repository CI run [53026183944](https://github.com/zharia/HyrxMQ/actions/runs/53026183944) passed all three jobs on source commit `2b937bbbb344de73c54c556968a403886c71a3fa`.

### Evidence recorded from the completed run

| Campaign | Executions | Coverage counters | Feature edges |
|---|---:|---:|---:|
| Topic matcher | 50,000 | 76 | 358 |
| Engine state | 50,000 | 1,038 | 4,968 |
| Independent single-queue reference model | 50,000 | 731 | 3,256 |
| Independent multi-queue routing/delivery model | 50,000 | 829 | 3,862 |
| Independent dynamic topology/routing model | 50,000 | 659 | 3,438 |
| Raw ABI metadata | 50,000 | 655 | 1,057 |

Total: **300,000 seeded fuzz executions**. All six campaigns passed under ASan/UBSan. The topology model retained 341 corpus entries / 10,822 bytes; all six campaign corpora are retained in [artifact 18355640740](https://github.com/zharia/HyrxMQ/actions/runs/53026183944/artifacts/18355640740), with 30-day retention.

The actual-WASM 50,000-cycle smoke passed in 227.9 ms with 1,638,400 bytes of linear memory. The 250,000-cycle soak passed in 1,059.2 ms with the exact operation/accounting assertions and the same 1,638,400-byte linear-memory footprint. Bounded 16 MiB exhaustion/recovery passed (14 one-MiB allocations, seven reuse allocations; final linear memory 15,990,784 bytes). Native regression, ASan/UBSan, raw WASM build, JS syntax, WASM/JS smoke and all three full-repository CI jobs passed.

### Status of prior gates

- **Independent multi-queue direct/fanout delivery oracle:** passed in the earlier qualification tranche.
- **Independent four-queue dynamic topology/routing oracle:** now passed; the earlier failures were minimized and diagnosed as test-oracle defects, corrected, and preserved as corpus seeds. No engine defect remained.
- **Raw ABI trust-boundary review:** completed and documented by pointer class. The raw C ABI remains trusted-host-only; the JS facade is the supported application boundary.
- **Concurrency contract:** decided for ABI 1.x: single-threaded, per-instance, no overlapping calls or shared-memory concurrency.
- **Allocator duration:** existing four-seed churn, guard/overlap checks, bounded exhaustion/recovery and 250,000-cycle operational soak passed. A longer deployment-duration soak/free-list telemetry remains conditional on a concrete browser-session lifetime and memory budget.
- **Release sign-off:** remains the final engineering gate. Review the invariant-to-evidence matrix and exact supported envelope; do not convert test qualification into a claim of formal verification, crash-free operation, financial compliance or production suitability without the corresponding application and operational controls.

No persistence, replication, remote transport, cross-instance delivery, idempotency/deduplication or external ledger commit semantics were added to the HyrxWASM acceptance scope.


## Failure qualification tranche — raw ABI boundary tests (31 December 2026)

The HyrxWASM actual-WASM smoke suite now exercises additional raw ABI failure paths and verifies that failed operations do not mutate or consume valid state:

- An over-limit `hyrx_init(65537)` request is rejected with `INVALID_ARGUMENT`, while the existing live engine and its queue remain intact.
- Malformed metadata with a missing value terminator and a non-empty payload with a null pointer are rejected; the destination queue depth remains zero.
- A payload read into an undersized buffer returns `BUFFER_TOO_SMALL`; the delivery remains readable through a subsequent correctly sized read.
- An undersized metadata output buffer returns the required size and `BUFFER_TOO_SMALL`; the delivery headers remain intact and readable afterwards.
- Repeated ACK/reject after successful settlement return `INVALID_DELIVERY`; repeated consumer removal returns `NOT_FOUND`.
- Null statistics output pointers return `INVALID_ARGUMENT`; queue-list sizing reports the required capacity and succeeds with a correctly sized buffer.

The first CI attempt identified two test-harness defects, not engine defects: the initial raw string helper encoded a literal backslash-zero rather than a NUL terminator, and the soak's final queue-count assertion did not include the newly created ABI-boundary queue. Both were corrected. The final test suite passed in full-repository [CI run 53029285010](https://github.com/zharia/HyrxMQ/actions/runs/53029285010), commit `b562aa9bec9288c1d5404728fcf17eafbd75a66a`. All three jobs passed. The HyrxWASM job passed native regression, ASan/UBSan, all six 50,000-execution fuzz campaigns, actual WASM/JS smoke (including the new boundary assertions), the 250,000-cycle soak and bounded-memory exhaustion/recovery. Fuzz corpora are retained in [artifact 18355937492](https://github.com/zharia/HyrxMQ/actions/runs/53029285010/artifacts/18355937492).

### Remaining failure-qualification work

| Work package | Current disposition | Remaining acceptance work |
|---|---|---|
| Raw ABI argument validation | Targeted invalid pointer/length combinations, malformed metadata, undersized outputs and stale identifiers now tested. Raw ABI remains trusted-host-only. | Build a per-export argument/return/error matrix for every exported function. Do not fuzz arbitrary hostile pointers: that is outside the raw ABI contract. |
| State-machine coverage | Six seeded campaigns and independent FIFO, multi-queue and dynamic-topology models passed. | Add bounded exhaustive enumeration of small delivery/settlement/cancellation/topology states, with minimized counterexamples retained. |
| Capacity boundaries | Payload wrapper limit, queue capacity failure, allocator exhaustion and bounded-memory recovery are covered. | Exercise exact 16 MiB payload round-trip; saturate the supported 256-queue, 256-exchange and 1,024-consumer limits and verify fail-closed behaviour and state integrity. |
| Lifecycle | Failed fetch, malformed module, injected instantiation failure, failed replacement, repeated shutdown/reinitialisation and recovery are tested. | Specify and test host-level destruction/recreation semantics where a harness can observe them. Abrupt tab/browser process death destroys the in-memory instance; messages are not recoverable and persistence is not promised. |
| Long-duration operation | Four-seed allocator churn, 50,000-cycle smoke, 250,000-cycle soak, memory stability after warm-up and 16 MiB exhaustion/recovery passed. | Deployment-duration soak and free-list telemetry remain conditional on a defined browser-session lifetime and memory budget. |
| Runtime compatibility | Node.js 22.24.0 actual-WASM/JS path passes. | Run the supported browser matrix (Chromium, Firefox and WebKit where targeted) before claiming browser-engine compatibility. |
| Host interruption and concurrency | ABI 1.x is single-threaded and per-instance; overlapping calls/shared-memory WASM are unsupported. No callback/re-entrant host API is part of the present interface. | Keep these as explicit exclusions unless the contract changes; any future concurrency support requires a new design and qualification tranche. |
| Transport/application integration | HyrxWASM is an embedded in-memory engine, not an AMQP/WebSocket/TCP client. | Qualify integration at the separate transport/client and application boundary when that client is selected. External transaction atomicity and business idempotency remain application responsibilities. |

### Release disposition

**Failure qualification is improved, not closed.** The new raw ABI tests passed, but they are not an exhaustive per-export proof. The topology oracle remains bounded to four queues; exact maximum topology and 16 MiB payload round-trip tests remain outstanding. Browser-engine compatibility and deployment-duration soak also remain open.

Do not label HyrxWASM production-ready for financial messaging solely on the strength of these tests. The release decision still requires the supported deployment envelope, completed invariant-to-evidence review, application-level transaction/idempotency design and explicit operational controls. Persistence, replication and remote transport are not added to the component's acceptance scope.


## Maximum-capacity and maximum-payload tranche — implemented, awaiting CI

The next test batch now exercises the configured maxima in the actual WASM/JavaScript runtime:

- Exactly 256 queues are declared; the 257th is rejected with `CAPACITY_EXCEEDED`, and the final accepted queue remains present.
- Exactly 256 exchanges are declared (including the four built-in exchanges); the 257th is rejected with `CAPACITY_EXCEEDED`, and the final accepted exchange remains present.
- Exactly 1,024 bindings are added to one exchange; the next distinct binding is rejected with `CAPACITY_EXCEEDED`. A message using the last accepted binding is then published to verify routing remains intact.
- Exactly 1,024 consumers are registered; the next registration is rejected with `CAPACITY_EXCEEDED`. Queue, exchange and consumer counts are checked after rejection.
- An exact 16 MiB payload is published, delivered, read back and compared byte-for-byte before acknowledgement. This closes the prior gap between wrapper acceptance and actual maximum-size message round-trip.

These checks are committed but are not counted as passed until the corresponding full CI run completes successfully. If the runtime or memory budget makes the exact maximum payload infeasible, the failure must be diagnosed and the supported envelope explicitly revised rather than weakening the assertion silently.


### Immediate follow-on after maximum-capacity tranche

Once the new runtime tests pass, the remaining qualification sequence is:
1. Per-export ABI matrix: record each export's argument classes, preconditions, error/return sentinels and state-preservation assertion; add missing cases in focused batches.
2. Small-state exhaustive enumeration: systematically enumerate bounded delivery, settlement, cancellation and topology transitions against independent reference models.
3. Browser/runtime matrix: select explicit supported browser versions and run the same actual-WASM smoke in Chromium, Firefox and WebKit.
4. Deployment envelope and extended soak: agree session lifetime and memory budget before choosing multi-hour/multi-day duration; capture memory high-water, allocator reuse and fragmentation indicators.
5. Final invariant-to-evidence review and release disposition.


The first CI execution of this tranche reached the actual-WASM smoke and found an assertion error in the test's expected exchange-list length: the ABI's exchange listing intentionally omits the unnamed default exchange. The engine had correctly rejected the 257th total exchange; the test expected 256 visible names rather than 255. The assertion now accounts for the unnamed default while still checking the over-limit error and final named exchange. This was a test expectation correction, not an engine change. The corrected test is pending its next CI execution.


### HyrxWASM maximum-boundary test correction (31 December 2026)

CI run [53031405412](https://github.com/zharia/HyrxMQ/actions/runs/53031405412) failed in the actual-WASM smoke at the final capacity-count assertion. The engine correctly has 256 exchange slots including its unnamed default exchange, while `listExchanges()` intentionally returns only 255 named exchanges. The smoke assertion is corrected to reflect the public listing contract. This is a test-fixture correction, not a change to engine capacity. Maximum-boundary qualification remains pending a green CI run; the exact 16 MiB round-trip and subsequent soak/memory steps were skipped after smoke failed.


## Current qualification update — 31 December 2026

The previous status summary above is historical and is superseded for the current HyrxWASM prerequisite by the [failure qualification record](HYRXWASM_FAILURE_QUALIFICATION.md) and [35-export ABI qualification matrix](HYRXWASM_ABI_QUALIFICATION_MATRIX.md). The ABI matrix now inventories all 35 public exports and defines four implementation batches. The exact maximum topology and 16 MiB payload tests are implemented; CI run [53031779127](https://github.com/zharia/HyrxMQ/actions/runs/53031779127) is the current validation run. The exchange-list test assertion was corrected to distinguish 256 total exchange slots from 255 named entries (the default exchange is unnamed). Do not advance the Chronos Aquarium network integration gate until the HyrxWASM qualification record shows a passing current CI run and the remaining ABI/model/runtime gates have been dispositioned.


### Maximum-boundary qualification passed — 31 December 2026

Full-repository CI [53032013895](https://github.com/zharia/HyrxMQ/actions/runs/53032013895) passed all three jobs. HyrxWASM passed its native and sanitizer suites, six 50,000-execution fuzz campaigns, actual WASM/JS smoke, exact maximum topology and 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery. The Chronos Aquarium network integration gate remains closed pending the remaining ABI-01 through ABI-04 tests, bounded exhaustive state exploration, supported-browser selection/qualification and a deployment session/memory envelope. Refer to [the failure qualification record](HYRXWASM_FAILURE_QUALIFICATION.md) and [the ABI matrix](HYRXWASM_ABI_QUALIFICATION_MATRIX.md) for current evidence and remaining work.


### Raw ABI batches passed — 31 December 2026

The HyrxWASM prerequisite has advanced: ABI-01 through ABI-04 targeted raw-export test batches passed in full CI [53035648013](https://github.com/zharia/HyrxMQ/actions/runs/53035648013). The run also passed the native and sanitizer suites, six seeded fuzz campaigns (300,000 executions), actual WASM/JS smoke, maximum topology, exact 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery. The raw ABI matrix and failure record now document the direct evidence and remaining partitions. Chronos Aquarium integration remains gated on exhaustive state-space qualification, the residual per-export negative/allocation-failure cases, browser support selection and deployment session/memory envelope.


### Bounded state-model qualification — first tranche passed

The first bounded exhaustive delivery-state model passed in full CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624): 1,555 traces up to depth four, with an independent reference model checking queue depth, payload/message identity, delivery count, capacity, settlement, cancellation and accounting. This closes the initial single-queue/single-consumer tranche only. Two-consumer, topology and allocation-failure state exploration remain open as FSM-02 through FSM-04. See [HYRXWASM_EXHAUSTIVE_STATE_MODEL.md](HYRXWASM_EXHAUSTIVE_STATE_MODEL.md).


### Browser compatibility and deployment envelope

A dedicated Playwright job now passes on Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2 in [run 53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607). The HyrxWASM and browser jobs passed, but the unrelated Router job was cancelled during cleanup; do not treat this run as full-repository green. The last complete all-jobs pass is [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624).

The remaining browser qualification is minimum-version and target-device selection. The deployment envelope is now explicit about the product decisions required before sign-off: maximum session duration, memory budget, concurrent instance count, queue/consumer targets, browser support policy and worker/tab ownership. See [HYRXWASM_BROWSER_COMPATIBILITY.md](HYRXWASM_BROWSER_COMPATIBILITY.md) and [HYRXWASM_DEPLOYMENT_ENVELOPE.md](HYRXWASM_DEPLOYMENT_ENVELOPE.md).


### Extended exhaustive model and browser matrix — in progress

FSM-02 now enumerates 16,105 bounded two-consumer traces (depth four) and checks cross-consumer ownership, shared capacity, FIFO, settlement and cancellation redelivery. Its CI result is pending [run 53037985759](https://github.com/zharia/HyrxMQ/actions/runs/53037985759). The Playwright Chromium/Firefox/WebKit job has passed once [run 53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607), but the overall workflow was cancelled in an unrelated repository regression job; current CI repeats the browser job. Chronos integration remains gated on passing FSM-02, FSM-03 topology exploration, FSM-04 failure transitions, residual ABI negative-path tests, and a justified deployment/session memory envelope.


### Full qualification update — 31 December 2026

Full-repository CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209) passed all four jobs, including the Playwright browser matrix and both bounded delivery models (1,555 single-consumer traces and 16,105 two-consumer traces). The Chronos Aquarium integration gate remains closed pending FSM-03 topology exploration, FSM-04 allocation-failure exploration, residual per-export negative/error partitions and deployment-specific session/memory/browser-version decisions. The current status and evidence are maintained in the failure, ABI, state-model, browser and deployment-envelope records.


### Bounded topology model passed — 31 December 2026

FSM-03 passed in full CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163): 2,801 traces up to depth four over queue/exchange declaration, binding, unbinding, publish and deletion. This is a bounded one-queue/one-exchange model; seeded fuzz remains the evidence for larger dynamic topology. FSM-01, FSM-02 and FSM-03 are now passing. FSM-04 deterministic allocation-failure state exploration and the remaining per-export negative/error partitions remain open.


### Latest qualification update — FSM-03B and ABI allocation sweeps passed

Full-repository CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936) passed all four jobs. In addition to the earlier 1,555-trace single-consumer, 16,105-trace two-consumer and 2,801-trace single-queue topology models, the actual-WASM smoke now passes a 16,105-trace two-queue fan-out topology model. The same source batch adds a generated 35-export declaration-to-WASM-surface assertion and deterministic raw ABI allocation-failure sweeps across engine replacement, queue/exchange creation, allocator, direct-queue publish and exchange-routed publish.

The native and sanitizer suites passed (15 tests each), as did six seeded fuzz campaigns (300,000 executions), actual WASM/JS smoke, maximum topology, exact 16 MiB payload, 250,000-cycle soak (1,219.1 ms; 1,900,544 bytes stable post-warm-up linear memory), bounded-memory exhaustion/recovery (15,990,784 bytes; 14 allocations; 7 reuse operations), and the Playwright Chromium 161.0.8219.4 / Firefox 162.0.1 / WebKit 27.2 matrix. Fuzz corpus artifact: [18359968800](https://github.com/zharia/HyrxMQ/actions/runs/53040123936/artifacts/18359968800).

Chronos Aquarium network integration remains deferred. Remaining gates are residual raw-ABI NULL/missing/lifecycle/error partitions; exhaustive models beyond two queues, one direct exchange and one routing key; broader allocation-failure action sequences; minimum browser-version and device selection; and a deployment envelope based on explicit application choices for session duration, memory budget, concurrent instances and worker/tab ownership. HyrxWASM remains in-memory and single-threaded; these tests do not establish persistence, replication, shared-memory concurrency or recovery after instance destruction.


### Raw ABI pointer-position batch passed — 31 December 2026

Full-repository CI [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) passed all four jobs. The actual-WASM smoke now includes ABI-05 pointer-position cases: NULL in every bind/unbind string position; NULL delete/lookup names; NULL prefetch queue name; invalid consumer identities for unregister/ACK/reject; NULL route, payload, destination and non-empty header pointer for both metadata publish families; and NULL payload/header output buffers with valid deliveries. Exact error codes and queue-depth preservation are asserted. The remaining per-export lifecycle and error-precedence partitions are tracked in [HYRXWASM_ABI_QUALIFICATION_MATRIX.md](HYRXWASM_ABI_QUALIFICATION_MATRIX.md).


## Current qualification update — full CI 53042317583 passed

Full-repository CI [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583) completed successfully on commit `770263538d243a898519c70a67e1ef742834e134`; all four jobs passed: Build/Router regression, HyrxWASM native/module build, Chromium/Firefox/WebKit compatibility and persistent broker image.

The two-queue topology model enumerates 16,105 depth-four traces across queue binding/unbinding, shared-exchange publication, queue deletion/redeclaration and exchange deletion/redeclaration. It checks the independent oracle after each operation, including per-queue depth, topology, publication accounting, error outcomes and atomic capacity rejection. The same tranche asserts that all 35 public header-declared ABI functions are present in the compiled WASM export surface.

The current actual-WASM smoke passed 50,000 cycles in 244.2 ms and the 250,000-cycle soak in 1,190.5 ms; linear memory remained at 1,900,544 bytes after warm-up. Bounded exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. Six seeded fuzz campaigns completed 50,000 executions each; corpus artifact [18361832715](https://github.com/zharia/HyrxMQ/actions/runs/53042317583/artifacts/18361832715). Browser compatibility passed the pinned Playwright builds Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.

**The current qualification is materially stronger, but the HyrxWASM release gate is not yet open.** Remaining gates are residual per-export argument/error/lifecycle partitions, broader FSM-04 allocation-failure sequence exploration, a defined deployment session/memory/browser envelope, and final invariant-to-evidence/release review. The raw ABI remains trusted-host-only; ABI 1.x remains single-threaded and per-instance. Browser compatibility evidence does not establish a network AMQP/WSS client or Chronos Aquarium integration. Do not begin that separate network integration until the stabilisation exit criteria and deployment gate are explicitly signed off.


## HyrxWASM prerequisite update — ABI 1.3

The earlier 1.2/35-export status above is historical. The current prerequisite is ABI 1.3 with 39 public exports. Four additive functions preserve AMQP Basic content-header bytes across publish, message cloning and delivery readback. The corresponding 39-export matrix and PI-HW-AMQP-001 record the current implementation and outstanding qualification. Do not treat the new ABI as full AMQP conformance; the semantic facade, protocol state machine and WSS interoperability gates remain open.


### WebSocket binding standards correction

The repository's WSS listener carries AMQP 0-9-1 and therefore uses the custom `hyrx-amqp091` subprotocol. RFC 7395 is XMPP over WebSocket; OASIS AMQP WSB is for AMQP 1.0. The earlier `amqp` subprotocol label was incorrect for this 0-9-1 wire protocol. See [the binding specification](HYRXWASM_AMQP_WEBSOCKET_BINDING.md).
