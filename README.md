# Hyrx / HyrxMQ — semantic messaging substrate and AMQP 0-9-1 broker

**Hyrx** is a general-purpose native messaging substrate written in Mojo. It provides canonical messaging semantics and supports embedded, local, and networked execution without making a broker or wire protocol part of the core abstraction.

**HyrxMQ** is the independently deployable AMQP 0-9-1 broker product built on Hyrx. This repository is the canonical home for both projects: Hyrx is the technology; HyrxMQ is its principal broker product.

The architecture deliberately separates Hyrx Core, embedded APIs, transports, protocol adapters, and the HyrxMQ broker. See the [source component map](docs/COMPONENTS.md) for the purpose and responsibility of each major directory and entry point.

**Project site:** [HyrxMQ](https://hyrxmq.bytemoney.co.za/) · **Technical documentation:** [GitHub Pages](https://zharia.github.io/HyrxMQ/). Hyrx Core must not depend on HyrxMQ, AMQP, SCR, or any application-specific simulation.

Normative product scope: [docs/PROJECT_MANDATE.md](docs/PROJECT_MANDATE.md). Completion path and measurable acceptance gates: [HyrxMQ completion specification](docs/engineering/HYRXMQ_COMPLETION_SPEC_2027-01.md). HyrxMQ is a complete broker with selectable persistence (`disabled`, `memory`, `file`, `rust-wal`); persistence can be disabled explicitly. HyrxWASM embedded execution remains in-memory-only. Repository extraction provenance: [TRANSFER_PROVENANCE.md](TRANSFER_PROVENANCE.md).

## Why Hyrx is innovative

Hyrx is built around a different architectural premise: **messaging semantics should belong to the messaging engine, not to the broker or the wire protocol used to reach it.**

Most messaging deployments expose their capabilities through a broker-centred model. Applications speak a protocol to a server; the broker owns the queues, routing and delivery machinery; and even applications running on the same machine commonly cross a process or network boundary. That model is useful, established and often exactly right. It is not, however, the only useful way to structure messaging infrastructure.

Hyrx separates the messaging engine from the deployment topology. Hyrx Core owns the canonical message model and the semantics of routing, queues, consumers, delivery, acknowledgement, backpressure, ownership and lifecycle. An application can use that engine directly in-process, or reach it through a local or network transport. HyrxMQ is a separately deployable broker assembly built on the same foundation; AMQP 0-9-1 is an interoperability adapter, not the internal definition of what Hyrx is.

That separation creates several important properties:

- **One semantic engine, multiple execution topologies.** Embedded, local-process and networked messaging are different deployment choices, not different messaging models. Moving an application across those boundaries need not mean replacing its underlying messaging semantics.
- **Broker independence.** The core does not require a broker process to exist. Small applications, high-performance components and tightly coupled services can use messaging without paying for an unnecessary network hop or operating an additional service.
- **Protocol independence.** AMQP 0-9-1 gives HyrxMQ access to an established ecosystem of clients and tools, while the core remains free to evolve without making an external protocol its canonical data model.
- **A deliberate boundary between mechanism and product.** Hyrx is reusable infrastructure; HyrxMQ supplies the standalone broker, protocol endpoint, security, management, operational facilities and selectable persistence. The product can grow without turning the core into a broker-specific implementation.
- **Performance treated as an architectural concern.** The project measures routing, scheduling, memory movement, protocol processing and transport separately. Optimisation is constrained by semantic invariants: faster execution must not silently change delivery, ordering, acknowledgement or backpressure.
- **Interoperability tested against real ecosystems.** HyrxMQ has demonstrated AMQP client interoperability with independent Python, Node.js, Java and Go clients. Compatibility is treated as an executable contract, not inferred from protocol vocabulary or documentation.

The innovation is therefore not a claim that queues, brokers, AMQP or message passing have never existed before. It lies in the **composition and boundary design**: a native, reusable messaging substrate that can be embedded or brokered, with transport and protocol adapters around a stable semantic core. This makes a broader range of deployment architectures practical without forcing every application into a broker-first design.

## Why this matters to the world

Messaging is part of the hidden infrastructure of modern life. Financial systems, communications platforms, industrial automation, logistics, scientific computing, cloud services, AI systems and public infrastructure all depend on components exchanging information reliably. Yet the messaging layer is often treated as plumbing: an external service to install, a protocol to conform to, and a performance or operational cost to accept.

Hyrx addresses that infrastructure layer. Its significance is not confined to building another message broker; it is the possibility of making messaging a more composable capability inside software systems.

### More capable software at the edge

Not every useful system has a data centre, a stable network or the resources to operate a fleet of services. Robotics, industrial controllers, scientific instruments, field systems and intermittently connected devices benefit from messaging that can run inside an application and continue to work locally. Hyrx's embedded model is intended to make that possible without requiring a remote broker as a prerequisite.

### Less infrastructure for developers to operate

A broker is valuable when it provides isolation, independent scaling, shared access and operational separation. HyrxMQ supports persistence when required, while allowing operators to disable it for volatile workloads. A broker is needless overhead when an application merely needs structured communication between components in one process. By allowing the same core to be embedded or brokered, Hyrx gives architects a more graduated choice: start in-process, cross a local boundary when isolation is needed, and use a network broker when distribution is justified.

This can reduce deployment complexity, resource consumption and failure surfaces in systems where a separate broker would otherwise be introduced by default. Those benefits are architectural opportunities, not a guarantee that every workload should avoid a broker.

### Greater freedom from infrastructure lock-in

A protocol and a broker are not the same thing. Keeping canonical messaging semantics independent of AMQP means Hyrx can support established interoperability while retaining room for other transports and integrations. Applications should be able to choose infrastructure based on their actual requirements rather than having their internal architecture dictated by one vendor, server or wire format.

### A stronger foundation for distributed and intelligent systems

Modern applications increasingly consist of independently executing services, agents, workers, simulations and devices. Their reliability depends on explicit ownership, bounded queues, flow control, delivery state and well-defined failure behaviour. These are not incidental implementation details; they are the conditions under which complex systems remain comprehensible and controllable.

Hyrx makes those concerns part of the core messaging contract. That foundation is relevant to conventional service architectures as well as emerging agentic, robotic and computational systems. It does not itself provide distributed consensus, orchestration or application intelligence; it provides a messaging substrate on which such systems can be built.

### More accessible infrastructure innovation

A high-performance, independently deployable messaging technology released under Apache-2.0 can be inspected, adapted and integrated without requiring adoption of a proprietary platform. That matters to independent developers, research groups, startups, public institutions and businesses that need control over their infrastructure and the freedom to build locally.

It also matters in regions where compute, connectivity and operational capacity are constrained. An embedded-first option and the ability to scale outward only when needed can be useful in resource-conscious deployments. This is a design opportunity, not a claim that Hyrx has already been deployed at scale in those environments.

### Evidence rather than spectacle

The project treats performance, correctness, interoperability, security and operational readiness as things to demonstrate. Published measurements show strong results in specific Hyrx Core and HyrxMQ workloads, while also recording where other brokers lead and where HyrxMQ still has known gaps. The benchmark tables below are deliberately bounded by their hardware, workload and test methodology.

The wider ambition is consequential, but it should be earned: a messaging substrate that is fast without sacrificing semantics, flexible without becoming incoherent, and open without depending on a single deployment model.

**In short:** Hyrx aims to make messaging a native capability of software, rather than merely a service that software must call. HyrxMQ demonstrates how that capability can also be exposed as a standards-interoperable broker. If that architecture proves itself across more workloads and environments, it can give developers a more efficient, adaptable and independent foundation for building the systems on which the world increasingly relies.

---

## Performance at a glance

<sub>Historical comparative results · 8–15 September 2026 · single AMD Ryzen 5 3600 host; latest optimisation profile follows.</sub>

Hyrx and HyrxMQ have been measured at two distinct levels. **Hyrx Core** is measured as an in-process messaging engine and across its transports; **HyrxMQ** is measured as a standalone AMQP 0-9-1 broker against RabbitMQ and LavinMQ. These are different workloads and must not be conflated.

### Hyrx Core — embedded and transport performance

| Path / workload | Throughput | p50 latency |
|---|---:|---:|
| **Embedded Core** · 64 B publish → route → consume → ack | **716,765 msg/s** | **1.00 µs** |
| Embedded Core · 256 B | 276,073 msg/s | 2.38 µs |
| Embedded Core · 1 KiB | 85,005 msg/s | 7.29 µs |
| Embedded Core · 64 KiB | 1,376 msg/s | 465.25 µs |

**256 B transport matrix** — same serialized publish → route → consume → ack cycle:

| Execution path | Throughput | p50 latency |
|---|---:|---:|
| Direct / embedded | **280,144 msg/s** | **3.36 µs** |
| Unix-domain socket (UDS) | 117,943 msg/s | 8.21 µs |
| Hyrx TCP | 67,460 msg/s | 14.28 µs |
| AMQP over TCP | 40,094 msg/s | 23.27 µs |

The transport matrix shows the cost of crossing process and protocol boundaries. UDS is approximately **2.4×** the p50 latency of the direct path; TCP is approximately **4.3×**; AMQP/TCP is approximately **6.9×**. These are single-run historical measurements, not a current hardware-independent guarantee. The direct benchmark also exhibited material run-to-run variation; see the methodology and variance notes in the linked report.

### HyrxMQ — three-broker comparison

<sub>HyrxMQ vs RabbitMQ 4.x vs LavinMQ · 15 September 2026 · full benchmark</sub>

| Headline metric | HyrxMQ result |
|---|---:|
| **Throughput cells measured** | **80** |
| **Cells won by HyrxMQ** | **50 / 80 (62.5%)** |
| Publish · 64 B · 32 connections | **676,490 msg/s** |
| Publish · 1 KiB · 32 connections | **592,326 msg/s** |
| Publish/get · 16 KiB · 16 connections | **24,710 msg/s** |
| Publisher confirms · 1 KiB · 32 connections | **25,637 msg/s** |

**Geometric-mean normalised score** — lower is faster; each cell is normalised against that cell's fastest broker:

| Workload | HyrxMQ | RabbitMQ | LavinMQ | Workload leader |
|---|---:|---:|---:|---|
| Publish · 25 cells | **1.046** | 1.160 | 1.434 | HyrxMQ |
| Publish/get · 25 cells | **1.043** | 1.301 | 7.529 | HyrxMQ |
| Publisher confirms · 25 cells | **1.006** | 1.212 | 45.159 | HyrxMQ |
| Fan-out · 5 cells | 1.192 | 1.597 | **1.000** | LavinMQ |

HyrxMQ led the publish, publish/get and publisher-confirm workload groups; **LavinMQ led fan-out**. The result is not a blanket win across every workload or payload.

**Test conditions:** all three brokers ran in Docker on the same host and user-defined bridge, with equal 4-CPU / 2-GiB container limits. One compiled Go client drove all brokers; seven rotated repetitions were run per cell and medians reported. The report includes primary and clean medians, all 80 cells, host signature, image digests, and fairness qualifications.

**Interpretation and limits:** this is a single-host, closed-loop AMQP broker comparison. It does not establish cross-machine performance, open-loop producer capacity, durable-message throughput, cluster performance, or a universal ranking. The benchmark's fan-out results are a meaningful counterexample to any claim that HyrxMQ wins every workload.

### Reproduce and inspect

- [Full three-broker report — methodology, all 80 cells and raw-result reference](benchmarks/perf/three_broker/REPORT_FINAL2.md)
- [Hyrx Core direct and transport benchmark results](program-increments/v0.0.1-alpha/milestones/0003_phase-1-7-audit/reports/benchmarks.md)
- [Performance benchmark index and fairness contract](benchmarks/perf/README.md)
- [Performance architecture and optimisation priorities](docs/PERFORMANCE.md)
- [Thresholded broker performance certification](benchmarks/certification/README.md)

The figures above are **measured historical baselines**, not release guarantees. Hyrx Core transport benchmarks, the three-broker comparison, and thresholded certification are separate test programmes; passing one does not imply passing the others. Every new headline should be accompanied by a dated report, source revision, host signature, reproducible command and raw results.

### Previous full comparative profile — source 1702fad

The latest optimisation profile measured HyrxWASM ABI 1.7 (43 exports) and
HyrxMQ on AMD EPYC 9V45 / four logical CPUs, with Node 24.24.0, Python 3.14.4,
Mojo 1.0.0, RabbitMQ 4.4.2 and Pika 1.4.4. Tested code revision:
`1702fad69325ca99a955b9e14a5a887494a5b03d`. The exact-head performance run
[#30](https://github.com/zharia/HyrxMQ/actions/runs/53254443396) passed its
21 workflow steps; the full machine-readable evidence is in
[artifact 18452508107](https://github.com/zharia/HyrxMQ/actions/runs/53254443396/artifacts/18452508107).

**HyrxWASM embedded measurements (operations/s):**

| Payload | Raw WASM ABI | AMQP semantic facade | Facade p50 |
|---:|---:|---:|---:|
| 64 B | 287,448 | 122,109 | 7.652 µs |
| 256 B | 306,014 | 117,774 | 7.812 µs |
| 1 KiB | 294,502 | 113,351 | 8.162 µs |
| 4 KiB | 267,825 | 103,378 | 8.914 µs |
| 64 KiB | 54,133 | 35,521 | 23.154 µs |

The AMQP facade is 1.52–2.60× slower than the raw ABI across these samples;
that difference includes semantic validation, marshalling, envelope/header
work, delivery materialisation and settlement. WASM linear memory did not
grow during any sample. The generated module was 54,944 bytes and
instantiate-plus-initialise measured 153.538 ms.

**HyrxMQ broker / RabbitMQ fair pair:** with the same Pika client, Docker-
published TCP path, five repetitions and body verification, HyrxMQ achieved
a 1.054 geometric throughput factor, a 0.985 p50 latency factor, and composite
`R=1.020` (rep-aligned 95% CI [1.014, 1.023]). This is a modest ~2% composite
advantage on a closed-loop, one-connection workload, not proof of open-loop
capacity, concurrent scaling, durability or production readiness.

The prior run #30 plaintext certification and soak passed on that earlier
source. The later full run [#43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492)
now closes the fast-path revision's gates: certification 10/10, including
AMQP/TCP TLS at 6.79% overhead / 0.9321 throughput ratio; fresh 3,600-second
soak at 100 operations/s with zero errors, 0% RSS growth, one FD growth and
-2.09% p99 drift; and live WSS 8/8. The same-runner five-cell comparison has
zero strict capture issues and a PASS non-regression result (R 0.983 -> 0.955,
delta -0.028 within +/-0.10). The lower current R is below RabbitMQ parity and
is not presented as a performance win. The run #39 result (9.82% TLS overhead)
is retained as an earlier TLS pass, superseded by #43's stronger full-profile
evidence. Production mTLS defaults remain unchanged.

For component responsibilities, build/test entry points and benchmark
interpretation, see [the component map](docs/COMPONENTS.md),
[the current performance report](docs/engineering/HYRXWASM_VS_HYRXMQ_PERFORMANCE.md),
[PI-HW-PERF-001](program-increments/hyrxwasm-vs-hyrxmq-performance/PROGRAM_INCREMENT.md),
and the [benchmark methodology](benchmarks/perf/README.md).

### Post-profile implementation and exact-head verification — 2 January 2027

The performance table above remains the measured result for source
`1702fad69325ca99a955b9e14a5a887494a5b03d`; it must not be represented as a
measurement of later optimisations. Subsequent code revision
`5b58a86c4d184835c2f53859b81327aa2b550af7` adds a guarded fast path for
binary publishes to the default exchange with empty Basic properties,
reuses the canonical 14-byte AMQP Basic header, avoids empty-header temporary
allocations, and adds parity tests. It also contains the TLS certification
repair, fail-closed incomplete state and same-host comparator corrections.

Exact-head tests for `5b58a86` passed: HyrxWASM/AMQP Node suite **83/83**;
WASM smoke **50,000/50,000** and **250,000/250,000** cycles; Chromium,
Firefox and WebKit compatibility **11/11**; fast CI **94/94 steps** across
four jobs; semantic differential passed; restart/reconnect **12/12**;
multi-client interoperability passed; and Kubernetes lifecycle passed on
v1.36.8, v1.37.0 and v1.38.0 (one expected kind node-image build skip on
v1.36.8 and v1.37.0). The 10,000-operation, 256-byte embedded AMQP probe
reported 61,086 operations/s, p50 15.768 µs and p95 23.799 µs with no WASM
linear-memory growth. These are smoke/probe figures, not yet a replacement
for the full comparative profile above.

The follow-up full profiles exposed orchestration defects, not product
failures. Runs [#41](https://github.com/zharia/HyrxMQ/actions/runs/53276953190)
and [#42](https://github.com/zharia/HyrxMQ/actions/runs/53277910151) were
cancelled during UDS/transport measurement because the workflow used
`cancel-in-progress: true`; README/report edits also matched its broad path
filter. The UDS runner has since been reordered to build the listener before
the clean-worktree preflight, and the WSS probe has an explicit canonical
listener-build prerequisite.

Workflow commit [20da956](https://github.com/zharia/HyrxMQ/commit/20da956a64638c28a48a3b351361bb559bec62a2)
now prevents cancellation of in-flight profiles and excludes documentation-
only edits from the expensive profile triggers. It also runs certification
tests and the one-hour soak independently of earlier measurement failures.
Run [#43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492) has
completed the paired broker matrix and its baseline step, and is running the
fresh certification/3,600-second soak. Its baseline comparison is provisional:
it used the previous comparator, which could return success when some rows
were INCONCLUSIVE. The strict comparator is committed in
[d0bb824](https://github.com/zharia/HyrxMQ/commit/d0bb82464b8a5a5b8a2e6f840e678769966b731b);
it requires all five cells, six throughput sizes with five repetitions each,
and a 256-byte p99 latency sample per cell, and returns exit 2 for missing
data. Strict-gate run [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558)
has passed its paired-matrix, fail-closed test and strict same-runner baseline
comparison steps. Its separate certification/soak stage is now running.
Run #43 has already completed with 24/24 steps passing, including a fresh
3,600-second soak and WSS probe; its two captures also pass the final strict
completeness rules on independent recheck (zero issues). Runs #45–#47 were
superseded while pending and are not acceptance evidence. Run #48 is an
additional exact-workflow confirmation, not an unresolved acceptance item.

## Current development status (v0.0.5)

- **Baseline:** v0.0.4 is signed off. The v0.0.5 work-in-progress is tracked in the roadmap below; CI evidence is linked per completed milestone.
- **Latest fast CI:** [run #1208](https://github.com/zharia/HyrxMQ/actions/runs/53283963503) passed all five jobs: broker image 16/16, Chromium/Firefox/WebKit compatibility 11/11, Build/Router regression 40/40, native/WASM 27/27 and dashboard build 11/11 (105 successful steps total).
- **External interop:** Pika, Node `amqplib`, RabbitMQ Java and Go
  `amqp091-go` pass the advertised first-release feature subset, including
  publish/consume/get/ack, QoS/prefetch, multiple consumers, nack/reject
  requeue, transactions, publisher confirms/mandatory returns where
  supported, heartbeat liveness, TLS/mTLS and in-flight redelivery after
  connection loss. See the
  [M6.1 client matrix report](program-increments/v0.0.5/reports/M6.1_CLIENT_INTEROP_BASELINE.md)
  and [machine-readable feature matrix](program-increments/v0.0.5/reports/interop_client_feature_matrix.json).
  The latest live qualification is [multi-client run #620](https://github.com/zharia/HyrxMQ/actions/runs/53283963584), which passed all 35 steps across Pika, Node, Java and Go lifecycle/recovery checks.
- **Restart/reconnect:** Pika passed ten broker-replacement cycles; Node,
  Java and Go each passed three. All four clients also passed connection-only
  loss with unacknowledged delivery redelivery. Automatic client-library
  recovery, concurrent-publisher global ordering and ambiguous-ack
  idempotence remain NOT PROVEN and are not advertised. See the
  [M6.2 report](program-increments/v0.0.5/reports/M6.2_RESTART_RECONNECT_CHURN.md)
  and latest [restart/reconnect run #508](https://github.com/zharia/HyrxMQ/actions/runs/53283963502), which passed 12/12 steps.
- **TCP TLS/mTLS:** TLS 1.3 and AMQP over TLS are qualified. OpenSSL-backed
  verification rejects missing and untrusted client certificates. Explicit
  expired client/server certificate rejection passed in [fast CI #700](https://github.com/zharia/HyrxMQ/actions/runs/53191934523). HyrxMQ
  contains no custom certificate verifier. TLS connections use the serial TCP
  serving path; plaintext TCP remains event-driven.
- **TLS performance:** paired plaintext/TLS measurements report throughput
  and p50/p95 latency deltas. The recorded hosted-runner sample measured
  22.20% lower TLS throughput and 37.04% higher p50 latency; this is a
  bounded baseline, not a production-host capacity claim.
- **Heartbeat liveness:** event-driven TCP and UDS close negotiated silent
  peers after two heartbeat intervals; live Docker qualification is recorded
  in the v0.0.5 reports. Latest Kubernetes lifecycle run [#518](https://github.com/zharia/HyrxMQ/actions/runs/53283963524) passed v1.36.8 (15 steps plus one expected image-build skip), v1.37.0 (15 plus one expected skip) and v1.38.0 (16/16).
- **Configuration:** versioned `config_version = 1` files, deterministic
  environment overrides and a no-bind `hyrxmq-listen config validate`
  command are implemented. The end-to-end validation probe is wired into
  [fast CI #700](https://github.com/zharia/HyrxMQ/actions/runs/53191934523);
  configuration acceptance, including live-listener port precedence, passed in
  [fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430).
  The versioned file overrides a positional port, while explicit
  `HYRXMQ_PORT` overrides both. The refined regression harness also passed in
  [fast CI #707](https://github.com/zharia/HyrxMQ/actions/runs/53193330768).
- **Broker state model:** HyrxMQ supports volatile operation and persistent journal backends. Persistence defaults to `disabled` and can be enabled with `HYRXMQ_STORAGE_MODE=file` or `rust-wal` plus `HYRXMQ_STORAGE_PATH`; see [persistence](docs/PERSISTENCE.md). Startup logs state the effective mode. HyrxWASM embedded execution is separately in-memory-only.
- **Performance:** see the benchmark dashboard above for separate Hyrx Core and HyrxMQ results, methodology and limitations.
- **Kubernetes:** manifests validated live on kind (probes, rollout,
  graceful termination exit 0) on all three supported kind versions in
  [lifecycle run #516](https://github.com/zharia/HyrxMQ/actions/runs/53281781772).

Canonical engineering state: `CHANGELOG.md`, `RELEASE_NOTES.md` and
`program-increments/v0.0.4/reports/V0.0.4_SIGNOFF.md`.

## Roadmap



HyrxWASM exposes an embedded in-memory AMQP-semantic API to web applications without TCP or a broker process, and a browser-compatible AMQP 0-9-1 client over the custom `hyrx-amqp091` WSS binding. Both modes, their distinct execution responsibilities and explicit embedded exclusions are recorded in [PI-HW-AMQP-001](program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md), the [product profile](docs/engineering/HYRXWASM_AMQP_PROFILE.md) and the [package guide](src/hyrx_wasm/README.md). The remote WSS client is not RFC 7395 or AMQP 1.0.

The v0.0.5 engineering backlog is tracked in
[`program-increments/v0.0.5/ROADMAP.md`](program-increments/v0.0.5/ROADMAP.md).
The dependency-ordered path to the first production release is defined in
[`docs/PRODUCTION_RELEASE_PATH.md`](docs/PRODUCTION_RELEASE_PATH.md), with
mandatory gates for in-memory correctness, security, operations, interoperability,
capacity, deployment and release certification. Persistence is a supported product capability; backend-specific durability and recovery guarantees must be qualified before release. The proposed bounded
deployment target and verified manifest mismatches are recorded in
[`docs/PRODUCTION_DEPLOYMENT_PROFILE.md`](docs/PRODUCTION_DEPLOYMENT_PROFILE.md). v0.0.5 completion is not
itself production sign-off; benchmark parity and multi-core serving are
evaluated against the declared production capacity envelope.

## Development and CI

The repository uses `main` for stable, significant or completed
milestones, and durable, explicitly defined workstream branches for ongoing
development (including `development` and named specialist workstreams).
Feature work is committed directly to its owning workstream branch: do not
create temporary per-feature, per-fix, per-task or per-agent branches.
Intermediate work remains on its workstream branch; only significant or
completed, appropriately verified work is promoted to `main`. Routine feature
pull requests are not part of the workflow. See
[`docs/engineering/BRANCHING_AND_CI.md`](docs/engineering/BRANCHING_AND_CI.md).

GitHub Actions separates fast per-push checks (Core and broker builds plus the
Router regression suite) from the partitioned full qualification matrix
(run on RC pushes, weekly and on demand). Benchmarks requiring controlled
measurement remain a separate performance qualification activity.

## What HyrxMQ implements

- AMQP 0-9-1: connection/channel lifecycle, exchange/queue declare+bind, publish,
  multiple independent consumers per connection, get, ack/nack/reject (incl. bulk + requeue), QoS/prefetch, publisher
  confirms, transactions, TTL, dead-letter, x-max-length, x-expires,
  exchange-to-exchange, headers exchange matching (x-match all/any), `frame_max`
  / `channel_max` negotiation
- Security: SASL PLAIN, per-user vhost + ACLs (configure/write/read), auth
  failure rate limiting, OpenSSL-backed TLS/mTLS via Flare, `HYRXMQ_USERS` configuration
- Transports: TCP (+ optional TLS), UDS (incl. abstract namespace), WSS
- Persistence disabled by default: queues, exchanges, messages and delivery state are volatile and process-lifetime-bound unless a supported persistent backend is explicitly selected and qualified.
- Operations: Prometheus/JSON snapshot exporters, fixed-bucket latency
  histograms, structured JSON stdout logging, severity filtering, conservative
  secret redaction and connection-scoped correlation across lifecycle,
  protocol-method and selected broker-operation records. Container runtime or
  journald owns log retention/rotation. The standalone `hyrxmq-listen`
  process does not expose an HTTP management API. The optional, separate
  `hyrxmq-web` companion application embeds its own broker and AMQP listener
  and serves read-only HTTP management endpoints (`/health`, `/ready`,
  `/stats`, `/queues`, `/exchanges`) on `HYRXMQ_WEB_PORT`; it is not an
  endpoint on the standalone listener and does not expose a Prometheus
  `/metrics` route.
- Resource governance: message/queue/exchange/channel/connection/memory limits,
  connection idle timeout, per-connection backpressure

## What HyrxMQ does NOT implement

- TLS serving through the event-driven reactor (TLS currently uses the serial TCP path)
- Concurrent transport tiers in one process (UDS *or* TCP at a time)
- Distributed clustering (explicit non-goal; Kubernetes is the orchestration substrate)

## Quick start

### Run the standalone broker with Docker

The container listens on AMQP port `5672` and requires an explicitly supplied credential table. The built-in development `admin/password` credentials are rejected. The development convenience task publishes it on host port `5673` to avoid colliding with a local RabbitMQ instance. HyrxMQ persistence is disabled by default. Enable a supported backend and mount durable storage when restart recovery is required; see the persistence and Kubernetes guides.

```sh
pixi run docker-build
export HYRXMQ_USERS='hyrxmq:<strong-password>'
pixi run docker-run
docker logs -f hyrxmq
```

Connect an AMQP 0-9-1 client to `amqp://localhost:5673` (host port 5673 maps to container port 5672). Persistence is disabled by default; enable and qualify a supported backend when restart recovery is required.

```sh
pixi run docker-stop
```


### Build locally

```sh
pixi run hyrxmq-listen     # build the standalone listener binary
pixi run hyrxmq-web        # build the web dashboard + embedded broker
```

### Development checks and benchmarks

```sh
pixi run test
bash benchmarks/perf/three_broker/run_three_broker.sh
```

## Repository shape

```text
.
├── README.md
├── docs/               # design, engineering gates, semantic invariants
│   └── engineering/    # architecture, gate records, measurements and assessments
├── src/hyrx/           # Hyrx core, transports, AMQP adapter
├── src/hyrx_wasm/      # embedded C/WASM engine and JavaScript binding
├── src/hyrxmq/         # broker product (config, listener, service, status)
├── src/hyrxmq_web/     # browser management surface and frontend
├── tests/phase0..10/    # phase test suites
├── tests/integration/   # end-to-end transport tests
├── benchmarks/          # performance harnesses, certification and broker comparisons
├── scripts/interop/     # external client proofs (pika, Node, Java, Go, TLS)
├── k8s/                 # Kubernetes manifests
└── program-increments/  # scoped programmes, milestones and acceptance evidence
```

## Naming

- **Hyrx** — native messaging technology/core.
- **HyrxMQ** — standalone broker product/runtime.
- `hyrxmq` — standalone service/binary naming.

Hyrx Core must remain independent of HyrxMQ and independent of any simulation.

## Evidence rule

If a toolchain feature, API, protocol behavior, optimization, or compatibility
claim has not been demonstrated in the current environment, record it as
`NOT PROVEN`.

Do not replace missing evidence with assumptions.


## Semantics-preserving remediation

The current defect and hardening programme is documented in [the Hyrx Core Semantics-Preserving Defect Remediation Plan](docs/engineering/SEMANTICS_PRESERVING_REMEDIATION_PLAN.md). It preserves owned-message delivery, queue/ack ownership, fan-out isolation and the protocol-independent Core boundary. Producer-visible ownership, error results, queue deletion and ordering require explicit decisions and compatibility tests.


## HyrxWASM AMQP profile qualification

**PI-HW-AMQP-001 is complete (9/9 milestones).** Final fast CI [#1166](https://github.com/zharia/HyrxMQ/actions/runs/53235128979) passed all four jobs on the final documentation head. The qualification includes 80/80 canonical semantic tests, native regression, ASan/UBSan, six seeded fuzz campaigns, actual-WASM 250,000-cycle soak and bounded memory exhaustion/recovery, Chromium/Firefox/WebKit compatibility, broker-image qualification, Build/Router regression and 8/8 live WSS probes. Final-head multi-client interoperability #583, Kubernetes lifecycle #481 and restart/reconnect #471 also passed.

The 48-row declared profile is fully dispositioned (45 implemented subsets, 2 profile decisions, 1 explicit exclusion, 0 unverified). This is not a claim of blanket AMQP 0-9-1 broker conformance. Embedded persistence, no-local, arbitrary argument-table and atomic transaction exclusions remain explicit. See [the PI record](program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md), [conformance assessment](docs/engineering/HYRXWASM_AMQP_CONFORMANCE.md), [performance evidence](docs/engineering/HYRXWASM_AMQP_PERFORMANCE_BASELINE.md) and [public profile](public/AMQP_0_9_1.md). The `hyrx-wasm` 0.2.0 package remains source-prepared and unpublished pending separate release-owner approval.


Final-main confirmation: commit `b8a333c4586de693f2f05ec4f346018de8171218` passed Hyrx fast CI #1168, multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473. PI-HW-AMQP-001 remains complete at 9/9 milestones; the package is source-prepared and unpublished.


### AMQP/TCP TLS certification and frontend closure — 2 January 2027

The corrected AMQP/TCP TLS certification has now been measured on source
`675ba22d52782486e15a71037353e66e92ab6a04`, which includes the guarded
HyrxWASM publish optimisation from `5b58a86`. Performance profile run
[#39](https://github.com/zharia/HyrxMQ/actions/runs/53273903310) recorded
**10/10 certification checks passing**. For 1 KiB messages, plaintext
throughput was 10,790.0 msg/s and TLS throughput 9,730.0 msg/s: **9.82% TLS
overhead**, throughput ratio **0.9018**. Both are inside the configured
maximum 60% overhead and minimum 0.50 throughput ratio. TLS is explicitly
server-authenticated for this disposable benchmark process; production mTLS
defaults remain unchanged. See the [certification report and artifact](https://github.com/zharia/HyrxMQ/actions/runs/53273903310).

Run #39 was superseded during its one-hour soak and its old same-host result
was invalidated by an incomplete historical Docker TCP baseline. Those
outstanding conditions were subsequently closed by run #43: 3,600-second
soak PASS and a complete same-runner comparison against the immediate
pre-optimisation revision `0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`.
Both captures pass the strict completeness/body/host checks with zero issues;
the non-regression gate passes at R 0.983 -> 0.955 (delta -0.028, limit
+/-0.10). See run #43 and artifact 18461690204 above.

The web dashboard is now part of fast CI. Its dependency lockfile was
security-updated and persisted after successful validation: Vite **8.4.6**,
`source-map-js` **1.3.0**, `npm audit --audit-level=high` **0 vulnerabilities**,
Oxlint **0 warnings / 0 errors**, and TypeScript/Vite production build passed.
The dashboard now distinguishes the HTTP management address from the AMQP
listener port and no longer fabricates per-connection rows or channel counts.


### Partial fast-path measurement retained from run #41

The cancelled [run #41](https://github.com/zharia/HyrxMQ/actions/runs/53276953190)
still retained a complete five-payload WASM matrix and an 8/8 WSS probe in
[artifact 18456354713](https://github.com/zharia/HyrxMQ/actions/runs/53276953190/artifacts/18456354713).
On an Intel Xeon 6975P-C / four-logical-CPU runner, raw ABI rates were
292.4k–292.6k ops/s at 64–256 B, 278.3k at 1 KiB, 253.7k at 4 KiB and
61.2k at 64 KiB. The AMQP facade measured 143.4k, 139.4k, 130.6k, 112.6k and
29.9k ops/s respectively, with zero WASM linear-memory growth during each
sample. The same artifact records a 2,438 ops/s WSS probe (p50 0.404 ms,
p95 0.537 ms). These are partial per-host results, not a full broker matrix,
a regression verdict or a like-for-like improvement over run #30.


The strict same-runner comparison now additionally checks the harness's
`all_verified=true` flag for every cell/payload. A body mismatch is an
INCONCLUSIVE result, not a throughput datapoint. Incomplete captures produce
a machine-readable report with the missing/failed requirements and host
signatures, then exit 2.

### Latest full profile and accepted evidence — run #43, 2 January 2027

The latest complete profile is [run #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492), source `cca902cc7ba1478c8a0bf1be60a8b939572f942a`. It passed **24/24 workflow steps**. Full raw bundle: [artifact 18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204).

**Embedded HyrxWASM ABI 1.7 and AMQP facade:**

| Payload | Raw ABI ops/s | AMQP facade ops/s | Facade p50 |
|---:|---:|---:|---:|
| 64 B | 289,406 | 144,765 | 6.118 µs |
| 256 B | 292,074 | 139,895 | 6.251 µs |
| 1 KiB | 278,310 | 132,488 | 6.616 µs |
| 4 KiB | 253,389 | 115,189 | 7.684 µs |
| 64 KiB | 61,280 | 29,908 | 27.977 µs |

The module was 54,944 bytes; instantiate plus initialise was 58.082 ms. WASM linear memory did not grow during any individual payload-size sample. The facade/raw rate ratio was about 2.00–2.20x. This is the remaining embedded semantic/marshalling optimisation target; the JavaScript facade remains the supported application boundary.

**Native HyrxMQ:** 1,319,495 / 1,113,023 / 476,900 / 145,058 / 9,653 operations/s at 64 B / 256 B / 1 KiB / 4 KiB / 64 KiB respectively. Median cycle latency ranged from 432 ns to 535 ns. This in-process workload is not directly comparable with networked AMQP throughput.

**Same-runner broker regression gate:** the five cells, six payload sizes and five repetitions per cell/size completed; every message body was verified. Both baseline and current captures passed the current strict completeness contract with zero issues and no host-signature mismatch. The same-host rating changed from **R=0.983** to **R=0.955** (delta **-0.028**, accepted threshold +/-0.10; current rep-aligned 95% CI [0.9521, 0.9613]). All 28 Hyrx-gated throughput/p99 rows passed. This is a non-regression result, not a performance win: R=0.955 remains below RabbitMQ parity for this closed-loop, single-connection workload.

**Certification:** 10/10 threshold checks PASS. At 1 KiB, plaintext throughput was 9,765.3 msg/s and server-authenticated TLS 9,102.2 msg/s: **6.79% TLS overhead**, ratio **0.9321**. 64 KiB throughput was 5,723.9 msg/s; 1 MiB was 559.1 msg/s. p99 was 0.144 / 0.2044 / 1.9882 ms for 1 KiB / 64 KiB / 1 MiB; p99.9 at 1 KiB was 0.3179 ms; measured memory was 32 bytes/message. Production mTLS defaults remain unchanged.

**Fresh soak:** 3,600 seconds at 100 operations/s with 1 KiB payload; 360,000 measured latency operations, zero errors and broker alive at completion. Across 721 samples, RSS remained 175,952 KiB (0% growth); file descriptors ranged from 8 to 9 (growth 1); p99 improved from 0.8898 ms to 0.8712 ms (-2.09%). All soak gates passed.

**Live WSS:** 8/8 checks passed; 100 256-byte publish/get/ack cycles at 3,565 ops/s, p50 0.224 ms, p95 0.428 ms, including trust/hostname rejection, Origin allowlist and Chromium round-trip checks.

The earlier strict-comparator CI run [#48](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) passed its same-host comparison and 10/10 certification checks but failed the one-hour soak at 25.2722% p99 degradation against the 25.0% maximum. The later [performance profile #68](https://github.com/zharia/HyrxMQ/actions/runs/53294071110) passed 10/10 certification checks, its same-host comparison, and the full one-hour soak (p99 degradation 0.0531%, RSS growth 0%, FD growth 1, 360,000 operations, zero errors). Run #68 is 34 commits behind the current product qualification source, so it is the latest diagnostic result, not exact-current-source acceptance. See the [run #68 review](program-increments/v0.0.5/reports/M1.2_RUN68_PERFORMANCE_REVIEW.md) and [run #48 review](program-increments/v0.0.5/reports/M1.2_RUN48_PERFORMANCE_REVIEW.md).
