# Hyrx / HyrxMQ — semantic messaging substrate and AMQP 0-9-1 broker

**Hyrx** is a general-purpose native messaging substrate written in Mojo. It provides canonical messaging semantics and supports embedded, local, and networked execution without making a broker or wire protocol part of the core abstraction.

**HyrxMQ** is the independently deployable AMQP 0-9-1 broker product built on Hyrx. This repository is the canonical home for both projects: Hyrx is the technology; HyrxMQ is its principal broker product.

The architecture deliberately separates Hyrx Core, embedded APIs, transports, protocol adapters, and the HyrxMQ broker.

**Project site:** [HyrxMQ](https://hyrxmq.bytemoney.co.za/) · **Technical documentation:** [GitHub Pages](https://zharia.github.io/HyrxMQ/). Hyrx Core must not depend on HyrxMQ, AMQP, SCR, or any application-specific simulation.

Project mandate: [docs/PROJECT_MANDATE.md](docs/PROJECT_MANDATE.md). Repository extraction provenance: [TRANSFER_PROVENANCE.md](TRANSFER_PROVENANCE.md).

## Performance at a glance

<sub>Empirical results · latest published benchmark reports: 8–15 September 2026 · single AMD Ryzen 5 3600 host</sub>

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

## Current status (v0.0.4)

- **Test suite:** 77 pass / 1 fail (`pixi run test`; the failure is the
  deliberate `assertion_negfail` negative self-test)
- **External interop:** pika 1.4.4, Node `amqplib`, RabbitMQ Java client and
  Go `amqp091-go` all complete handshake/publish/consume/get/ack
  (`MULTI_INTEROP=PASS`)
- **TCP TLS:** proven (TLS 1.3 handshake + AMQP-over-TLS)
- **Persistence:** WAL journal + recovery + compaction, validated by
  SIGKILL, disk-failure, corruption and 1-hour soak tests
- **Performance:** see the benchmark dashboard above for separate Hyrx Core and HyrxMQ results, methodology and limitations.
- **Kubernetes:** manifests validated live on kind (probes, rollout,
  graceful termination exit 0)

Canonical engineering state: `CHANGELOG.md`, `RELEASE_NOTES.md` and
`program-increments/v0.0.4/reports/V0.0.4_SIGNOFF.md`.

## Roadmap

Outstanding work for the next increment is tracked in
[`program-increments/v0.0.5/ROADMAP.md`](program-increments/v0.0.5/ROADMAP.md):
WAL segment rotation, kill-during-flush/recovery, EACCES/EROFS injection, live
TLS certificate-chain rejection, the 2×-missed-heartbeat close, multi-consumer
per connection, multi-core serving (`SO_REUSEPORT`), the remaining
ownership-bound performance cells, and multi-tier concurrency.

## What HyrxMQ implements

- AMQP 0-9-1: connection/channel lifecycle, exchange/queue declare+bind, publish,
  consume, get, ack/nack/reject (incl. bulk + requeue), QoS/prefetch, publisher
  confirms, transactions, TTL, dead-letter, x-max-length, x-expires,
  exchange-to-exchange, headers exchange matching (x-match all/any), `frame_max`
  / `channel_max` negotiation
- Security: SASL PLAIN, per-user vhost + ACLs (configure/write/read), auth
  failure rate limiting, TLS policy guard, `HYRXMQ_USERS` configuration
- Transports: TCP (+ optional TLS), UDS (incl. abstract namespace), WSS
- Persistence: disabled / memory WAL / file WAL tiers with recovery + compaction
- Operations: Prometheus/JSON metrics, latency histograms, structured JSON
  logging with correlation IDs, `/health` + `/ready`, graceful shutdown seam
- Resource governance: message/queue/exchange/channel/connection/memory limits,
  connection idle timeout, per-connection backpressure

## What HyrxMQ does NOT implement

- WAL segment rotation (single-log WAL)
- Server 2×-missed-heartbeat disconnect
- Multiple consumers on a single connection
- Live rejection of expired / self-signed TLS chains (policy guard only)
- Concurrent transport tiers in one process (UDS *or* TCP at a time)
- Distributed clustering (explicit non-goal; Kubernetes is the orchestration substrate)

## Quick start

```sh
pixi run test              # 77 pass / 1 fail (deliberate negative self-test)
pixi run hyrxmq-listen     # build the broker binary
pixi run hyrxmq-web        # build the web dashboard + embedded broker
bash benchmarks/perf/three_broker/run_three_broker.sh   # three-broker benchmark
```

## Repository shape

```text
.
├── README.md
├── docs/               # design, engineering gates, semantic invariants
│   └── engineering/    # CURRENT_STATE, GATE_01..06, final assessments
├── src/hyrx/           # Hyrx core, transports, AMQP adapter
├── src/hyrxmq/         # broker product (config, listener, service, status)
├── src/hyrxmq_web/     # web dashboard + embedded broker
├── tests/phase0..10/    # phase test suites
├── tests/integration/   # end-to-end transport tests
├── benchmarks/          # performance harness + three-broker comparison
├── scripts/interop/     # external client proofs (pika, Node, Java, Go, TLS)
├── k8s/                 # Kubernetes manifests
└── program-increments/  # v0.0.1-alpha .. v0.0.4 programmes; v0.0.5 roadmap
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
