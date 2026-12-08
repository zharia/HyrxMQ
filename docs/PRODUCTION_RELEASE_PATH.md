# HyrxMQ production release path

**Purpose:** define the single, evidence-driven path from the current v0.0.5
development programme to the first production release of the standalone
HyrxMQ broker.

**Release shape:** a single broker instance, deployed and supervised by
Kubernetes (or an equivalent service manager), with explicitly configured
listeners, security, resource limits and persistence. Kubernetes provides
placement, restart and storage orchestration; it does not make broker state
replicated or provide broker-level high availability.

**Authority:** this document defines production-release sequencing and gates.
The [v0.0.5 roadmap](../program-increments/v0.0.5/ROADMAP.md) remains the
implementation backlog. A milestone is not complete because code exists:
its exit evidence must be recorded and reviewed.

## 1. Release principles

1. **Correctness before optimisation.** Delivery, acknowledgement, ordering,
   persistence and recovery semantics outrank benchmark scores.
2. **Fail closed.** Corrupt state, invalid security configuration and failed
   durability barriers must be visible failures, never silent fallback.
3. **One golden path.** The supported production configuration must be
   reproducible from documented configuration, deployment artefacts and
   automated qualification.
4. **Evidence is the status.** Mark a requirement complete only when its
   acceptance test/report is linked. Untested behaviour is `NOT PROVEN`.
5. **Bound the product.** The first production release is a standalone broker.
   Clustering, consensus, cross-node replication and distributed failover are
   not prerequisites.
6. **No gratuitous migration machinery.** There are no deployed legacy WALs
   to migrate. Do not add production migration, backend-selection sidecars or
   rollback state machines without a real compatibility requirement.

## 2. Production release gates

The gates below are ordered by dependency. Work may proceed in parallel where
safe, but a later gate cannot compensate for a failed earlier one.

### PR0 — Scope and release contract

**Status:** OPEN. The proposed deployment contract is documented in
[the first production deployment profile](PRODUCTION_DEPLOYMENT_PROFILE.md).
Repository inspection has identified concrete mismatches; the current
Kubernetes manifests are qualification artefacts, not an approved production
profile.

**Outcome:** everyone can state exactly what is being released, on which
runtime, with which ports, persistence mode, security policy and operational
limits.

- [ ] Approve the bounded first-release profile: one Linux x86_64 broker,
  one process/replica, AMQP TCP as the mandatory transport, durable exclusive
  storage, and no clustering or in-process admin HTTP promise.
- [ ] Requalify the production container, Service, probes and qualification
  harness on AMQP port 5672; the developer host mapping remains 5673:5672
  solely to avoid local RabbitMQ port conflicts (DP-01).
- [ ] Pass kind lifecycle requalification with TCP socket probes against the
  AMQP listener. Semantic health remains a PR3 requirement (DP-02).
- [ ] Make a PVC and an explicitly qualified durable storage backend mandatory;
  choose the backend only after PR1 evidence (DP-03, DP-05).
- [ ] Pass process-level CI proving production boot rejects missing credentials
  and the built-in `admin/password` credential (DP-04).
- [x] Add and pass a process-level regression proving invalid storage-mode
  values abort startup before any listener binds (DP-06; fast CI run 48146448084).
- [ ] Replace mutable `:latest` deployment with immutable version/digest
  provenance (DP-07).
- [ ] Define a memory ceiling with measured headroom below the cgroup limit
  (DP-08).
- [ ] Declare a bounded Kubernetes version and storage/filesystem support
  matrix (DP-09).
- [x] First-release scope explicitly excludes admin HTTP and other concurrent
  listener tiers; M5.1 remains future scope, not a release blocker (DP-10).
- [ ] Publish the supported AMQP feature matrix, workload envelope and
  explicit unsupported methods/behaviours.
- [ ] Publish a known-gaps register with severity, workaround and release
  disposition.

**Exit evidence:** approved, versioned release contract; immutable runtime
identity; deployment and storage profile; security boot policy; and signed
scope/known-gaps record. No ambiguous durability, security or availability
claims.

### PR1 — Data integrity and durability

**Outcome:** accepted messages and broker topology obey a documented,
testable persistence contract.

- [ ] Close M1.1 remaining broker-level failure matrix across append,
  checkpoint, rotation, reclamation and maintenance paths: disk-full/ENOSPC,
  EACCES, EROFS, fsync failure and relevant short/partial writes.
- [ ] Run sustained multi-segment rotation, checkpoint and recovery soak on
  the intended deployment storage class.
- [ ] Verify acknowledged-message, publisher-confirm and consumer-ack
  semantics at each supported durability boundary. Document precisely when
  an acknowledgement means memory acceptance versus stable-storage commit.
- [ ] Test restart and recovery after repeated unclean process termination,
  including checkpoint publication and segment reclamation boundaries.
- [ ] State the limits of the crash model: SIGKILL/process-crash evidence is
  not proof of host power-loss or physical-device guarantees.
- [ ] Capture target-host native-file versus Rust-WAL A/B results with
  repeated paired samples and variance. Select the production default from
  evidence; do not assume Rust WAL is faster.
- [ ] Keep explicit `rust-wal` selection fail-closed. Missing, corrupt or
  unopenable WAL/checkpoint state must abort startup; no fallback to memory,
  disabled or native file storage.
- [ ] Keep native `file` and `memory` modes supported. Legacy migration is
  not a release gate.

**Exit evidence:** durability contract, automated fault-injection report,
soak report, target-host benchmark report, and recovery parity report. No
unexplained loss, duplication or topology divergence within the stated crash
model.

### PR2 — Security and isolation

**Outcome:** production network and administrative surfaces have an explicit
security posture.

- [ ] Audit authentication, vhost isolation and configure/write/read
  authorization across all protocol entry points.
- [ ] Verify TLS server-certificate and mTLS client-certificate policy,
  trust-store handling, expiry/not-yet-valid/revocation expectations and
  failure behaviour. State whether revocation checking is supported.
- [ ] Define a supported certificate replacement/rotation procedure. Current
  credential-file SIGHUP reload is not TLS certificate rotation.
- [ ] Verify secrets are not emitted in logs, metrics, errors, process
  arguments or diagnostic bundles; document secret injection and file
  permissions.
- [ ] Exercise connection, channel, queue, exchange, message-size, memory,
  consumer and authentication-rate limits under adversarial load.
- [ ] Run dependency and container-image vulnerability scans; define triage
  and remediation policy.
- [ ] Add protocol/parser fuzzing or equivalent malformed-frame qualification
  for externally reachable parsing boundaries.

**Exit evidence:** security review, automated negative tests, scan reports,
and an operator-facing TLS/credential procedure. Any accepted exception must
be explicit and risk-owned.

### PR3 — Runtime operations and observability

**Outcome:** operators can start, inspect, diagnose, reload supported
configuration and stop the broker predictably.

- [ ] Implement or explicitly defer concurrent listener tiers. The release
  profile must state which of TCP, UDS, WSS and admin HTTP can coexist in one
  process; the current one-tier serving limitation must not be hidden.
- [ ] Complete structured log sinks and rotation, with per-connection
  correlation propagated through protocol and broker execution paths.
- [ ] Verify metrics cover broker health, connections, channels, queues,
  consumers, message rates, unacked/delayed messages, resource pressure,
  persistence failures, WAL/checkpoint state and protocol errors.
- [ ] Define liveness versus readiness. Readiness must fail when the broker
  cannot safely accept work; liveness must not trigger restart loops for
  recoverable dependency or capacity conditions.
- [ ] Define graceful shutdown: stop admission, handle in-flight work,
  enforce a bounded drain deadline, persist required state, then exit with
  an observable result.
- [ ] Establish resource requests/limits and capacity guidance from measured
  workloads. Test behaviour at and beyond configured limits.
- [ ] Provide a validated, versioned configuration path. Invalid or
  contradictory configuration must prevent readiness; document every
  restart-required setting and supported hot reload.
- [ ] Test concurrent admin and AMQP activity and shutdown races for the
  chosen serving model.

**Exit evidence:** operator runbook, configuration reference, log/metrics
examples, health/readiness probes, shutdown qualification and resource
envelope report.

### PR4 — Protocol interoperability and resilience

**Outcome:** supported clients behave consistently across the documented
AMQP contract, including failure and reconnect.

- [ ] Build a feature matrix for Pika, amqplib, RabbitMQ Java client and
  amqp091-go covering publish, confirms, mandatory/return, QoS/prefetch,
  multiple consumers, ack/nack/requeue, transactions where supported,
  heartbeat, TLS, authentication and reconnect.
- [ ] Automate the matrix and retain per-client machine-readable results.
- [ ] Run sustained connection churn and repeated broker restart/reconnect
  cycles.
- [ ] Verify delivery tags, redelivery flags, unacked-message recovery,
  acknowledgement idempotence and ordering under disconnects.
- [ ] Test slow consumers, blocked publishers, queue limits and resource
  exhaustion without cross-connection corruption or broker-wide failure.
- [ ] Document client-specific limitations rather than silently weakening
  protocol semantics.

**Exit evidence:** interop matrix report, churn/soak report and delivery
correctness report. Every advertised compatibility claim has a reproducible
test.

### PR5 — Capacity and performance qualification

**Outcome:** the release has a defensible operating envelope, not merely
attractive benchmark headlines.

- [ ] Establish production-representative throughput and latency baselines
  for transient and durable workloads, including confirms, fan-out, payload
  sizes and connection concurrency.
- [ ] Include open-loop or otherwise overload-revealing tests; closed-loop
  microbenchmarks alone do not establish saturation behaviour.
- [ ] Set and test acceptance thresholds for throughput, p50/p95/p99 latency,
  memory growth, queue growth and recovery time.
- [ ] Measure TLS overhead and capacity on the intended deployment host.
- [ ] Decide whether single-threaded serving meets the target capacity. Make
  multi-core serving a release blocker only if the declared workload envelope
  cannot be met without it.
- [ ] Treat the M4.1 goal of winning or tying every three-broker cell within
  2% as a competitive optimisation target, not a correctness or production
  release gate. Do not introduce unsafe ownership changes to chase it.
- [ ] Treat SO_REUSEPORT/multi-core serving as capacity-driven. It is not
  intrinsically required for a sound single-instance release.

**Exit evidence:** dated benchmark report with source revision, host and
toolchain signature, workload definitions, raw results, variance and an
approved capacity envelope.

### PR6 — Deployment, recovery and release engineering

**Outcome:** a new operator can deploy, upgrade, diagnose, recover and roll
back a release using versioned artefacts and documented procedures.

- [ ] Produce reproducible, versioned release binaries and container images;
  record source commit, build inputs and image digest.
- [ ] Build and scan release artefacts; publish SBOM and vulnerability results.
- [ ] Validate Kubernetes manifests against the supported cluster versions,
  storage class and security context. Include requests/limits, probes,
  termination grace period, secret/config injection and persistent volumes.
- [ ] Document filesystem and volume requirements, ownership, permissions,
  fsync expectations and capacity planning.
- [ ] Qualify fresh install, restart, pod reschedule, persistent-volume
  reattachment and recovery from an unclean termination.
- [ ] Define backup and restore. A backup is not qualified until a restore
  into an isolated deployment proves topology and message integrity.
- [ ] Define upgrade and downgrade policy, including explicit data-format
  compatibility. If downgrade is unsafe, say so and provide a forward-recovery
  procedure.
- [ ] Publish operator runbooks for deployment, health diagnosis, disk-full,
  credential rotation, TLS renewal, backup/restore, graceful shutdown and
  incident recovery.
- [ ] Run a release-candidate qualification from a clean checkout using only
  documented automation.
- [ ] Produce release notes, checksums, SBOM, evidence index, known-gaps
  register and a signed release decision.

**Exit evidence:** clean RC qualification report and complete release
manifest. No undocumented manual intervention may be required.

## 3. Golden-path dependency order

```text
PR0 — Freeze release contract and deployment profile
  |
  v
PR1 — Durability and data-integrity qualification
  |
  v
PR2 — Security and isolation qualification
  |
  v
PR3 — Operations, observability and lifecycle
  |
  v
PR4 — Protocol interoperability and resilience
  |
  v
PR5 — Capacity and performance qualification
  |
  v
PR6 — Reproducible deployment, recovery and release candidate
  |
  v
Production release sign-off
```

PR2–PR4 can be developed in parallel after PR0, but final release sign-off
requires every mandatory gate to pass. PR5 is evaluated against the declared
capacity envelope; it does not require HyrxMQ to lead every benchmark cell.

## 4. Release-blocking versus non-blocking work

### Mandatory for the first production release

- Correct persistence, recovery and fail-closed storage behaviour.
- Explicit message acknowledgement and durability semantics.
- Authentication, authorization, TLS policy and secret handling.
- Bounded resource consumption and failure containment.
- Predictable shutdown, health/readiness and actionable observability.
- Tested compatibility for every advertised client/protocol feature.
- Reproducible deployment, backup/restore and operational runbooks.
- A declared and tested capacity envelope.

### Conditional on the chosen deployment profile

- Concurrent TCP, UDS, WSS and admin HTTP tiers: required only for tiers
  advertised as simultaneously supported in the same process.
- Multi-core serving: required only if single-threaded capacity fails the
  agreed envelope.
- TLS on the event-driven reactor: required only if measured serial TLS
  capacity fails the envelope or the release promises that concurrency model.
- Periodic checkpoint scheduling: required if the supported durable workload
  cannot meet recovery-time and disk-growth bounds with current checkpoint
  behaviour.

### Not first-release blockers

- Winning every RabbitMQ/LavinMQ benchmark cell or meeting a universal
  2%-within-leader target.
- SASL challenge negotiation while SASL PLAIN is the explicitly supported
  mechanism and is protected by TLS.
- Legacy WAL migration: no deployed legacy WALs exist.
- Broker clustering, consensus, replication, leader election and
  cross-node failover.
- HyrxMQ++ integration or unrelated Hyrx product expansion.

## 5. Evidence and status discipline

Every checklist item must resolve to one of:

- **PASS** — automated or reproducible evidence exists and is linked.
- **FAIL** — a test demonstrates the requirement is not met.
- **NOT PROVEN** — evidence is absent, stale, incomplete or does not test the
  stated claim.
- **ACCEPTED EXCEPTION** — explicitly documented, bounded, with rationale,
  mitigation, owner and release approval.

A code change, successful compile or isolated unit test is not sufficient
evidence for an end-to-end production claim. Record test environment, source
revision, command/script, result and report path.

The release evidence index should link each PR gate to its reports. Do not
mark a gate complete while any mandatory item is FAIL or NOT PROVEN.

## 6. Release decision

The first production release may be signed off when:

1. PR0–PR6 mandatory criteria are PASS or have formally accepted exceptions.
2. No unresolved data-loss, corruption, authorization-bypass or
   cross-tenant-isolation defect remains.
3. Known limitations and the supported operating envelope are published.
4. Deployment, backup/restore and recovery have been exercised from a clean
   release candidate.
5. Release artefacts are immutable and traceable to the source revision.
6. The release decision and evidence index are committed alongside the
   release notes.

Production means **fit for the declared operating envelope**, not feature
parity with every broker, universal high availability or victory in every
benchmark.
