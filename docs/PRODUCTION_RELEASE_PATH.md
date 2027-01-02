> **Scope authority:** HyrxMQ is a complete broker with selectable persistence. Persistence defaults to disabled, but supported storage modes and their recovery guarantees are part of the product qualification. HyrxWASM embedded execution remains in-memory-only. This document is subordinate to [the project mandate](PROJECT_MANDATE.md).

# HyrxMQ production release path

**Purpose:** define the single, evidence-driven path from the current v0.0.5
development programme to the first production release of the standalone
HyrxMQ broker.

**Release shape:** a single broker instance, deployed and supervised by
Kubernetes (or an equivalent service manager), with explicitly configured
listeners, security, resource limits and lifecycle policy. Persistence is
disabled by default but can be enabled with `file` or `rust-wal` and a
persistent volume. Kubernetes provides placement and process orchestration;
restarting a broker does not provide replication or high availability.

**Authority:** this document defines production-release sequencing and gates.
The [v0.0.5 roadmap](../program-increments/v0.0.5/ROADMAP.md) remains the
implementation backlog. A milestone is not complete because code exists:
its exit evidence must be recorded and reviewed.

## 1. Release principles

1. **Correctness before optimisation.** In-memory delivery, acknowledgement,
   ordering, lifecycle and resource semantics outrank benchmark scores.
2. **Fail closed.** Invalid protocol, security and runtime configuration must
   be visible failures; persistence mode and durability barriers must be explicit, backend-specific and tested.
3. **One golden path.** The supported production configuration must be
   reproducible from documented configuration, deployment artefacts and
   automated qualification.
4. **Evidence is the status.** Mark a requirement complete only when its
   acceptance test/report is linked. Untested behaviour is `NOT PROVEN`.
5. **Bound the product.** The first production release is a standalone broker.
   Clustering, consensus, cross-node replication and distributed failover are
   not prerequisites.
6. **Respect the storage-mode boundary.** Treat `disabled`/`memory` as volatile;
   qualify file/WAL append, sync, checkpoint, recovery and volume failure
   semantics before making durability claims.

## 2. Production release gates

The gates below are ordered by dependency. Work may proceed in parallel where
safe, but a later gate cannot compensate for a failed earlier one.

### PR0 — Scope and release contract

**Status:** OPEN — technical baseline qualified; owner approval and measured
capacity remain outstanding. The proposed contract is documented in
[the first production deployment profile](PRODUCTION_DEPLOYMENT_PROFILE.md).
The Kubernetes lifecycle, security scan and supported-minor matrix passed in
[run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257); this does
not itself approve the production profile or publish a release image.

**Outcome:** everyone can state exactly what is being released, on which
runtime, with which ports, security policy and operational limits.

- [ ] Approve the bounded first-release profile: one Linux x86_64 broker,
  one process/replica, AMQP TCP as the mandatory transport, persistence
  disabled by default with opt-in file/WAL modes, and no clustering or
  in-process admin HTTP promise.
- [x] Requalify the production container, Service, probes and harness on AMQP
  port 5672; the developer host mapping remains 5673:5672 solely to avoid local
  RabbitMQ port conflicts (DP-01). Verified in Kubernetes matrix [run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).
- [x] Pass kind lifecycle requalification with TCP socket probes against the
  AMQP listener in Kubernetes 1.36.8, 1.37.0 and 1.38.0 ([run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257)). Semantic health remains a PR3 limitation.
- [ ] Qualify the optional PVC-backed `file`/`rust-wal` profile, including UID/GID 10001 write access and restart recovery. The default `disabled` profile remains PVC-free (DP-03/DP-05).
- [x] Pass process-level CI proving production boot rejects missing credentials
  and the built-in `admin/password` credential (DP-04); reverified in
  [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600).
- [x] Require immutable `image@sha256:<digest>` references in the release
  renderer and reject mutable tags; verified in Kubernetes [run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).
- [ ] Build and publish the actual versioned application image digest with
  source-to-image provenance/attestation (PR6); renderer enforcement is not
  a published release identity (DP-07).
- [ ] Define a memory ceiling with measured headroom below the cgroup limit
  after PR5 workload qualification (DP-08).
- [x] Declare and qualify the bounded Kubernetes minor range 1.36–1.38; the
  executed matrix used 1.36.8, 1.37.0 and 1.38.0 (DP-09; [run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257)).
- [x] First-release scope explicitly excludes admin HTTP and other concurrent
  listener tiers; M5.1 remains future scope, not a release blocker (DP-10).
- [x] Publish the client-feature matrix for the supported AMQP subset, with
  `not_proven` dispositions for features not claimed; see
  [the matrix](../program-increments/v0.0.5/reports/interop_client_feature_matrix.json).
- [ ] Approve the production workload envelope and capacity objectives; test
  larger sustained overload on the intended host.
- [x] Publish the severity-ranked [known-gaps register](KNOWN_GAPS.md) with
  workarounds and release dispositions.

**Exit evidence:** approved, versioned release contract; published immutable
runtime identity; deployment profile; security boot policy; workload envelope;
and signed scope/known-gaps record. No ambiguous security or availability
claims.

### PR1 — Persistence and durability (reactivated)

**Disposition: OPEN — core runtime qualification passed; production-volume qualification remains.** HyrxMQ supports `disabled`, `memory`, `file` and `rust-wal` modes. Exact-head qualification #31 passed Rust-WAL durable publish/restart/ordinal continuation, Router checkpoint EIO, WAL fsync EIO, native-file SIGKILL recovery, EACCES and EROFS containment. All-mode startup logging passed in interop #31. Remaining gates are UID/GID 10001 PVC write/restart qualification on the selected Kubernetes storage class, sustained rotation/checkpoint/recovery soak on intended storage, and target-host native-file/Rust-WAL A/B measurements. The default `disabled` profile remains PVC-free.

### PR2 — Security and isolation

**Outcome:** production network and administrative surfaces have an explicit
security posture.

- [x] Audit the implemented SASL identity binding, per-user vhost isolation and
  configure/write/read authorization at AMQP entry points; ACL and authentication
  rate-limit regressions passed in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600).
- [x] Qualify TLS server validation and positive mTLS client-certificate use
  for Pika, Node, Java and Go, with negative wrong-hostname/untrusted-issuer
  and required-client-certificate checks ([interop #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767), [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600)).
- [x] Qualify expired server and client certificate rejection. Both
  correctly chained expired-client and trusted-CA/hostname-matched expired-
  server probes passed in [fast CI #711](https://github.com/zharia/HyrxMQ/actions/runs/53194959655).
- [ ] Define the production trust-store, not-yet-valid, revocation, renewal
  and rotation policy. TLS certificates are restart/redeploy-required;
  SIGHUP currently reloads credentials only.
- [x] Verify structured log output and conservative redaction do not emit the
  probe secret; runtime check passed in interop [run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767). Process arguments and diagnostic bundles must continue to exclude secret material.
- [x] Qualify the implemented authentication-rate, ACL, frame/message parser,
  field-table, stateful method-sequence and AMQP service fuzz regressions in
  [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600).
- [x] Qualify bounded live queue/consumer failure behaviour: queue-capacity
  rejection, 8-consumer cancellation with exact ownership/requeue semantics,
  exact message accounting, slow-consumer drain, 100 reconnects and 50
  malformed-frame connections passed in [stress run #42](https://github.com/zharia/HyrxMQ/actions/runs/53190937674).
  The Router regression explicitly proves cancelling one consumer leaves
  sibling in-flight deliveries acknowledgeable (fast CI #652).
- [x] Run dependency/source and image vulnerability scans, generate CycloneDX
  SBOMs and enforce no HIGH/CRITICAL findings in Kubernetes [run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).
- [x] Verify the broker's runtime Flare TLS FFI resolves both
  `libssl.so.3` and `libcrypto.so.3` from the copied Pixi libraries in
  `/usr/local/lib`; the Dockerfile `ldd` assertion passed in
  [fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430).
- [x] Review the pinned Flare FFI for the advisory-specific OpenSSL
  APIs/protocols (`SSL_CTX_set_cert_flags`, `EVP_EncodeBlock`, AES-SIV,
  DTLS and OpenSSL QUIC transport/peer-detection); no calls were found in
  the pinned wrapper or HyrxMQ call sites. The generic QUIC AEAD helper
  exports have no HyrxMQ callers.
- [ ] Complete remaining GCC/libstdc++/glibc binary-runtime reachability review,
  remove unnecessary base-image utilities where dependency constraints permit,
  and obtain owner disposition for all residual Medium/Low findings.
  for residual scan findings. The image report contains 51 package-level
  occurrences across 18 unique CVEs (15 Medium, 3 Low); the source scan reports
  zero findings. The detailed classification is in
  [scan triage](security/SCAN_TRIAGE_2027-01-01.md). No blanket exception is
  implied by the passed CI threshold. Sustained adversarial overload, memory
  exhaustion/recovery and production-host capacity remain PR5 work.

**Exit evidence:** security review, automated negative tests, scan reports,
and an operator-facing TLS/credential procedure. Any accepted exception must
be explicit and risk-owned.

### PR3 — Runtime operations and observability

**Outcome:** operators can start, inspect, diagnose, reload supported
configuration and stop the broker predictably.

- [x] Concurrent listener tiers explicitly deferred for the first release:
  the bounded profile promises one AMQP TCP serving tier only. UDS, WSS and
  admin HTTP are not promised to coexist in one process (DP-10). Reopen only
  if a later release profile advertises multi-tier operation.
- [x] Structured JSON records, validated severity filtering, stdout emission,
  escaping and conservative secret redaction are implemented. Runtime probes
  verify the sink and redaction in [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767).
- [x] Connection lifecycle events (accepted/refused/closed) carry the stable
  connection ID; the runtime probe verifies accept/close correlation.
- [x] Container-runtime/journald collection and rotation are the supported
  first-release log-retention model; HyrxMQ does not open or rotate broker
  log files.
- [x] Extend correlation to protocol method-dispatch and selected broker
  operation records. Lifecycle events, method dispatch, queue declaration,  publish routed/rejected and ack-request records carry the same connection
  ID. The two-concurrent-session probe passed in [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767).
- [x] Basic Prometheus and JSON status formatters expose broker health,
  queues, consumers, ready/unacked messages, channel count, published/
  delivered/acked/rejected counters, active/refused connections, AMQP
  transport bytes in/out, current in-flight publish-reassembly bytes and
  their configured admission ceiling, content errors, authentication
  failures, queue/memory rejections, buffer-pool statistics and
  publish/consume fixed-bucket histograms. Non-zero counter/gauge values and
  cumulative Prometheus buckets are covered by
  `tests/phase10/metrics_export_test.mojo`; the focused metrics step passed
  in fast CI #670 (the overall workflow later failed in the separate Router
  regression before its FIFO test correction).
- [ ] Extend metrics for distinct routing/redelivery/nack/reject/confirm
  observations and protocol-error taxonomy where operational decisions
  require them. Per-connection byte breakdowns are not exposed. Host
  CPU/RSS/cgroup pressure remains an orchestrator responsibility.
- [x] Define and qualify the first-release startup/readiness/liveness contract:
  Kubernetes TCP probes target only AMQP listener 5672. Startup and readiness
  mean the process has bound/accepts TCP; liveness detects listener
  unavailability. These are transport-level checks, not queue-capacity or
  semantic-health checks. The three-minor matrix passed in
  [Kubernetes run #77](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).
- [x] SIGTERM/SIGINT handler wiring is implemented; event-driven plaintext
  TCP/UDS shutdown closes live peers and releases session state.
- [x] Active plaintext TCP peer shutdown exits within three seconds with
  peer EOF, tested by `scripts/interop/shutdown_probe.py` in
  [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767).
- [x] Bound TLS shutdown while the serial OpenSSL read is blocked: TLS listeners
  use an async-signal-safe SIGTERM/SIGINT handler that calls `_exit(0)`.
  The live idle-TLS-peer probe passed in [multi-client run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767).
  This is immediate volatile-process exit and OS socket closure, not graceful
  TLS close-notify or queue drain; no queued/unacked state is preserved.
- [x] Credential-file SIGHUP reload passed the live credential-rotation probe
  in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600).
  TLS certificate hot reload is not provided.
- [x] Define and qualify bounded plaintext TCP shutdown: finish the current
  bounded serving dose, stop accepting, close active peers, release session
  state, then exit within three seconds. This is connection teardown, not
  queue draining; volatile and unacked state is discarded.
- [ ] Establish resource requests/limits and capacity guidance from measured
  workloads. Test behaviour at and beyond configured limits.
- [x] Qualify the implemented versioned configuration path. The v1 file
  schema, deterministic environment overrides, validation-only command and
  complete key/default/restart reference are present. The acceptance probe
  passed in [fast CI #711](https://github.com/zharia/HyrxMQ/actions/runs/53194959655),
  including resource overrides, malformed values and the AMQP frame minimum.
  The live-listener port-precedence regression passed in
  [fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430).
  A false-positive-prone auxiliary port check was removed; the refined
  harness passed in
  [fast CI #707](https://github.com/zharia/HyrxMQ/actions/runs/53193330768).
- [x] Concurrent admin/AMQP testing is not applicable to the first-release
  profile because no in-process admin HTTP tier is exposed (DP-10). Continue
  to test graceful shutdown of the single supported AMQP serving tier.

**Exit evidence:** operator runbook, configuration reference, log/metrics
examples, transport-level health/readiness probes, shutdown qualification
including the TLS-read boundary, and resource envelope report.

### PR4 — Protocol interoperability and resilience

**Outcome:** supported clients behave consistently across the documented
AMQP contract, including failure and reconnect.

- [x] Complete and retain the feature matrix for the advertised
  first-release subset of Pika, amqplib, RabbitMQ Java client and amqp091-go.
  All four clients passed TLS/mTLS with server validation and required client
  certificates; QoS, nack/reject requeue, transactions, multiple consumers,
  2-second heartbeat / 5.5-second idle liveness, in-flight unacked redelivery
  after connection-only loss, and the Pika lifecycle (25/25) passed in
  [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767).
  See the [machine-readable matrix](../program-increments/v0.0.5/reports/interop_client_feature_matrix.json).
  This is a scoped client matrix, not a claim of complete AMQP 0-9-1 conformance.
  Automatic client-library recovery remains NOT PROVEN and is not advertised.
- [x] Baseline automation passes for Pika, Node, Java and Go: publish/
  consume/ack, basic.get/get-empty, publisher confirms and mandatory return
  for Node/Java/Go; Pika 9,000-byte multi-frame body and asynchronous consumer
  push ([run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794)).
- [x] Four-client QoS prefetch enforcement, `basic.nack(requeue=true)` and
  `basic.reject(requeue=true)`, including redelivery flag and body checks
  ([run #24](https://github.com/zharia/HyrxMQ/actions/runs/53141021246)).
- [x] Multiple consumers on one connection and transaction commit/rollback
  qualified for Node, Java, Go and Pika; Pika publisher confirms and mandatory
  return also pass ([run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628)).
- [x] Pika lifecycle expanded to 24/24 assertions in run #42.
- [x] Retain a machine-readable client × feature disposition with explicit
  `pass` / `not_proven` values:
  [interop_client_feature_matrix.json](../program-increments/v0.0.5/reports/interop_client_feature_matrix.json).
- [x] Pika lifecycle probe: 20/20 assertions for authentication, channel/
  connection lifecycle, QoS enforcement, nack/reject requeue and fresh
  reconnect ([run #24](https://github.com/zharia/HyrxMQ/actions/runs/53141021246)).
- [x] Pika baseline: ten Docker broker restart/reconnect cycles passed,
  including volatile-topology loss and post-reconnect publish/get/ack
  ([M6.2 run #2](https://github.com/zharia/HyrxMQ/actions/runs/53140267137)).
- [x] Node, Java and Go fresh-connection restart/reconnect each passed three
  broker replacements, topology-loss (404) assertions and their full client
  interop suite after each replacement ([run #54](https://github.com/zharia/HyrxMQ/actions/runs/53149984731)).
- [x] Pika, Node, Java and Go negotiated-heartbeat liveness passed at 2 seconds
  with a 5.5-second idle interval and a subsequent AMQP operation (run #54).
- [x] Extend restart/reconnect churn to Node, Java and Go clients; three
  process-replacement cycles per client, with volatile topology reset and
  complete fresh-connection client suites, passed in [run #53](https://github.com/zharia/HyrxMQ/actions/runs/53148907270).
- [x] Verify in-flight unacknowledged delivery requeue and redelivery flags
  after connection-only loss for Pika, Node, Java and Go in [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767). Delivery-tag namespace and the tested redelivery path pass.
- [ ] Qualify acknowledgement idempotence and ordering under concurrent
  publishers / ambiguous ack loss before advertising stronger guarantees.
- [x] Test bounded slow consumers, consumer cancellation, queue capacity,
  publisher fail-closed behaviour, rapid reconnect and malformed network
  frames without cross-connection corruption in [stress run #42](https://github.com/zharia/HyrxMQ/actions/runs/53190937674). Larger open-loop saturation, memory exhaustion and production load remain PR5.
- [x] Document client-feature dispositions and unproven recovery/ordering
  guarantees in the [machine-readable matrix](../program-increments/v0.0.5/reports/interop_client_feature_matrix.json)
  and [known-gaps register](KNOWN_GAPS.md); do not infer automatic recovery
  from explicit fresh-connection procedures.

**Exit evidence:** interop matrix report, churn/soak report and delivery
correctness report. Every advertised compatibility claim has a reproducible
test.

#- [ ] Requalify the WSS integration suite after correcting its test fixture
  to the AMQP minimum frame ceiling (4096) and valid heartbeat-frame padding.
  The full regression is pending [fast CI #719](https://github.com/zharia/HyrxMQ/actions/runs/53199432720).

## PR5 — Capacity and performance qualification

**Outcome:** the release has a defensible operating envelope, not merely
attractive benchmark headlines.

- [ ] Establish production-representative throughput and latency baselines
  for in-memory workloads, including confirms, fan-out, payload sizes and
  connection concurrency.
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

### PR6 — Deployment and release engineering

**Outcome:** a new operator can deploy, upgrade, diagnose, recover and roll
back a release using versioned artefacts and documented procedures.

- [ ] Produce reproducible, versioned release binaries and container images;
  record source commit, build inputs and image digest.
- [ ] Build and scan release artefacts; publish SBOM and vulnerability results.
- [x] Validate manifests against Kubernetes 1.36.8, 1.37.0 and 1.38.0,  including commit-addressed image, security scans, SBOM, digest enforcement,
  TCP listener probes, resource declaration and termination behaviour ([run #76](https://github.com/zharia/HyrxMQ/actions/runs/53200557257)); no persistent volume is required. The current code/image requalification passed in [Kubernetes run #77](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).
- [x] Document container filesystem requirements: read-only root filesystem, UID/GID 10001, read-only config/secret inputs, stdout/stderr logging, no writable scratch path, broker-state volume or fsync contract ([filesystem contract](CONTAINER_FILESYSTEM.md); qualified in [Kubernetes run #77](https://github.com/zharia/HyrxMQ/actions/runs/53200557257)).
- [ ] Qualify fresh install, restart and pod reschedule for both state policies: `disabled`/`memory` must restart empty; `file`/`rust-wal` must recover journaled state from the mounted volume and preserve the documented acknowledgement/recovery boundary.
- [ ] Broker-managed backup/restore tooling is not provided. Before claiming recovery objectives, document and validate a consistent offline snapshot/restore procedure for each enabled backend and the selected volume provider.
- [x] Define upgrade and downgrade policy for binaries, configuration and protocol compatibility; owner approval of the proposed policy remains a release-authority gate ([upgrade policy](UPGRADE_POLICY.md)).
- [x] Publish operator runbooks for deployment, health diagnosis, credential rotation, TLS renewal, graceful shutdown and incident recovery ([operations runbook](OPERATIONS_RUNBOOK.md)).
- [ ] Run a release-candidate qualification against the final published
  application image digest from a clean checkout using only documented
  automation.
- [ ] Produce release notes, checksums, SBOM, evidence index, known-gaps
  register and a signed release decision.

**Exit evidence:** clean RC qualification report and complete release
manifest. No undocumented manual intervention may be required.

## 3. Golden-path dependency order

```text
PR0 — Freeze release contract and deployment profile
  |
  v
PR1 — retired: excluded from product scope (no gate)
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
PR6 — Reproducible deployment and release candidate
  |
  v
Production release sign-off
```

PR2–PR4 can be developed in parallel after PR0, but final release sign-off
requires every mandatory gate to pass. PR5 is evaluated against the declared
capacity envelope; it does not require HyrxMQ to lead every benchmark cell.

## 4. Release-blocking versus non-blocking work

### Mandatory for the first production release

- Correct in-memory routing, delivery, settlement and lifecycle behaviour. No durability or recovery guarantee.
- Authentication, authorization, TLS policy and secret handling.
- Bounded resource consumption and failure containment.
- Predictable shutdown, health/readiness and actionable observability.
- Tested compatibility for every advertised client/protocol feature.
- Reproducible deployment and operational runbooks for the volatile service lifecycle.
- A declared and tested capacity envelope.

### Conditional on the chosen deployment profile

- Concurrent TCP, UDS, WSS and admin HTTP tiers: required only for tiers
  advertised as simultaneously supported in the same process.
- Multi-core serving: required only if single-threaded capacity fails the
  agreed envelope.
- TLS on the event-driven reactor: required only if measured serial TLS
  capacity fails the envelope or the release promises that concurrency model.
- Persistence, checkpoints and recovery: mandatory for any production profile that enables `file` or `rust-wal`; the selected backend must pass PR1 on its target storage. A profile using `disabled` or `memory` remains volatile and does not require PVC-backed durability qualification. HyrxWASM's embedded state remains in-memory-only.

### Not first-release blockers

- Winning every RabbitMQ/LavinMQ benchmark cell or meeting a universal
  2%-within-leader target.
- SASL challenge negotiation while SASL PLAIN is the explicitly supported
  mechanism and is protected by TLS.
- Broker-state migration: excluded; no persisted broker state is part of the product contract.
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
4. Deployment and volatile lifecycle behaviour have been exercised from a clean
   release candidate.
5. Release artefacts are immutable and traceable to the source revision.
6. The release decision and evidence index are committed alongside the
   release notes.

Production means **fit for the declared operating envelope**, not feature
parity with every broker, universal high availability or victory in every
benchmark.
### WSS close-ordering qualification — PASS

The failure in [fast CI #719](https://github.com/zharia/HyrxMQ/actions/runs/53199432720) was caused by an incomplete test request: the fixture omitted the two-byte AMQP `connection.close` failing-method identifier. The broker correctly rejected the malformed request and closed the transport; this did not establish a production close-ordering defect.

The fixture now supplies the complete AMQP method arguments. Fast CI #720 then exposed a transport defect at the 4 KiB read boundary: a 4,104-byte WebSocket frame was decoded before all payload bytes had arrived. The transport now waits for the complete declared frame and rejects oversized declarations before buffering. The close-code regression exercises this partial-read case and verifies that `connection.close-ok` precedes slot teardown and WebSocket CLOSE code 1000. The complete [fast CI #722](https://github.com/zharia/HyrxMQ/actions/runs/53200557270) passed, including the WSS/TLS integration stage and close-code ordering. Temporary raw-dose diagnostics were removed and the close-code test restored to the ordinary bounded serving API. [Fast CI #723](https://github.com/zharia/HyrxMQ/actions/runs/53201182358) also passed. WSS close ordering is PASS and is no longer an open PR4 blocker.

## Engineering completion specification

The ordered, gate-level execution contract from persistence qualification through release-candidate approval is in the [HyrxMQ completion specification](engineering/HYRXMQ_COMPLETION_SPEC_2027-01.md). This production release path remains authoritative for production profile decisions; the completion specification supplies the measurable work ledger and evidence requirements.
