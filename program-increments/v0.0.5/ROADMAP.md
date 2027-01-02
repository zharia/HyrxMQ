> **Normative scope correction (2 January 2027):** HyrxMQ is a complete broker with supported `disabled`, `memory`, `file` and `rust-wal` modes. Persistence defaults to disabled but remains an operator-selectable capability. HyrxWASM embedded execution alone is in-memory-only. The 1 January volatile-only broker restriction was an architectural conflation and has been superseded. See [Project Mandate](../../docs/PROJECT_MANDATE.md).

# HyrxMQ v0.0.5 Roadmap

**Baseline:** v0.0.4 — commit `f4d646e`
**Status:** Engineering exit complete (1 January 2027); production release remains governed by [the production release path](../../docs/PRODUCTION_RELEASE_PATH.md).
**Purpose:** Close the remaining expensive gaps left open by v0.0.4. The
v0.0.4 increment is shipped and signed off (`V0.0.4_SIGNOFF.md`); this roadmap
covers only what remains.

**Clustering remains an explicit non-goal.** Kubernetes stays the orchestration
substrate.

---

## Current state (v0.0.4)

- Test suite: **77 pass / 1 fail** (the failure is the deliberate
  `assertion_negfail.mojo` negative self-test).
- Performance: fastest of HyrxMQ, RabbitMQ 4.x and LavinMQ in a fair same-host
  Docker comparison (overall geomean 1.041 vs 1.244 vs 6.918); fastest in 50 of
  80 throughput cells.
- Persistence: HyrxMQ retains supported native file and Rust WAL backends, plus an in-process memory journal and an explicit disabled mode. Backend-specific recovery/failure tests are product qualification, not historical-only tests.
- Security: SASL PLAIN, per-user vhost + ACLs, auth rate limiting, OpenSSL-backed
  TLS/mTLS through Flare, and `HYRXMQ_USERS` env. Client-certificate chain
  verification is performed by OpenSSL; HyrxMQ has no custom verifier.
- Protocol: four independent AMQP clients interoperate
  (`MULTI_INTEROP=PASS`); headers exchanges, `basic.qos`, `frame_max` /
  `channel_max` negotiation now enforced.
- Deployment: Kubernetes manifests validated live on kind (probes, rollout,
  graceful termination exit 0).

The active in-scope items below are the outstanding gaps, with the evidence that motivated each. Existing persistence implementation and its backend-specific qualification are in scope under the corrected 2 January mandate.

---

## 1 January 2027 — product-scope enforcement

The 1 January volatile-only scope restriction was incorrect for HyrxMQ and is superseded by the complete-broker mandate. The runtime and deployment boundaries now restore explicit persistence selection:

- Dockerfile no longer declares a broker-state volume or sets persistence
  environment variables.
- Docker Compose and the Pixi Docker-run task no longer mount a broker-state
  volume. A residual `hyrxmq-data:/var/lib/hyrxmq` mount was found in the
  Pixi task during this pass and removed.
- The systemd unit no longer creates a persistent `StateDirectory` or
  `LogsDirectory`; only the runtime directory for optional UDS sockets remains.
- The Pixi listener build now stages `vendor/libflare_tls.so` beside the
  executable. The new multi-client workflow exposed the missing runtime copy
  before any client test could run; the build task was corrected.
- The listener resolves `disabled`, `memory`, `file` and `rust-wal` from the versioned config and environment; explicit `disabled` overrides suppress inherited WAL/path settings without opening storage.
- Startup and validation output identify the effective storage mode; structured logs distinguish an in-memory journal from durable persistence.
- Native file, Rust WAL, crash recovery, checkpoint and disk-failure tests are restored to product qualification. Only process-fixture entry points remain excluded from direct test discovery.
- Kubernetes defaults to persistence disabled; operators may enable a backend with a persistent volume. Documentation now distinguishes HyrxMQ persistence from HyrxWASM's embedded in-memory-only execution.

**Verification:** prior CI evidence covers the historical disabled-only state and does not qualify the restored modes. The exact-head qualification workflow now runs on `main` and includes the previously filtered persistence tests; do not mark this correction validated until the resulting suite and listener-level recovery harnesses pass.
The complete workflows, including the independent HyrxWASM extended soaks,
finished successfully. Those runs predate the corrected broker persistence policy and do not validate the current runtime selection path.
The Pixi runtime-library and stale-volume corrections subsequently passed
[fast CI #521](https://github.com/zharia/HyrxMQ/actions/runs/53131732676)
and the expanded [multi-client run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794).

## Cost / risk legend

- **Cost:** S = hours, M = days, L = weeks.
- **Risk:** likelihood a naive change breaks a semantic invariant.

---

## M1 — Persistence and recovery qualification (reactivated)

**Disposition:** the existing `memory`, native `file` and Rust `rust-wal` implementations are supported HyrxMQ backends. The 1 January decision to retire persistence was an architectural error and has been superseded. The present work restores runtime selection and reactivates the backend test suite; it does not claim that historical CI runs qualify the newly restored production path. The exact-head qualification run and listener-level recovery harnesses must pass before this workstream is marked complete. See [Project Mandate](../../docs/PROJECT_MANDATE.md).

## M2 — Security completion

**Gate:** C (Security)

### M2.1 Live mTLS client-certificate verification
- **Gap:** CLOSED for the server-side mTLS contract. HyrxMQ requires a client
  certificate when `tls_verify_peer=true`; Flare delegates chain validation
  to OpenSSL using `SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT` and
  OpenSSL's trust store. No certificate-chain verifier is implemented in
  HyrxMQ.
- **Scope:** this setting authenticates clients connecting to HyrxMQ. Validation
  of HyrxMQ's server certificate remains the connecting client's responsibility.
  Expiry-specific test vectors are not separately qualified in this gate.
- **Operational limitation:** TLS connections use the legacy serial TCP serving
  path because the current event-driven loop reads the raw fd and cannot safely
  consume TLS ciphertext. Plaintext TCP retains event-driven multiplexing.
- **Cost:** M · **Risk:** medium (OpenSSL FFI).
- **Acceptance:** [x] real TLS 1.3 handshake and AMQP `connection.start` over
  the encrypted stream; [x] plaintext rejected; [x] client without a
  certificate rejected with OpenSSL's `certificate required` alert; [x]
  untrusted self-signed client certificate rejected with `unknown ca`; [x]
  explicitly trusted self-signed client certificate accepted; [x] failed
  handshakes contained per connection without terminating the broker.
- **Evidence:** all nine live TLS/mTLS probe assertions passed (9/9), including
  the three mTLS acceptance/rejection cases, in
  [development fast CI run 48087706940](https://github.com/zharia/HyrxMQ/actions/runs/48087706940).
  The same run passed the fast-CI build/regression job and live heartbeat qualification.

### M2.2 Paired TLS performance probe
- **Status:** CLOSED.
- **Scope:** paired HyrxMQ plaintext vs TLS instances using the same binary,
  Pika client, payload, publish/get workload, and loopback path. Runs alternate
  order and report throughput plus p50/p95 latency.
- **Interpretation:** isolates HyrxMQ's TLS transport overhead. It is not a
  TLS comparison against RabbitMQ or LavinMQ and does not claim equivalent
  cross-broker TLS configuration.
- **Measured result:** TLS throughput −22.20%; p50 latency +37.04% against
  plaintext in the three-repetition hosted-runner sample. Treat as a baseline,
  not a production capacity claim.
- **Acceptance:** [x] bounded benchmark script; [x] CI invocation; [x] successful
  live CI run; [x] recorded results.
- **Evidence:** [M2.2 benchmark report](reports/M2.2_TLS_BENCHMARK.md);
  [CI run #197](https://github.com/zharia/HyrxMQ/actions/runs/48100049772).

### M2.3 Credential rotation without restart
- **Status:** CLOSED — listener build and live credential-rotation qualification
  passed in CI.
- **Gap resolved:** file-backed credentials can be rotated without restarting
  the broker; inline `HYRXMQ_USERS` remains startup-only.
- **Design:** optional `HYRXMQ_USERS_FILE` takes precedence over inline
  `HYRXMQ_USERS`. The file uses one user record per line, with the same
  `username:password[:vhost[:configure,write,read]]` fields; blank lines and
  full-line comments are ignored. SIGHUP sets a signal-safe flag. File I/O,
  parsing and replacement occur on the serving thread. Parsing produces an
  independent candidate list; the active table is replaced only after the
  candidate has been read and parsed successfully. Existing sessions remain
  established; subsequent SASL authentications use the replacement table.
- **Acceptance:** [x] startup file selection and precedence; [x] flag-only
  signal handler; [x] reload hooks on TCP, UDS and WSS serving loops;
  [x] listener build; [x] new credentials accepted and superseded credentials
  rejected; [x] malformed replacement retains the active table; [x] live
  qualification.
- **Implementation correction:** CI exposed a Mojo C-symbol collision between
  the standard file reader's two-argument `open` declaration and the
  persistence layer's three-argument POSIX `open`. The persistence layer now
  calls `openat(AT_FDCWD, ...)`, preserving its file-open semantics while
  avoiding the conflicting symbol.
- **Evidence:** [CI run #48134638600](https://github.com/zharia/HyrxMQ/actions/runs/48134638600)
  passed the Hyrx Core and HyrxMQ broker builds, listener build, focused live
  credential-rotation probe, TLS/mTLS probe, paired TLS benchmark, Router
  regressions and AMQP protocol regressions. The companion
  [Rust adapter run #48134638528](https://github.com/zharia/HyrxMQ/actions/runs/48134638528)
  also passed. The subsequent
  [full fast-CI and persistent-image run #48136418661](https://github.com/zharia/HyrxMQ/actions/runs/48136418661)
  passed both jobs, confirming the production image build and the newly wired
  Router checkpoint-filesystem-failure regression.
- **Operational boundary:** use restrictive file permissions (for example
  0600), write a complete temporary file on the same filesystem, atomically
  rename it into place, then signal the broker. Reload does not revoke
  established sessions or reload TLS certificates.

---

## M3 — Protocol completeness

**Gate:** G (Robustness)

### M3.1 Server 2×-missed-heartbeat close
- **Gap:** CLOSED. Event-driven TCP and UDS serving loops track inbound
  activity independently of outbound server heartbeats. Heartbeat-disabled
  and not-yet-negotiated connections are excluded; a negotiated silent peer
  is expired after two heartbeat intervals.
- **Cost:** M · **Risk:** medium.
- **Acceptance:** [x] compile and regression CI for both event-driven transport
  loops; [x] live silent-peer test with a short negotiated heartbeat.
- **Evidence:** implementation committed as
  [0f08af6](https://github.com/zharia/HyrxMQ/commit/0f08af6093c9724b245bfad17cced83d3067d79d).
  The live Docker qualification was added in
  [b1e64f3](https://github.com/zharia/HyrxMQ/commit/b1e64f32b8b5b032023d43bf07e2d3bf90dbfba1);
  [fast CI run 48081018374](https://github.com/zharia/HyrxMQ/actions/runs/48081018374)
  passed the live silent-peer test and the persistent-broker restart-recovery
  job.

### M3.2 Multi-consumer per connection
- **Gap:** CLOSED. The engine now supports multiple independent consumers on
  one connection, with per-consumer identity and delivery handling.
- **Cost:** L · **Risk:** high (consumer identity, tags, prefetch per consumer).
- **Acceptance:** [x] Multiple consumers on one connection, each with its own
  consumer tag and delivery stream; runtime qualification successfully
  completed and confirmed by the project owner.
- **Evidence:** implementation and compile/regression CI are recorded in
  commits `ba14351` and `5e86ebc`; the owner has now confirmed successful
  runtime testing.

### M3.3 Remaining protocol methods
- **Gap:** SASL `secure`/`secure-ok` challenge negotiation is not implemented.
  The broker remains PLAIN-only; unsolicited `secure-ok` is explicitly
  rejected as an invalid connection-state command. `channel.flow` is also
  explicitly refused rather than silently ignored.
- **Cost:** S · **Risk:** low.
- **Progress:** `channel.flow` receives channel.close / 540 NOT_IMPLEMENTED
  (20,20). Unsolicited `connection.secure-ok` receives connection.close /
  503 COMMAND_INVALID (10,21). Both have focused protocol regressions in
  development fast CI.
- **Acceptance:** [x] Unsupported methods in this scope receive a protocol
  refusal; no false `*_ok` or silent synchronous-method hangs. Full SASL
  challenge negotiation remains an optional future capability, not an MVP
  requirement while PLAIN is supported.
- **Evidence:** [M3.3 protocol refusal notes](../../docs/engineering/M3.3_PROTOCOL_UNIMPLEMENTED_METHODS.md); both focused regressions, broker build, Router regressions, and persistent-container recovery passed in [development fast CI run 48079677928](https://github.com/zharia/HyrxMQ/actions/runs/48079677928). The unsolicited `secure-ok` handler and its imports/reply-code definition are in commits [1c20238](https://github.com/zharia/HyrxMQ/commit/1c2023880f7ffc565295353a27e5796c44986642) and [161e0ae](https://github.com/zharia/HyrxMQ/commit/161e0aeda0215e9ff4455872440d789a9b3a40ce).

---

## M4 — Performance completion

**Gate:** G (Performance)

### M4.1 Close the 25 ownership-bound cells
- **Status:** OPEN — competitive optimisation; not a first-release blocker unless the PR5 capacity envelope requires it.
- **Gap:** HyrxMQ is behind in 25 of 80 cells (all ≤1.31×): fanout (per-destination
  payload copy), small-payload pubget (per-get dict churn), large-payload
  publish (the single codec→payload memcpy), 256 KiB pubget.
- **Cost:** L · **Risk:** high. Requires a shared, ref-counted immutable payload
  buffer for fan-out and a borrowed/offset payload for the codec path, while
  proving no double-release and preserving per-destination ownership.
- **Acceptance:** fastest or tied (≤2%) in every cell.
- **Evidence:** `REPORT_*.md` with no cell behind.

### M4.2 Multi-core serving (`SO_REUSEPORT`)
- **Status:** DEFERRED — conditional on the measured PR5 workload envelope; do not introduce shared-state concurrency merely to satisfy this historical target.
- **Gap:** serving is single-threaded; throughput plateaus at high concurrency
  while multi-threaded brokers keep scaling. `flare` already exposes
  `SO_REUSEPORT`.
- **Cost:** L · **Risk:** high (shared state across threads: router, consumers,
  WAL).
- **Acceptance:** N listener workers scale throughput with cores; no data race.
- **Evidence:** scaling curves to 64+ connections.

### M4.3 Per-connection queue merge
- **Status:** IMPLEMENTED AND VALIDATED on its owning workstream; benchmark claim is limited to the isolated Router.consume() path described below.
- **Gap:** the pubget cost is dominated in part by repeated consumer+queue
  lookups. The former `contains()` + `[]` sequence performed two probes for
  each membership/read pair.
- **Cost:** S · **Risk:** low.
- **Implementation:** committed on `development`. Consumer access uses a guarded
  reference to the stored value, followed by a second direct subscript only
  when a delivery must be recorded. Queue access uses one guarded subscript
  because `Queue` is non-copyable. No consumer snapshot is copied or written
  back.
- **Acceptance:**
  - [x] Remove the separate consumer membership probe.
  - [x] Remove the separate queue membership probe.
  - [x] Preserve the missing-consumer and deleted-queue no-delivery result.
  - [x] Compile Core and broker; run the focused Router regression tests in
    GitHub Actions (including the stale-queue case).
  - [x] Measure before/after small-payload `Router.consume()` on the same host
    and locked build environment, with five paired repetitions.
- **Evidence:** fast CI passed on `development`. The isolated paired benchmark
  passed: +9.94% median throughput at 64 B (4/5 candidate wins) and +14.72%
  at 256 B (5/5 wins); p50 and p95 latency also improved. The broader
  publish/consume/ack benchmark was neutral/slightly negative, so the accepted
  claim is specifically the isolated `Router.consume()` hot path, not an
  end-to-end broker throughput gain. See
  [M4.3 validation notes](../../docs/engineering/M4.3_QUEUE_LOOKUP_MERGE.md).

---

## M5 — Operationalisation completion

**Gate:** E (Operational readiness)

### M5.1 Multi-tier concurrency (thread model)
- **Disposition:** DEFERRED; not a v0.0.5 exit requirement or first-production-
  release blocker. The approved bounded first-release shape is one AMQP TCP
  serving tier; UDS, WSS and admin HTTP are not promised to coexist in one
  process. The production release path explicitly records this boundary
  (DP-10). No multi-threaded listener implementation is authorised merely to
  satisfy the historical all-tier acceptance statement.
- **Remaining future work:** if a later product profile promises concurrent
  listener tiers, define shared-state ownership, thread safety, snapshot
  consistency and one coordinated shutdown protocol before implementation.
- **Evidence:** [production release path, PR0 / PR3](../../docs/PRODUCTION_RELEASE_PATH.md).

### M5.2 Structured log sinks
- **Status:** PASS for the first-release structured logging event contract.
- **Implementation:** `emit_log()` writes one redacted JSON record to stdout.
  `HYRXMQ_LOG_LEVEL` accepts DEBUG/INFO/WARN/ERROR and is validated before
  startup. Connection accepted/refused/closed and AMQP method-dispatch events
  carry the same per-connection correlation ID. Interop #127 passed the
  runtime probe with two simultaneous client connections, unique lifecycle
  IDs, protocol-method and broker-operation correlation, severity filtering
  and secret redaction.
- **Broker-operation records:** source now emits correlated DEBUG/WARN events
  for queue declaration, successful publish routing, capacity rejection and
  acknowledgement requests. The strengthened per-connection runtime assertions
  passed in [interop run #133](https://github.com/zharia/HyrxMQ/actions/runs/53184590968).
- **Retention decision:** no broker-managed file sink or rotation is added.
  Containers delegate collection/rotation/retention to the container runtime;
  systemd delegates it to journald. The operator procedure is documented in
  [OPERATIONS_RUNBOOK.md](../../docs/OPERATIONS_RUNBOOK.md). This avoids a
  second file lifecycle in an in-memory, container-first broker.
- **Remaining boundary:** the stdout/event-correlation contract is the
  supported first-release scope; engine-internal tracing and a broker-managed
  file sink are not promised.
- **Evidence:** [interop #133](https://github.com/zharia/HyrxMQ/actions/runs/53184590968)
  passed concurrent connection, protocol-method and broker-operation
  correlation.

---

## M6 — Interoperability matrix

**Gate:** F (Interoperability)

### M6.1 Extended client matrix
- **Status:** PASS for the advertised first-release client-feature subset;
  automatic client-library recovery remains explicitly NOT PROVEN and is not
  an advertised broker guarantee.
- **Automation:** `.github/workflows/hyrx-client-interop.yml` builds the
  listener, runs Node `amqplib`, RabbitMQ Java, Go `amqp091-go`, Pika
  content/get and asynchronous push probes, a Docker-backed Pika lifecycle
  suite, mTLS, heartbeat, restart and in-flight disconnect probes.
- **Current evidence:** [run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767)
  completed all steps. Pika, Node, Java and Go passed the advertised AMQP
  subset, mTLS with server validation and required client certificates, QoS
  prefetch, nack/reject requeue, transactions, multiple consumers, 2s/5.5s
  heartbeat liveness, publisher confirms/mandatory returns, in-flight unacked
  disconnect redelivery with `redelivered=true`, three Node/Java/Go
  process-replacement reconnect cycles, runtime broker-operation correlation
  and Pika lifecycle 25/25. The same run qualified blocked-TLS-read process
  termination.
- **Machine-readable disposition:** every current client × advertised feature
  cell has a named executable probe and PASS/NOT PROVEN result in
  [interop_client_feature_matrix.json](reports/interop_client_feature_matrix.json).
  Automatic client recovery is not proven and is not included in the
  first-release compatibility promise.
- **Evidence report:** [M6.1 client interop baseline report](reports/M6.1_CLIENT_INTEROP_BASELINE.md).
- **Remaining boundary:** add probes only for stronger future guarantees
  (automatic library-managed recovery, ordering under concurrent publishers,
  and ambiguous acknowledgement/idempotence windows).

### M6.2 Long-running reconnect / failover
- **Status:** PASS for all four clients' manual reconnect procedures; this
  does not represent clustering or automatic client-library recovery.
- **Implementation:** Pika 1.4.4 passed ten Docker broker restarts. Node
  `amqplib`, RabbitMQ Java and Go `amqp091-go` each passed three broker
  replacements, topology-loss (404) assertions and a complete fresh-connection
  client suite after each replacement.
- **Connection-only failure:** repeated in [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767),
  all four clients also passed the separate unacknowledged-in-flight delivery
  test after a dropped connection without broker restart; the same body was
  requeued and redelivered with `redelivered=true`.
- **Evidence:** [M6.2 restart/reconnect churn report](reports/M6.2_RESTART_RECONNECT_CHURN.md)
  plus the cross-client details in the [M6.1 report](reports/M6.1_CLIENT_INTEROP_BASELINE.md).
- **Remaining boundary:** automatic client-library recovery/topology
  restoration, ordering under concurrent publishers and acknowledgement
  idempotence across ambiguous network failures remain NOT PROVEN. Clustering
  and cross-node failover remain explicit non-goals.

---

## Explicit non-goals (unchanged)

Broker clustering, cluster membership, consensus, leader election, distributed
queue/exchange state, cross-node replication, cluster-wide routing/scheduling/
discovery/failover. These are Kubernetes/orchestration concerns.

---

## v0.0.5 completion and production-release relationship

v0.0.5 is an engineering increment, not itself the production release.
Completing every optimisation item in this roadmap is not the release
criterion. In particular, the goal of winning or tying every three-broker
benchmark cell within 2% is a competitive optimisation target, not a
production correctness gate. Multi-core serving and concurrent listener tiers
are evaluated against the declared deployment profile and measured capacity.

The authoritative, dependency-ordered production path is
[HyrxMQ Production Release Path](../../docs/PRODUCTION_RELEASE_PATH.md).
It defines PR0–PR6, release-blocking versus conditional work, evidence rules
and the final release decision. The golden path is:

1. PR0 — freeze the product, protocol and deployment contract.
2. PR1 — reactivated for exact-head persistence-mode, crash-recovery and failure-containment qualification.
3. PR2 — qualify security, authorization and isolation.
4. PR3 — complete operational lifecycle and observability.
5. PR4 — qualify client interoperability and resilience.
6. PR5 — establish the supported capacity envelope.
7. PR6 — certify deployment, upgrade policy and release
   artefacts.

Work may proceed in parallel where the production path permits, but release
sign-off requires every mandatory gate to pass or have an explicitly accepted
exception. Clustering, consensus, replication and cross-node failover remain
out of scope.

## v0.0.5 engineering exit criteria

**Status update — 2 January 2027 (latest qualification revision `5373748`):** exact-head persistence E2E passed in [Hyrx qualification #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306295): Rust-WAL durable publish/restart/ordinal continuation, Router checkpoint-publication EIO containment, WAL fsync EIO propagation, native-file SIGKILL recovery, EACCES and EROFS containment all passed. The 250,000-cycle actual-WASM soak and integration/fuzz/performance/unit suite also passed; Phase 0–5 qualification passed. Phase 6–10 suites and four-client lifecycle/reconnect qualification were still running at this update. All-mode startup-log assertions passed in [interop #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306265): `disabled`, `memory`, `file` and `rust-wal` each emitted correct `storage.mode.selected` and `listener.started` fields. M2.1–M2.3 and M3.1–M3.3 remain closed within their stated scopes; M4.3 is implemented and measured on its owning workstream. M5.2 stdout logging, redaction, lifecycle, method and selected broker-operation correlation passed in interop #169. M6.1's advertised four-client feature subset and M6.2 manual reconnect/in-flight redelivery are qualified in run #169; Pika's ten broker-restart cycles passed again in churn #49. The bounded backpressure/failure suite passed in stress #42, including consumer-owner isolation and exact message accounting. Kubernetes #76 passed the 1.36.8/1.37.0/1.38.0 matrix and image/source security scan threshold. Persistence runtime selection and the previously filtered backend tests have been restored; exact-head qualification is running. Production PR0–PR6 remain separately gated by the production release path; owner approval, CVE reachability/exception decisions, capacity-envelope approval and published release artefacts remain outstanding. TLS blocked-read process termination is now qualified in [multi-client run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767); this is immediate volatile-process exit, not graceful TLS close-notify or queue draining. A versioned configuration file and validation-only listener command are now implemented and wired into fast CI; configuration acceptance, including live-listener port precedence, passed in [fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430); the refined test harness passed in [fast CI #707](https://github.com/zharia/HyrxMQ/actions/runs/53193330768).

- [ ] M1.1 persistence/storage qualification — REACTIVATED. Exact-head recovery/failure E2E passed in [Hyrx qualification #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306295), including native-file SIGKILL recovery, Rust-WAL restart/ordinal continuation, checkpoint EIO, WAL fsync EIO, EACCES and EROFS containment. Remaining M1.1 exit gates are sustained rotation/checkpoint/recovery soak on the intended deployment storage and target-host native-file versus Rust-WAL A/B measurements; hosted-runner timing is not a substitute.
- [x] M2 security and credential/TLS operational boundaries are documented
  and qualified within the stated scope (M2.1–M2.3 evidence above).
- [x] M3 protocol behaviour remains regression-clean within the supported
  protocol contract (M3.1–M3.3 evidence above).
- [x] M5.2 stdout logging, redaction, lifecycle, method and selected
  broker-operation correlation passed in [interop #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767). The operator retention model is documented; M5.1 is explicitly deferred.
- [x] M6.1 machine-readable client-feature matrix for the advertised subset is
  complete for the first-release advertised subset and passed in [interop
  #127](https://github.com/zharia/HyrxMQ/actions/runs/53184590968); automatic
  library recovery remains NOT PROVEN and is not promised.
- [x] M6.2 Pika 10-cycle and Node/Java/Go three-cycle reconnect procedures pass
  in [interop #133](https://github.com/zharia/HyrxMQ/actions/runs/53184590968);
  connection-only in-flight redelivery also passes for all four clients.
  Queue cancellation requeues only the cancelled consumer's deliveries;
  exact multi-consumer isolation passed in stress #42 and fast CI #657.
- [x] Explicit HyrxMQ persistence-mode selection and startup observability restored; exact-head qualification pending
  passed in [fast CI #513](https://github.com/zharia/HyrxMQ/actions/runs/53119336407).
- [x] Every completed M5/M6 item links reproducible evidence; remaining
  work is listed as FAIL or NOT PROVEN, not implied complete.
- [x] v0.0.5 engineering exit review records the remaining production
  blockers and links PR0–PR6. This is an engineering hand-off, not production
  approval; see [V0.0.5 engineering exit review](reports/V0.0.5_ENGINEERING_EXIT_REVIEW.md).

M4.1 all-cell benchmark parity and M4.2 multi-core serving are not automatic
v0.0.5 exit blockers. They are decided against the production capacity
envelope in PR5.

---

## References

- `program-increments/v0.0.4/reports/V0.0.4_SIGNOFF.md` — v0.0.4 verdict + gaps
- `program-increments/v0.0.4/reports/RELEASE_CHECKLIST.md` — evidence index
- `benchmarks/perf/three_broker/REPORT_FINAL2.md` — performance baseline
- `program-increments/v0.0.4/reports/PERF_OPTIMIZATION.md` — hot-path history
- `KUBERNETES.md`, `CHANGELOG.md`, `RELEASE_NOTES.md`

### Latest WSS close-code regression

The 4096-byte AMQP frame ceiling and valid heartbeat padding remain in place. Fast CI #719 exposed a failure in the close-code test fixture: its AMQP `connection.close` arguments contained the reply code, reply text and only the class-id, omitting the required two-byte method-id. The production service therefore rejected the malformed frame and failed closed; the observed WebSocket CLOSE was not evidence of incorrect close-ok ordering.

The fixture now emits both 16-bit failing-method fields (zero/zero). Fast CI #720 then exposed a production transport defect: the 4,104-byte WS payload crosses the 4 KiB carrier-read boundary, while `_drain_frame` called the complete-frame decoder on the first partial chunk. The transport now preflights extended lengths, bounds the declared payload before buffering, and returns an incomplete-frame result until the entire WS frame is available. The close-code test exercises this boundary. The complete [fast CI #722](https://github.com/zharia/HyrxMQ/actions/runs/53200557270) passed, including the WSS/TLS integration stage and the expected close dispatch/EOF sequence. Temporary raw-dose diagnostics were removed and the test restored to the ordinary bounded serving API; [fast CI #723](https://github.com/zharia/HyrxMQ/actions/runs/53201182358) also passed. WSS close ordering is now PASS. This closes the identified WSS transport/close regression; it does not constitute production release sign-off.

## Completion specification and live gate ledger

The active path from persistence correctness through performance certification, deployment qualification and release-candidate approval is defined by the [HyrxMQ completion specification](../../docs/engineering/HYRXMQ_COMPLETION_SPEC_2027-01.md). Use its M11/M12/M13/M14 gate IDs and progress-reporting denominator; do not infer completion from roadmap narrative or historical workflow receipts alone.
