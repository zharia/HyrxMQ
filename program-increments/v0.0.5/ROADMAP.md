> **Normative scope correction (1 January 2027):** HyrxMQ is an in-memory broker. Persistence and durability are outside product scope. M1 and all WAL/storage/recovery work below are historical engineering records, **not active backlog**. The remaining M1.1 disk-failure, target-host A/B and rotation/recovery-soak items are explicitly retired and must not be reported as outstanding, release-blocking or production-blocking. See [Project Mandate](../../docs/PROJECT_MANDATE.md).

# HyrxMQ v0.0.5 Roadmap

**Baseline:** v0.0.4 — commit `f4d646e`
**Status:** In progress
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
- Historical persistence experiment: WAL/recovery work was explored in the earlier programme. It is excluded from the HyrxMQ product and is not a capability, requirement or release gate.
- Security: SASL PLAIN, per-user vhost + ACLs, auth rate limiting, OpenSSL-backed
  TLS/mTLS through Flare, and `HYRXMQ_USERS` env. Client-certificate chain
  verification is performed by OpenSSL; HyrxMQ has no custom verifier.
- Protocol: four independent AMQP clients interoperate
  (`MULTI_INTEROP=PASS`); headers exchanges, `basic.qos`, `frame_max` /
  `channel_max` negotiation now enforced.
- Deployment: Kubernetes manifests validated live on kind (probes, rollout,
  graceful termination exit 0).

The active in-scope items below are the outstanding gaps, with the evidence that motivated each. Historical persistence material above is excluded.

---

## 1 January 2027 — product-scope enforcement

The scope correction is now being enforced at the runtime and deployment
boundaries, not merely described in documentation:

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
- The broker listener rejects every HYRXMQ_STORAGE_MODE value other than
  disabled before binding; configuration validation rejects non-volatile
  storage modes and storage paths.
- The focused startup guard and configuration regression are wired into fast
  CI.
- Fast product qualification filters historical storage, WAL, checkpoint,
  recovery and SIGKILL-template tests. They remain available as repository
  history/research, not product acceptance evidence.
- Kubernetes, getting-started, configuration, deployment and website
  documentation now describe the volatile-state contract.

**Verification:** startup-mode/path/checkpoint rejection, configuration
validation, product-qualification filter syntax, Docker image build, production
authentication, live AMQP identity, process-restart state loss and heartbeat
qualification passed in [fast CI #513](https://github.com/zharia/HyrxMQ/actions/runs/53119336407)
and [fast CI #514](https://github.com/zharia/HyrxMQ/actions/runs/53129977664).
The complete workflows, including the independent HyrxWASM extended soaks,
finished successfully. The legacy persistence FFI workflow is manual-only.
The Pixi runtime-library and stale-volume corrections subsequently passed
[fast CI #521](https://github.com/zharia/HyrxMQ/actions/runs/53131732676)
and the expanded [multi-client run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794).

## Cost / risk legend

- **Cost:** S = hours, M = days, L = weeks.
- **Risk:** likelihood a naive change breaks a semantic invariant.

---

## M1 — Persistence research (retired; historical record only)

**Disposition: excluded from HyrxMQ.** Earlier persistence/WAL research and implementation records remain in repository history and the `docs/engineering/` archive. They are not reproduced as active roadmap tasks here. There are no M1.1 open items: no disk-failure matrix, target-host storage benchmark, rotation/recovery soak, checkpoint scheduling or persistence-adoption decision is required. No future work is authorised by the historical code or records. See [Project Mandate](../../docs/PROJECT_MANDATE.md).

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
- **Status:** PARTIAL — runtime stdout, filtering, redaction and lifecycle correlation implemented; protocol/broker correlation remains open.
- **Implementation:** `emit_log()` writes one redacted JSON record to stdout.
  `HYRXMQ_LOG_LEVEL` accepts DEBUG/INFO/WARN/ERROR and is validated before
  startup. Connection accepted/refused/closed events include the stable
  connection ID. The runtime probe verifies JSON parsing, severity filtering,
  redaction and accept/close correlation.
- **Retention decision:** no broker-managed file sink or rotation is added.
  Containers delegate collection/rotation/retention to the container runtime;
  systemd delegates it to journald. This avoids a second file lifecycle in an
  in-memory, container-first broker.
- **Remaining gap:** propagate connection correlation through protocol and
  broker-operation events, document the operator retention settings and test
  multiple concurrent connection IDs in one run.
- **Evidence:** focused runtime steps passed in interop [run #41](https://github.com/zharia/HyrxMQ/actions/runs/53146897758); fast CI [#551](https://github.com/zharia/HyrxMQ/actions/runs/53146897739) passed the full fast-CI workflow. Pika lifecycle in run #41 failed only on an overstrict Pika confirm return-value assertion, corrected in commit `63180d7` and under rerun.

---

## M6 — Interoperability matrix

**Gate:** F (Interoperability)

### M6.1 Extended client matrix
- **Status:** BASELINE PASS; full feature matrix remains OPEN.
- **Gap:** existing individual probes cover a useful but non-uniform feature
  subset. Confirms, QoS, mandatory/return, heartbeat, reconnect, nack/requeue,
  transactions and TLS are not yet exercised consistently for every client.
- **Automation:** `.github/workflows/hyrx-client-interop.yml` builds the
  listener, runs Node `amqplib`, RabbitMQ Java, Go `amqp091-go`, Pika
  content/get and asynchronous push probes, and a Docker-backed Pika lifecycle
  suite. The initial listener runtime staging defect was fixed in
  `pixi.toml`. [Run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794)
  passed the four-client baseline; [run #11](https://github.com/zharia/HyrxMQ/actions/runs/53140220248)
  passed Pika lifecycle qualification (18/18 assertions); [run #15](https://github.com/zharia/HyrxMQ/actions/runs/53140405339)
  passed `basic.nack(requeue=true)` and redelivery-flag probes for all four
  clients.
- **Acceptance:** each advertised client × feature cell has a named test,
  machine-readable result and explicit PASS / FAIL / NOT PROVEN disposition.
  Extend the matrix to confirms, QoS, mandatory/return, heartbeat, TLS,
  multiple consumers, nack/requeue, transactions where supported and reconnect.
- **Evidence:** [M6.1 client interop baseline report](reports/M6.1_CLIENT_INTEROP_BASELINE.md),
  [machine-readable feature matrix](reports/interop_client_feature_matrix.json),
  [expanded baseline run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794),
  [Pika lifecycle run #11](https://github.com/zharia/HyrxMQ/actions/runs/53140220248),
  and [four-client nack run #15](https://github.com/zharia/HyrxMQ/actions/runs/53140405339).
  Run #15 passed basic.nack/requeue for all four clients. Expanded
  [run #24](https://github.com/zharia/HyrxMQ/actions/runs/53141021246) then
  passed QoS prefetch enforcement and basic.reject/requeue for all four clients;
  Pika lifecycle passed 20/20 assertions. These cells are closed in the matrix.
- **Remaining acceptance:** per-client report and machine-readable results
  for each advertised feature; do not infer untested feature cells from a
  basic publish/consume pass.

### M6.2 Long-running reconnect / failover
- **Status:** PASS — Pika baseline; cross-client completion NOT PROVEN.
- **Implementation:** `scripts/interop/restart_reconnect_churn.py` drives a
  real Pika 1.4.4 client through ten Docker broker restarts, verifies the
  pre-restart queue disappears after every replacement, reconnects, recreates
  topology and completes publish/get/ack. An eleventh round proves useful work
  resumes after the final restart.
- **Evidence:** [M6.2 restart/reconnect churn report](reports/M6.2_RESTART_RECONNECT_CHURN.md)
  and repeat [GitHub Actions run #2](https://github.com/zharia/HyrxMQ/actions/runs/53140267137)
  both record ten-cycle Pika PASS (runs #1 and #2).
- **Remaining acceptance:** repeat the churn qualification for Node
  `amqplib`, RabbitMQ Java and Go `amqp091-go` as part of M6.1; test
  unacknowledged in-flight delivery, redelivery flags, delivery-tag reset and
  ordering under disconnects. This result does not imply clustering or
  cross-node failover.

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
2. PR1 — retired; persistence/durability qualification is out of scope.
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

**Status update — 1 January 2027:** M2.1–M2.3 and M3.1–M3.3 remain closed within their stated scopes; M4.3 is implemented and measured on its owning workstream. HyrxWASM ABI stabilisation has advanced through ABI-12 with full-repository CI #531133. The increment remains open for in-scope work only: M5 operationalisation and M6 client-matrix/churn evidence remain outstanding. M1.1 persistence/storage evidence is retired and excluded. Production PR0–PR6 remain separately gated by the production release path.

- [x] M1.1 persistence/storage qualification — RETIRED as out of scope. This
  checkbox records scope disposition only; it does not assert that persistence
  qualification is required or complete. No further persistence work is authorised.
- [x] M2 security and credential/TLS operational boundaries are documented
  and qualified within the stated scope (M2.1–M2.3 evidence above).
- [x] M3 protocol behaviour remains regression-clean within the supported
  protocol contract (M3.1–M3.3 evidence above).
- [ ] M5.2 stdout logging, redaction and connection-lifecycle correlation are
  implemented; protocol/broker correlation and the operator retention profile
  are still outstanding. M5.1 is explicitly deferred by first-release scope.
- [ ] M6.1 client feature matrix is automated and complete.
- [x] M6.2 Pika restart/reconnect churn workflow passes and report is retained;
  cross-client churn remains unproven.
- [x] Runtime volatile-only enforcement and product-qualification filtering
  passed in [fast CI #513](https://github.com/zharia/HyrxMQ/actions/runs/53119336407).
- [ ] Every completed item links reproducible evidence; remaining work is
  listed as FAIL or NOT PROVEN, not implied complete.
- [ ] v0.0.5 engineering sign-off records remaining production blockers and
  links the PR0–PR6 release programme.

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
