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
- Persistence: WAL with CRC, recovery, compaction; SIGKILL and disk-failure
  harnesses pass; 1-hour soak pass; 1M-iteration fuzz bar pass.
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

## Cost / risk legend

- **Cost:** S = hours, M = days, L = weeks.
- **Risk:** likelihood a naive change breaks a semantic invariant.

---

## M1 — Persistence research (retired; historical record only)

**Status: EXCLUDED FROM PRODUCT SCOPE — CLOSED AS NOT APPLICABLE, NOT AS A COMPLETED PRODUCT FEATURE.** The following section records prior implementation/research history only. No acceptance criteria remain for HyrxMQ. Do not resume this work without an explicit owner-approved scope change.

**Gate:** D (Durability)

### M1.1 WAL segment rotation
- **Gap:** the opt-in Rust WAL backend is integrated into the broker, including
  checkpoint publication and durable prefix reclamation. It is not yet the
  default backend; broader disk-failure qualification, target-host performance
  evidence and sustained rotation/recovery soak remain open.
- **Cost:** M · **Risk:** medium (recovery must span segments).
- **Design:** accepted in [ADR-0007](../../docs/decisions/0007-segmented-wal-and-checkpoint-compaction.md).
  The implementation adopts the reusable Rust WAL through the HyrxMQ C ABI;
  legacy single-file storage remains available and unchanged.
- **Acceptance:** [x] size-based rotation; [x] ordered recovery across ≥3
  segments; [x] fail-closed corruption and invalid segment ranges; [x] final-tail
  truncation; [x] checkpoint commit before durable prefix reclamation;
  [x] checkpoint and reclamation process-crash matrices; [x] fail-closed
  recovery when a reclaimed WAL prefix lacks its checkpoint; [x] Router
  checkpoint-publication EIO containment probe wired into fast CI; [ ] remaining broker-level disk-failure matrix; [ ] target-host A/B
  benchmark; [ ] sustained rotation/recovery soak.
- **Implementation plan:** The native-Mojo design is retained as historical
  context in [M1.1 WAL segment design](../../docs/engineering/M1.1_WAL_SEGMENT_DESIGN.md).
  Rust WAL adoption gates and remaining work are tracked in
  [M1.1 Rust WAL adoption gates](../../docs/engineering/M1.1_RUST_WAL_ADOPTION_GATES.md)
  and [checkpoint design](../../docs/engineering/M1.1_RUST_WAL_CHECKPOINT_DESIGN.md).
- **Progress:** A Rust C-ABI spike using the published durability 0.10.1 release has been added under rust/hyrxmq-persistence-ffi. It stores each complete HyrxMQ frame as an opaque payload and maps the library's 1-based entry IDs to HyrxMQ's zero-based ordinals. The isolated GitHub Actions workflow now runs the Rust tests and compiles/executes a standalone C consumer against the generated static library and public header. The Rust tests, release static-library build, and C link-boundary smoke test passed in [Persistence FFI run 48016668083](https://github.com/zharia/HyrxMQ/actions/runs/48016668083). The Mojo/Pixi static-link and runtime smoke test passed in [run 48017706522](https://github.com/zharia/HyrxMQ/actions/runs/48017706522). A reusable `RustWal` / `RustWalReplay` wrapper was then added at `src/hyrx/core/persistence_ffi.mojo`; it directly calls the Rust C ABI for open, append, sync, replay, buffer release, and close. The wrapper-level test passed in [run 48018132161](https://github.com/zharia/HyrxMQ/actions/runs/48018132161). The adapter's MSRV was corrected from 1.80 to 1.85 after CI showed the resolved test dependency graph requires Cargo's Edition 2024 support; the declared 1.85 MSRV and the complete Rust/C/Mojo test suite passed in [run 48018660784](https://github.com/zharia/HyrxMQ/actions/runs/48018660784). The wrappers now use current Mojo `Pointer` APIs and `__deinit__` RAII cleanup; scope-destruction passed in [run 48019098299](https://github.com/zharia/HyrxMQ/actions/runs/48019098299). Mojo `List[UInt8]` append and replay conversion then passed with the full Rust 1.85/C/Mojo suite in [run 48019658506](https://github.com/zharia/HyrxMQ/actions/runs/48019658506). The migration, recovery, and checkpoint gates are documented in `docs/engineering/M1.1_RUST_WAL_ADOPTION_GATES.md`. The adapter-level torn-tail test also passed in [run 48020286477](https://github.com/zharia/HyrxMQ/actions/runs/48020286477): it truncates the final physical record, verifies resume repair, appends at the next ordinal, and survives a second reopen. The complete-frame outer CRC corruption test passed in [run 48020688860](https://github.com/zharia/HyrxMQ/actions/runs/48020688860): reopen fails closed and leaves the damaged segment unchanged. Single-writer locking was verified in [run 48021502372](https://github.com/zharia/HyrxMQ/actions/runs/48021502372): a competing append is rejected and closing the owner releases the lock. Inner-frame corruption parity was then verified in [run 48021750980](https://github.com/zharia/HyrxMQ/actions/runs/48021750980): Rust replay accepts the intact outer payload, while Mojo `parse_journal` rejects its corrupted HyrxMQ frame. C ABI segment rotation and handle-restart ordinal continuity across at least three physical segments passed in [run 48022218175](https://github.com/zharia/HyrxMQ/actions/runs/48022218175). Legacy migration is not required: there are no deployed legacy WALs to preserve. The migration verifier remains useful as an isolated parser/import fixture, but production migration and rollback machinery are explicitly out of scope. Remaining M1.1 work is broader broker-level disk-failure qualification, target-host performance evidence and sustained rotation/recovery soak. The A/B harness now uses five isolated directory pairs and aligns file plus containing-directory sync barriers on both backends. Its first full runtime attempt (run 48023193717) passed every preceding Rust/C/Mojo check and compiled the benchmark, but failed during execution with `storage: open(parent directory) failed (errno 20)`. The harness now gives each native and Rust sample its own directory and syncs parent directories through a C helper. The five-sample benchmark passed in [run 48023740487](https://github.com/zharia/HyrxMQ/actions/runs/48023740487): native Mojo FileStorage measured 238,211 records/s and RustWal 230,539 records/s (0.968x). Subsequent shared-runner results varied: [run 48027771061](https://github.com/zharia/HyrxMQ/actions/runs/48027771061) measured 1.112x and [run 48028474558](https://github.com/zharia/HyrxMQ/actions/runs/48028474558) 1.352x. The instrumented [run 48028758212](https://github.com/zharia/HyrxMQ/actions/runs/48028758212) emitted five paired measurements: Rust/native ranged from 0.931x to 0.952x, with 0.942x aggregate (about 5.8% slower). The hosted-runner spread remains too large for an adoption decision; repeat on the target host. A separate migration verifier validates canonical source frames, exact staged-WAL replay after close/reopen, record identities and RecoveryBuilder topology; CI covers all seven non-empty complete-record prefixes, idempotent retries and corrupt-source rejection. The checkpoint-seeded RecoveryBuilder suffix parity test also passes in [Persistence FFI run 48034423940](https://github.com/zharia/HyrxMQ/actions/runs/48034423940). The migration verifier is retained solely as an isolated parser/import fixture; production migration, backend-selection publication and rollback are not required because no deployed legacy WALs exist. The Rust-specific checkpoint sidecar, filtered replay and reclamation contract is specified in [M1.1 Rust WAL checkpoint design](../../docs/engineering/M1.1_RUST_WAL_CHECKPOINT_DESIGN.md). Filtered replay, RecoveryBuilder seeding, deterministic checkpoint encoding, atomic sidecar publication, publication fault injection, checkpoint process-kill boundaries, broker lifecycle integration and durable prefix reclamation are implemented and covered by the referenced Persistence FFI and fast CI runs. The opt-in `rust-wal` production path is active and restart-validated; the native `file` and `memory` paths remain unchanged. Router checkpoint-publication EIO containment is now confirmed in the full fast CI run and the production image job, including persistent-volume restart recovery: [run #48136418661](https://github.com/zharia/HyrxMQ/actions/runs/48136418661). The checkpoint EIO probe, credential rotation, TLS/mTLS, Rust WAL recovery/crash matrices and AMQP regressions all passed. M1.1 remains OPEN pending the remaining broker-level failure, target-host performance and soak gates.

### M1.2 Kill during flush / during recovery
- **Gap:** none within the stated process-crash model. Host/device power-loss
  semantics remain outside this SIGKILL-based test model.
- **Cost:** S · **Risk:** low.
- **Acceptance:** [x] Kill immediately before and after the real WAL `fsync`;
  [x] kill during WAL replay read; [x] recover the complete accepted message
  set; [x] preserve the WAL across interrupted recovery; [x] run torn-tail,
  CRC, and partial-write regressions in development fast CI.
- **Evidence:** 32/32 messages recovered after both pre-fsync and post-fsync
  kills; 2,500/2,500 recovered after killing replay at the `pread` boundary,
  with unchanged WAL SHA-256. The focused persistence regression and full fast
  CI passed in [run 48007033634](https://github.com/zharia/HyrxMQ/actions/runs/48007033634).
  See [M1.2 crash-boundary notes](../../docs/engineering/M1.2_CRASH_BOUNDARIES.md).

### M1.3 Permission and read-only filesystem injection
- **Gap:** none for the stated filesystem-failure model. Physical device
  failure and host power-loss semantics remain separate concerns.
- **Cost:** S · **Risk:** low.
- **Acceptance:** [x] EACCES on an existing WAL append is surfaced as
  `connection.close 541 INTERNAL_ERROR`; [x] injected EROFS during a live
  append produces the same explicit protocol failure; [x] both leave the WAL
  unchanged and the broker available to fresh connections; [x] generic
  `FileStorage[FailingOps]` tests cover clean and partial append failures;
  [x] the Router-facing fake-filesystem seam is deliberately retired by
  [ADR-0006](../../docs/decisions/0006-storage-fault-injection-boundary.md).
- **Evidence:** [M1.3 disk-failure notes](../../docs/engineering/M1.3_DISK_FAILURE_CONTAINMENT.md)
  and [fast CI run](https://github.com/zharia/HyrxMQ/actions/runs/48009213413).

---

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
  The same run passed the complete fast-CI build/regression job and the Docker
  persistent-message restart and live heartbeat qualifications.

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
  credential-rotation probe, TLS/mTLS probe, paired TLS benchmark, WAL recovery
  and failure-containment probes, checkpoint crash-boundary probes, Router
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
- **Gap:** HyrxMQ is behind in 25 of 80 cells (all ≤1.31×): fanout (per-destination
  payload copy), small-payload pubget (per-get dict churn), large-payload
  publish (the single codec→payload memcpy), 256 KiB pubget.
- **Cost:** L · **Risk:** high. Requires a shared, ref-counted immutable payload
  buffer for fan-out and a borrowed/offset payload for the codec path, while
  proving no double-release and preserving per-destination ownership.
- **Acceptance:** fastest or tied (≤2%) in every cell.
- **Evidence:** `REPORT_*.md` with no cell behind.

### M4.2 Multi-core serving (`SO_REUSEPORT`)
- **Gap:** serving is single-threaded; throughput plateaus at high concurrency
  while multi-threaded brokers keep scaling. `flare` already exposes
  `SO_REUSEPORT`.
- **Cost:** L · **Risk:** high (shared state across threads: router, consumers,
  WAL).
- **Acceptance:** N listener workers scale throughput with cores; no data race.
- **Evidence:** scaling curves to 64+ connections.

### M4.3 Per-connection queue merge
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
- **Gap:** `main_listen` serves one transport tier at a time (UDS **or** TCP);
  running the admin HTTP tier concurrently needs a thread model and a
  synchronised shutdown.
- **Cost:** L · **Risk:** high.
- **Acceptance:** AMQP (TCP), UDS, WSS and admin HTTP serve concurrently in one
  process with a single graceful-shutdown sequence.
- **Evidence:** a live test enabling all tiers.

### M5.2 Structured log sinks
- **Gap:** structured logging renders records but has no sink or rotation;
  correlation IDs exist but are not threaded through the frame paths.
- **Cost:** M · **Risk:** low.
- **Acceptance:** configurable sink (file/stdout) with size-based rotation;
  correlation ID per connection on every record.
- **Evidence:** log-rotation test.

---

## M6 — Interoperability matrix

**Gate:** F (Interoperability)

### M6.1 Extended client matrix
- **Gap:** pika, amqplib, RabbitMQ Java and `amqp091-go` pass; the protocol
  matrix (confirms, QoS, mandatory/return, heartbeat, reconnect) is not run for
  every client.
- **Cost:** M · **Risk:** low.
- **Acceptance:** each client exercises the full protocol matrix.
- **Evidence:** an interop matrix report per client × feature.

### M6.2 Long-running reconnect / failover
- **Gap:** reconnect is exercised per-client, not under sustained churn.
- **Cost:** S · **Risk:** low.
- **Acceptance:** clients reconnect and resume through repeat broker restarts.
- **Evidence:** a churn harness report.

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

- [x] M1.1 persistence/storage qualification — retired as out of scope; no further work
  evidence and sustained rotation/recovery soak are complete.
- [ ] M2 security and credential/TLS operational boundaries are accurately
  documented and qualified.
- [ ] M3 protocol behaviour remains regression-clean.
- [ ] M5 operational limitations and observability gaps are closed or
  explicitly transferred to a production-path gate with an accepted release
  disposition.
- [ ] M6 client feature matrix and reconnect/churn evidence are complete.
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
