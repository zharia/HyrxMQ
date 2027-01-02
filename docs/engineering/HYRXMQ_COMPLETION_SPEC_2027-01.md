# HyrxMQ completion specification — persistence through production release

**Specification ID:** HYRXMQ-COMP-2027-01  
**Status:** ACTIVE — execution contract  
**Created:** 2027-01-02  
**Authority:** subordinate to [PROJECT_MANDATE.md](../PROJECT_MANDATE.md); coordinates the active v0.0.5 roadmap and [production release path](../PRODUCTION_RELEASE_PATH.md).  
**Baseline:** current `main` at specification authoring time. Each implementation/evidence record must name its exact source commit; prior workflow receipts are historical evidence and do not automatically qualify later source revisions.

## 1. Purpose and completion definition

This specification defines the remaining, verifiable work to take HyrxMQ from its currently implemented broker and selectable storage backends to a production-release candidate. It replaces ambiguous statements such as “finish persistence” with bounded gates, measurable acceptance criteria, evidence requirements and explicit exit decisions.

**Completion means all mandatory gates in Sections 5–8 are PASS, all required operator artefacts exist, and the release decision under M14-04 is recorded.** A code change, green unrelated workflow, historical test, or successful process-level fault injection is not by itself proof of production readiness.

The work is divided into four ordered workstreams:

1. **M1.1 — Persistence correctness and backend qualification**
2. **M1.2 — Performance certification**
3. **M1.3 — Deployment and operational qualification**
4. **M1.4 — Release-candidate certification**

Work may be parallelised where dependencies permit. No later workstream can waive a failed correctness or durability gate.

## 2. Product contract and non-goals

### 2.1 Normative storage modes

| Mode | Meaning | Restart state |
|---|---|---|
| `disabled` | No journal; default broker mode | State is lost |
| `memory` | In-process volatile journal | State is lost |
| `file` | Native Mojo file journal | Backend-specific recovery |
| `rust-wal` | Rust segmented WAL plus HyrxMQ checkpoint sidecar | WAL/checkpoint recovery |

HyrxMQ is a complete broker. Persistence is an opt-in broker capability, not a removed or deprecated feature. HyrxWASM embedded execution remains in-memory-only. `file` and `rust-wal` require an explicitly configured writable persistent storage location. No backend may silently fall back to another mode after an error.

### 2.2 Explicit non-goals

- No distributed consensus, clustering, replication or automatic cross-node failover.
- No production migration/import/rollback product feature for legacy WALs: the current repository record states that no deployed legacy WALs exist. Keep the isolated migration verifier as regression material only unless deployment evidence changes this premise.
- No claim of host-power-loss, controller-cache-loss or physical-device durability based solely on SIGKILL or injected syscall errors.
- No change to the default storage mode as part of this qualification.
- No benchmark threshold may be relaxed merely to turn a failed run green.

## 3. Rules of execution and evidence

1. Work directly on the repository default branch; do not create a branch or PR without explicit authorisation.
2. Batch related implementation, tests and documentation changes. Keep each commit reviewable and scoped.
3. Update this specification's gate ledger, the relevant engineering document and `102_status.yaml` as work advances.
4. Every PASS entry must include: source commit SHA, workflow/test/report URL or repository path, exact command/workflow where applicable, measured result, and date.
5. Every FAIL or BLOCKED entry must include the observed result, reproducible evidence, impact, owner/action, and the condition that will clear it.
6. Historical evidence remains labelled historical. Re-run qualification on the exact source revision proposed for release.
7. Separate implementation completion from qualification completion and release approval.
8. Record raw benchmark/soak captures, not only summary ratios. Preserve machine, OS/kernel, CPU, governor, storage device/filesystem/mount options, toolchain, binary revision, workload, sample count and run order.
9. Do not describe a test as proving a failure mode broader than the fault actually injected.
10. Use the exact gate IDs below in commits, reports and status updates.

### Status vocabulary

- `NOT_STARTED`: no execution evidence exists.
- `OPEN`: work or qualification remains.
- `PASS`: every acceptance criterion is met with linked evidence for the relevant revision.
- `FAIL`: a criterion was exercised and failed.
- `BLOCKED`: external prerequisite unavailable; blocker and required input are named.
- `WAIVED`: permitted only for a genuinely optional criterion, with explicit rationale and owner approval. Mandatory correctness, durability and security gates cannot be waived by this document.

## 4. Current evidence baseline (not blanket completion)

The following receipts are useful starting evidence. They are not a substitute for checking current workflow state or rerunning exact-head acceptance.

| Evidence | Recorded result | Boundary |
|---|---|---|
| [Fast CI #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306316) at `5373748d380f08efd29861d5d2d909102324d6b2` | 5/5 jobs, 105 steps, PASS | Historical exact-head build/regression and configuration evidence |
| [Full qualification #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306295) at the same revision | 7/7 jobs, 60 steps, PASS | Includes persistence E2E, HyrxWASM soak; not proof of physical device/power-loss behaviour |
| [Four-client interoperability #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306265) at the same revision | 35/35 steps, PASS | Pika, Node, Java and Go exercised feature matrix; exact advertised subset only |
| [M1.1 adoption gates](engineering/M1.1_RUST_WAL_ADOPTION_GATES.md) | Documents Rust WAL integration, checkpoint/reclamation and process-crash/failure tests | Target-host A/B benchmark and sustained target-storage soak remain open in that record |
| Performance run #48, [workflow](https://github.com/zharia/HyrxMQ/actions/runs/53282527558), [review](../../program-increments/v0.0.5/reports/M1.2_RUN48_PERFORMANCE_REVIEW.md), [raw artifact](https://github.com/zharia/HyrxMQ/actions/runs/53282527558/artifacts/18463439305) | Broker certification 10/10 PASS; paired same-host comparison PASS; one-hour soak FAIL at 25.2722% p99 degradation | Historical failed soak; source 120 commits behind current. Superseded as latest diagnostic by run #68, not erased from audit trail |

The exact source revision and workflow run for every new result must be recorded in the ledger. If the default branch has moved, first establish the current HEAD and determine which prior results still apply.



### Evidence reconciliation performed 2027-01-02

The latest fast CI #31 job steps explicitly passed the supported-mode/invalid-combination configuration check; interop #31 passed the four-mode startup-event/field assertions. The storage-mode script also verifies the explicit `disabled` override ignores a dormant path and malformed dormant WAL tuning. This establishes meaningful implementation/test coverage for M11-01, but the current evidence does not demonstrate every required inaccessible/corrupt-storage startup case, so the gate remains OPEN.

The exact-head full qualification #31 job passed the broker Rust-WAL checkpoint/restart harness, Router checkpoint-publication EIO propagation, WAL segment fsync EIO propagation, native-file SIGKILL recovery, read-only filesystem containment and EROFS append containment. The complete 7-job/60-step qualification and 5-job/105-step fast CI receipts are linked above. This supports the existing implementation but does not cover every M11-02/M11-03 acceptance row: notably the full ACK/requeue/redelivery semantics across restart for both durable backends, ENOSPC, and all directory-sync/recovery/reclamation failure points remain to be evidenced.

The current qualification workflow runs phase 0–10 product tests and the named persistence E2E job. The older detailed checkpoint process-crash and prefix-reclamation matrices are recorded in the engineering history, but a fresh exact-head receipt for the full matrix is not present in qualification #31. M11-04 therefore remains OPEN until that matrix is re-run and linked.

The run #48 performance artifact has now been inspected. Certification was 10/10 PASS; the paired same-host comparison passed (baseline R=1.045, current R=1.040, delta -0.005, five repetitions); however the 3,600-second soak failed p99 drift at 25.2722% versus the 25.0% maximum. RSS growth was 0.0%, FD growth 1, and the run recorded 360,000 latency operations with zero errors. Attempt 2 remains pending with no jobs. The workflow source `713e2c65f9152b3b0c5ab2dfaccc07135082efed` is 120 commits behind `5373748d380f08efd29861d5d2d909102324d6b2`; therefore none of these performance results closes a current-source performance gate. See [the detailed review](../../program-increments/v0.0.5/reports/M1.2_RUN48_PERFORMANCE_REVIEW.md).

The later [performance profile #68](https://github.com/zharia/HyrxMQ/actions/runs/53294071110), [review](../../program-increments/v0.0.5/reports/M1.2_RUN68_PERFORMANCE_REVIEW.md) and [raw artifact](https://github.com/zharia/HyrxMQ/actions/runs/53294071110/artifacts/18466349488) were also inspected. Run #68 passed 10/10 broker certification checks, its five-repetition same-host comparator (R=1.051 to R=1.068, delta +0.017), and a 3,600-second soak: 360,000 latency operations, zero errors, 0% RSS growth, FD growth 1, and p99 degradation 0.0531% against the 25.0% maximum. Its source `727f46dc34a2e154bb277c70a783db7798bab352` is 34 commits behind current product source `5373748d380f08efd29861d5d2d909102324d6b2`; intervening commits change queue, broker, configuration/listener and WASM code. Run #68 therefore supersedes run #48 as the latest completed diagnostic, but neither closes M12-02/M12-03 for the current source. The #48 failure remains historical evidence; its pending rerun is no longer the latest completed profile.



The first exact-head run after wiring the crash matrices, [qualification #53302353952](https://github.com/zharia/HyrxMQ/actions/runs/53302353952), passed the persistence/recovery job. Its log records `CHECKPOINT_PROCESS_CRASH=PASS (14 syscall boundaries)` and `CHECKPOINT_RECLAIM_CRASH=PASS (8 deletion/directory-sync boundaries)`; all 22 cases were followed by successful fresh-process recovery. The complete workflow was still running in other phase jobs at the time of this update, so no overall workflow conclusion is inferred from the completed persistence job alone.

The current full qualification [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53305336829), source `d0c0c9b0fef7663af451bae2c2cd6e1d0d2a84d4`, has passed the Phase 0–2 core semantics job after the obsolete tail-requeue assertions were replaced with head-priority/FIFO assertions. Other qualification jobs were still running at the time of this update; the workflow is not yet a PASS.

A repeated-cycle WAL boundedness harness has now been added: `scripts/checkpoint_cycle_soak_harness.sh` builds and runs `checkpoint_cycle_soak`, which performs 100 append/sync/checkpoint-prefix-reclamation/reopen cycles, verifies global ordinal continuity, replays each cycle's records before reclamation, and asserts at most one retained segment after each checkpoint (at most two transiently after the next append). It is wired into the persistence job in commit `13a28d57b85a016c7b56354fc4696568163a447b`; the resulting exact-head qualification is pending. This is a deterministic WAL lifecycle soak, not the separate 24-hour deployment-storage qualification.

A separate directory-metadata failure test has also been added. `scripts/directory_sync_failure_harness.sh` builds a Rust FFI fixture and uses a narrowly scoped `LD_PRELOAD` shim to inject EIO only when the WAL parent directory is fsynced during prefix reclamation. The fixture requires the FFI call to return an error and verifies that the injector fired. It is wired into the persistence job by commit `dd91c2e90e8361a62a77420aa1bca9c246a91f69`; exact-head execution is pending. This models a directory-fsync syscall failure, not a real controller/device power-loss event.

The broker-level settlement/recovery and ENOSPC harnesses passed on both durable backends in qualification #40 and again in [qualification #42](https://github.com/zharia/HyrxMQ/actions/runs/53305336829), persistence job. Assertions cover durable publish, ACK, NACK/requeue, redelivery, forced termination, recovery of the unacked message, no duplicate after ACK, ENOSPC publish rejection, broker health and absence of the failed publish after restart. Run #42 remains in progress in other phase jobs; the persistence job itself is green.



The first run of the broker settlement harness, qualification #37, exposed the requeue-order defect and passed ENOSPC on both backends. The dedicated priority FIFO was implemented in `840851e`. Initial regression run #40 failed two phase-0–2 assertions that still expected the obsolete tail-requeue behaviour; those tests were corrected in `692466a` and `d0c0c9b`. In [qualification #42](https://github.com/zharia/HyrxMQ/actions/runs/53305336829), the phase-0–2 core job passed and the persistence E2E job passed, including both durable backends. Phase 6–8 and phase 9–10 jobs were still running at last check, so the overall qualification remains OPEN.

## 5. M1.1 — Persistence correctness and backend qualification

**Objective:** prove the four storage modes behave according to their documented contracts, and prove the two durable backends recover broker state correctly under the declared failure model.

### M11-01 — Storage-mode contract and startup observability

**Acceptance**
- [ ] Test all four modes: `disabled`, `memory`, `file`, `rust-wal`.
- [ ] Verify selected mode, journal-enabled and persistence-enabled fields in both `storage.mode.selected` and `listener.started`.
- [ ] Verify `disabled` overrides inherited path/WAL settings without opening storage.
- [ ] Verify missing, invalid, inaccessible or corrupt explicitly selected durable storage fails visibly; no silent fallback.
- [ ] Verify the operator documentation and deployment examples agree with runtime precedence and defaults.

**Evidence:** exact-head automated test report plus captured structured startup events for each mode.

**New exact-head harness:** `scripts/storage_startup_failure_harness.sh` now starts all four modes and checks both `storage.mode.selected` and `listener.started` fields (`storage_mode`, `journal_enabled`, `persistence_enabled`). It also requires startup failure for invalid file/WAL path types, inaccessible WAL storage (when running unprivileged), and a corrupted Rust-WAL outer CRC. The harness is wired into qualification run #54 at source `92804c0b262d58ebf58853c7094f43c9a4e858e6`; result pending. M11-01 remains OPEN until that exact-head test passes and its diagnostics are reviewed.

### M11-02 — Journal semantic equivalence and recovery invariants

**Acceptance**
- [ ] Existing journal golden bytes and topology-recovery tests pass unchanged.
- [ ] Recovery reconstructs exchanges, queues, bindings, messages, properties, delivery/redelivery state and the next global ordinal.
- [ ] Replay preserves global ordinal continuity across checkpoint-filtered suffixes and multiple physical segments.
- [ ] Invalid inner journal frames, invalid checkpoints and complete outer-frame CRC failures fail closed.
- [ ] Acknowledgement, requeue, redelivery and ordering semantics are tested across restart for each durable backend.
- [ ] Volatile modes demonstrably start empty after process restart.

**Evidence:** named tests, exact-head CI and machine-readable assertion summary.

### M11-03 — Durability boundary and error containment

**Acceptance**
- [ ] For each durable backend, document exactly when append, sync/fsync and directory metadata become durable.
- [ ] Prove that an operation is not acknowledged as durable before its required barrier succeeds.
- [ ] Inject and verify containment for EIO, ENOSPC (or equivalent deterministic full-device simulation), EACCES and EROFS at append, sync, checkpoint publication, directory sync, recovery and reclamation paths where applicable.
- [ ] A failed durability barrier is surfaced to the caller, poisons/closes the affected backend as designed, and cannot be mistaken for a successful mutation.
- [ ] Verify the broker does not continue writing beyond known corruption or silently replace the selected backend.
- [ ] State explicitly which tests model syscall failure, process termination, host crash and physical-device failure. Do not conflate them.

**Evidence:** fault matrix with injection point, expected outcome, observed outcome and linked test/log for every row. Missing rows remain OPEN.

### M11-04 — Rust WAL checkpoint, rotation and reclamation

**Acceptance**
- [ ] Checkpoint contents are deterministic and complete for all broker state required for recovery.
- [ ] Checkpoint publication is atomic and the checkpoint plus parent-directory durability ordering is explicit.
- [ ] Reclamation occurs only after a valid checkpoint is committed and only for fully covered WAL segments.
- [ ] Crash matrix covers every publication boundary and before/after each covered-segment deletion.
- [ ] Recovery from a checkpoint plus surviving suffix preserves exact state and next ordinal.
- [ ] Repeated checkpoint/reclamation cycles do not leak descriptors, retain unbounded segments or delete recoverable history.
- [ ] The newest segment retention and writer-lock ownership invariants remain intact.

**Evidence:** checkpoint/reclamation test report, crash matrix and segment/ordinal assertions.

### M11-05 — Native-file versus Rust-WAL target-host A/B benchmark

**Acceptance**
- [ ] Run the existing `pixi run persistence-ffi-benchmark-capture` on the declared target host, with competing workloads quiescent.
- [ ] Capture at least five paired samples per backend and retain per-sample data; alternate backend order to reduce order bias.
- [ ] Record hardware, OS/kernel, filesystem, mount options, storage device, compiler/toolchain, commit and benchmark parameters.
- [ ] Report throughput, p50/p95/p99 latency, CPU, RSS, write volume, sync cost and variance; separate Mojo buffer-copy and FFI-crossing overhead where the harness supports it.
- [ ] Explain any outlier and repeat invalid runs; do not discard valid adverse samples.
- [ ] Make an explicit backend decision: retain native `file` as default durable implementation and Rust WAL as opt-in, or propose a separately reviewed change supported by evidence. This qualification does not itself change defaults.

**Evidence:** committed report at `program-increments/v0.0.5/reports/M1.1_TARGET_HOST_AB_BENCHMARK.md` (or successor path), raw capture, exact command and host identity. Hosted-runner data is supplementary only.

### M11-06 — Sustained target-storage rotation/checkpoint/recovery soak

**Acceptance**
- [ ] Run on the intended deployment storage class/device and filesystem, not solely on a hosted ephemeral runner.
- [ ] Exercise continuous publish/consume/ack/requeue load while forcing repeated segment rotation, checkpoint publication, reclamation and restart/recovery cycles.
- [ ] Run for at least 24 continuous hours and at least 100 completed checkpoint/reclamation cycles; if the workload cannot produce 100 cycles in 24 hours, continue until both thresholds are met.
- [ ] Maintain exact message accounting and verify no acknowledged durable message is lost, duplicated unexpectedly, reordered beyond the declared contract or resurrected after acknowledgement.
- [ ] Record p50/p95/p99, throughput, RSS, FD count, segment count/bytes, checkpoint duration, recovery duration and error counts at fixed intervals.
- [ ] Require zero unexplained data-integrity errors, zero unbounded descriptor/RSS/segment growth, and successful recovery after each planned restart.
- [ ] Document the tested storage stack and its limitations. This soak does not prove untested device power-loss behaviour.

**Evidence:** raw time-series capture, workload/configuration, restart log, integrity reconciliation and signed summary report.

### M1.1 exit gate

M1.1 is PASS only when M11-01 through M11-06 are PASS. The existing adoption record may be updated to reflect these results, but no checklist item is complete merely because a historical workflow once passed.

## 6. M1.2 — Performance certification

**Objective:** produce repeatable, honest performance claims for Hyrx Core, HyrxWASM and the HyrxMQ broker without mixing their workloads or hiding regressions.

### M12-01 — Benchmark methodology and provenance

- [ ] Inventory benchmark suites and classify each as Core, embedded/WASM, transport, AMQP broker, persistence or cross-broker comparison.
- [ ] Pin client versions, payload distributions, concurrency, topology, QoS, message durability, acknowledgement/confirm behaviour and broker configuration.
- [ ] Separate open-loop from closed-loop tests and report coordinated-omission handling.
- [ ] Preserve raw samples, environment metadata, source revision and runner identity.
- [ ] Publish results with units, sample count, variance and confidence/dispersion; avoid unsupported universal superiority claims.

### M12-02 — Exact-head performance regression suite

- [ ] Re-run the required fast benchmark profile on the release candidate.
- [ ] Re-run paired same-host comparisons with consistent binaries, workload, resource limits and run order.
- [ ] Report throughput and p50/p95/p99 latency, CPU, RSS, FD growth and error rate.
- [ ] Keep separate tables for Hyrx Core, HyrxWASM and HyrxMQ broker.
- [ ] Preserve established thresholds; a threshold change requires a documented rationale and explicit approval, never a silent relaxation.

### M12-03 — One-hour soak closure and extended stability

- [ ] Re-run the one-hour soak that previously measured 25.272% p99 degradation against a 25.0% maximum.
- [ ] Verify the rerun workflow's actual terminal conclusion and exact source commit.
- [ ] If it fails, diagnose the regression and correct the cause; do not waive the threshold by rounding.
- [ ] Require p99 degradation at or below 25.0%, RSS growth within the existing threshold, FD growth within the existing threshold, and no integrity/error regressions.
- [ ] Run the full persistence soak in M11-06 separately; do not treat a generic broker soak as persistence qualification.

**Evidence:** benchmark report and raw captures in repository, with workflow links and exact source commit.

### M1.2 exit gate

M1.2 is PASS only when M12-01 through M12-03 are PASS and the README's published performance tables accurately distinguish Core, WASM and broker measurements.

## 7. M1.3 — Deployment and operational qualification

**Objective:** demonstrate that the documented deployment can be installed, configured, restarted, recovered, backed up and operated without relying on undocumented manual intervention.

### M13-01 — Golden deployment profile

- [ ] Freeze one supported first-release profile: single broker instance, one replica, explicitly bounded resources, authenticated access and declared listener/security settings.
- [ ] Verify Docker and Kubernetes configuration defaults to `disabled`; no PVC is required in that mode.
- [ ] Verify `file` and `rust-wal` profiles mount the correct writable persistent path and use a non-root UID/GID with least privilege.
- [ ] Validate path ownership, permissions, fsGroup/security context and mount behaviour against the selected storage class.
- [ ] Record exact image digest, source SHA, base-image digest and toolchain/dependency provenance.

### M13-02 — Lifecycle and storage matrix

- [ ] Clean install, start, stop, restart, container replacement and Kubernetes pod reschedule for `disabled`, `memory`, `file` and `rust-wal`.
- [ ] Verify volatile modes return empty after restart and persistent modes recover exact expected state.
- [ ] Verify PVC detach/reattach and mount-permission failure produce documented, observable outcomes.
- [ ] Verify bounded graceful shutdown and forced termination behaviour.
- [ ] Confirm no replica/HA claim is implied by single-instance Kubernetes orchestration.

### M13-03 — Backup, restore and operator runbooks

- [ ] Define a consistent backup procedure for each durable backend, including checkpoint/WAL coordination and quiescence requirements.
- [ ] Restore into a clean environment and verify exact topology/message/delivery state and ordinal continuity.
- [ ] Document retention, encryption, access control, restore validation and recovery-point/recovery-time assumptions.
- [ ] Document storage-full, read-only filesystem, corruption, failed mount, failed checkpoint, failed restart and credential/TLS renewal response.
- [ ] Include commands, expected output, rollback boundaries and escalation criteria.

### M13-04 — Capacity and observability

- [ ] Derive CPU/memory/connection/message/queue/exchange/unacked limits from measured workload results.
- [ ] Set broker memory ceiling below container limit with measured headroom.
- [ ] Verify startup, readiness, liveness, graceful termination and structured storage-mode/failure logs.
- [ ] Document current management/metrics endpoint limitations; do not configure probes or scrapes for endpoints the binary does not serve.
- [ ] Verify alerts/runbook signals for storage failures, recovery failures, resource pressure and unexpected mode selection.

**Evidence:** clean-environment deployment workflow, rendered manifests, image digest, lifecycle/recovery report, backup/restore drill and operator runbook.

### M1.3 exit gate

M1.3 is PASS only when M13-01 through M13-04 are PASS for the selected deployment profile. If the target storage provider/host is not yet selected, storage-specific gates remain BLOCKED; do not substitute an invented environment.

## 8. M1.4 — Release-candidate certification

**Objective:** produce a reproducible, auditable release candidate whose source, binaries, images, security posture, documentation and acceptance evidence are bound together.

### M14-01 — Source and build reproducibility

- [ ] Clean-checkout build from the exact release commit.
- [ ] Record compiler/toolchain, dependency lockfiles, build flags and base-image digests.
- [ ] Produce versioned binaries/images and checksums; bind image digests to source SHA.
- [ ] Verify supported platforms and installation paths from a clean environment.

### M14-02 — Security and supply-chain closure

- [ ] Run source and image vulnerability scans and produce an SBOM.
- [ ] Triage every HIGH/CRITICAL finding; document owner-approved exceptions for residual findings.
- [ ] Verify secrets are absent from source, images, logs, examples and release artefacts.
- [ ] Re-run authentication, TLS/mTLS, authorization, malformed-input and dependency checks on the exact release candidate.

### M14-03 — Full release qualification

- [ ] Run fast CI, full product qualification, client interoperability, stress/failure acceptance, Kubernetes lifecycle and performance workflows on the exact release commit/image.
- [ ] Confirm all mandatory jobs and steps pass; link run IDs and source/image digests.
- [ ] Run clean install → configure → connect with independent AMQP client → publish → consume → acknowledge → inspect → restart/recover according to selected storage mode.
- [ ] Confirm the release notes, configuration reference, persistence contract, deployment guide, migration note (stating no legacy migration is required), known gaps and operator runbooks agree.

### M14-04 — Release decision

- [ ] Produce a release evidence index mapping every mandatory gate to its report/test/workflow.
- [ ] List all residual known gaps, their severity, operational impact and disposition.
- [ ] Obtain explicit owner approval of the production profile, supported platform matrix and residual risk.
- [ ] Tag and publish only after all mandatory gates are PASS and artefacts/checksums/SBOM are available.

### M1.4 exit gate

M1.4 is PASS only when M14-01 through M14-04 are PASS and the release decision is recorded. A successful CI run alone does not authorise publication.

## 9. Programme dependency path

```text
M1.1 persistence correctness
  ├─ M11-01 storage contract
  ├─ M11-02 semantic recovery
  ├─ M11-03 durability/error matrix
  ├─ M11-04 checkpoint/rotation/reclamation
  ├─ M11-05 target-host A/B
  └─ M11-06 target-storage soak
          |
          v
M1.2 performance certification
  ├─ M12-01 methodology/provenance
  ├─ M12-02 exact-head regression
  └─ M12-03 one-hour soak closure
          |
          v
M1.3 deployment/operations qualification
  ├─ M13-01 golden deployment profile
  ├─ M13-02 lifecycle/storage matrix
  ├─ M13-03 backup/restore/runbooks
  └─ M13-04 capacity/observability
          |
          v
M1.4 release-candidate certification
  ├─ M14-01 reproducible artefacts
  ├─ M14-02 security/SBOM
  ├─ M14-03 exact-candidate qualification
  └─ M14-04 approval and publication
```

M1.2 methodology and harness work may proceed alongside M1.1. Deployment automation and runbook drafting may proceed alongside M1.1/M1.2. Final deployment storage acceptance depends on M1.1; final release qualification depends on all prior exit gates.

## 10. Live tracking ledger

**Current audited ledger state:** 0/17 mandatory gates are fully PASS under the acceptance criteria. This is not a claim that no implementation exists: implementation and sub-gate evidence are recorded above. Each gate remains OPEN, FAIL or BLOCKED until every acceptance criterion is satisfied on the required source revision and target environment.

| Gate | Current status (2027-01-02 audit) | Evidence / precise outstanding condition |
|---|---|---|
| M11-01 | OPEN — core mode contract exercised | Fast CI #31 config validation and interop #31 startup fields pass. Explicit disabled override is tested. Add runtime startup tests for inaccessible/corrupt selected durable storage and capture structured events for each mode. |
| M11-02 | CORE MATRIX PASS; full qualification #42 running | The defect was fixed by `840851e8fca5cf2c897225b6b98461cb6397b93e`. Run #40 on the earlier `b8df9e8` revision passed the persistence E2E job (including both-backend durable settlement/recovery), but failed two core tests that still encoded tail-requeue semantics. Those assertions were corrected in `692466a`/`d0c0c9b`; exact-head core suite in qualification #42 passed. Full qualification #42 remains open until all jobs complete. |
| M11-03 | OPEN — append ENOSPC PASS; directory-sync EIO harness wired | Run #42 persistence job passed deterministic ENOSPC for both `file` and `rust-wal`, with AMQP 541, broker health retained and failed publish absent after restart. Existing checkpoint EIO, WAL fsync EIO, EACCES and EROFS tests pass. New parent-directory fsync EIO fixture is wired in commit `dd91c2e`; exact-head result pending. Recovery/reclamation error matrix remains open. |
| M11-04 | OPEN — 22/22 crash boundaries PASS; 100-cycle test wired | Run #42 persistence job passed 14 checkpoint-publication and 8 WAL reclamation crash boundaries with fresh-process recovery. New 100-cycle WAL rotation/reclamation/reopen soak is wired in commit `13a28d5`; exact-head result pending. The 24-hour target-storage soak remains separately blocked. |
| M11-05 | BLOCKED — target host not declared | Capture requires intended deployment host, storage device/filesystem/mount options and a quiet workload window. Hosted-runner A/B is not a substitute. |
| M11-06 | BLOCKED — target storage not declared | Requires selected production storage class/device and a 24-hour/100-cycle soak. No target storage environment has been supplied or qualified. |
| M12-01 | OPEN — methodology incomplete | Benchmark methodology exists, but a complete inventory/provenance and open-loop overload methodology for the claimed production envelope is not yet evidenced. |
| M12-02 | OPEN — useful results are stale-revision | Run #48 same-host comparator passed, but its source is 120 commits behind current qualification source. Re-run the full performance profile on current source and retain separate Core/WASM/MQ reports. |
| M12-03 | OPEN — run #68 soak PASS on stale source | Run #48 failed at 25.2722%; later run #68 passed at 0.0531% p99 degradation over 3,600 seconds. Run #68 source is 34 commits behind current product source; exact-current-source profile required. |
| M13-01 | BLOCKED — profile/storage approval outstanding | Proposed single-instance profile exists; owner approval, selected storage provider and PVC/UID/GID qualification are outstanding. |
| M13-02 | OPEN — volatile lifecycle only | Kubernetes lifecycle matrix passed on an earlier source revision. Persistent PVC attach/restart/recovery and four-mode clean-install lifecycle remain to be evidenced on the selected storage class. |
| M13-03 | OPEN — runbook exists; restore drill absent | Operator runbook is published, but a consistent durable-backend backup/snapshot and clean restore drill with integrity reconciliation is not evidenced. |
| M13-04 | OPEN — partial observability | Structured logs and current metrics exist. Production capacity envelope, measured resource headroom and full operational alert/metrics taxonomy remain open. |
| M14-01 | OPEN | Base-image and build controls exist; actual versioned release binaries/images, checksums and source-to-image provenance for the RC are not produced. |
| M14-02 | OPEN | Prior Kubernetes CI generated SBOM/scans for its tested image. Exact release-candidate artefact scan, complete finding disposition and provenance are outstanding. |
| M14-03 | OPEN | No exact final RC has passed the full cross-workflow qualification matrix. |
| M14-04 | BLOCKED — release authority | Owner approval and signed release decision cannot occur until mandatory gates, production profile and residual risks are closed. |

**Progress calculation:** count only PASS gates. Current programme completion = 0/17 = 0%. This strict gate-level percentage deliberately does not count partial implementation or stale-revision evidence. Report sub-gate evidence separately; OPEN, FAIL and BLOCKED are not completed. A gate may be split into sub-gates in a follow-up revision only if the denominator and prior status are updated transparently.

### Required progress report format

At each milestone report:

- **Overall:** `n/17 PASS = x%`; list OPEN, FAIL and BLOCKED counts.
- **Workstream:** `n/N PASS = x%` for M1.1, M1.2, M1.3 and M1.4 independently.
- **Changed since prior report:** gate IDs, source commit, files changed.
- **Evidence:** workflow URLs, test names, report paths, exact measured values.
- **Outstanding:** exact gate IDs and the next concrete action.
- **External dependency:** name the host, storage provider, approval or credential required; never disguise an external blocker as implementation progress.

## 11. Change control and specification completion

Any proposed change to a threshold, failure model, supported backend, default mode, workload, target platform or mandatory gate must update this specification and the relevant normative product document in the same change. Record why the previous criterion was invalid or no longer applicable and preserve the old result for auditability.

This specification itself is complete when it is committed and linked from the active M1.1 adoption record, persistence guide, production release path and v0.0.5 roadmap. The product work is complete only when Section 10 records 17/17 mandatory gates PASS and Section 8's release decision is approved.
