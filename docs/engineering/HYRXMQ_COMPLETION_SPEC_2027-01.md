# HyrxMQ completion specification — persistence through production release

**Specification ID:** HYRXMQ-COMP-2027-01  
**Status:** ACTIVE — execution contract  
**Created:** 2027-01-02  
**Authority:** subordinate to [PROJECT_MANDATE.md](../PROJECT_MANDATE.md); coordinates the active v0.0.5 roadmap and [production release path](../PRODUCTION_RELEASE_PATH.md).  
**Baseline:** current `main` at specification authoring time. Each implementation/evidence record must name its exact source commit; prior workflow receipts are historical evidence and do not automatically qualify later source revisions.

## 1. Purpose and completion definition

This specification defines the remaining, verifiable work to take HyrxMQ from its currently implemented broker and selectable storage backends to a production-release candidate. It replaces ambiguous statements such as “finish persistence” with bounded gates, measurable acceptance criteria, evidence requirements and explicit exit decisions.

**Completion means all mandatory gates in Sections 5–8 are PASS, all required operator artefacts exist, and the release decision in Section 9 is recorded.** A code change, green unrelated workflow, historical test, or successful process-level fault injection is not by itself proof of production readiness.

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
| Supplementary performance run #48, [workflow](https://github.com/zharia/HyrxMQ/actions/runs/53282527558) | Paired comparison succeeded; one-hour soak p99 degradation was 25.272% against 25.0% maximum | Treat as a failed soak qualification, not a pass; check any rerun's actual conclusion before updating status |

The exact source revision and workflow run for every new result must be recorded in the ledger. If the default branch has moved, first establish the current HEAD and determine which prior results still apply.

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

**Initial ledger state at specification creation:** 0/17 gates newly closed by this specification. This is not a claim that no implementation exists: existing code and historical evidence are recorded in Section 4 and the linked engineering documents. The gate states below reflect what remains to be demonstrated against this specification.

| Gate | Initial status | Completion evidence required |
|---|---|---|
| M11-01 | OPEN — revalidate exact head | Four-mode config/startup test report |
| M11-02 | OPEN — reconcile existing tests | Exact-head semantic/recovery report |
| M11-03 | OPEN — matrix incomplete | Complete fault matrix report |
| M11-04 | OPEN — soak/repeated-cycle proof outstanding | Crash matrix and sustained-cycle report |
| M11-05 | OPEN | Target-host A/B report and raw capture |
| M11-06 | OPEN | 24-hour/100-cycle target-storage soak report |
| M12-01 | OPEN | Benchmark methodology/provenance report |
| M12-02 | OPEN | Exact-head separate Core/WASM/MQ benchmark report |
| M12-03 | OPEN — prior run failed threshold | Passing rerun and raw capture |
| M13-01 | OPEN — profile approval/storage provider needed | Approved profile and clean deployment evidence |
| M13-02 | OPEN | Four-mode lifecycle/storage matrix |
| M13-03 | OPEN | Successful restore drill and operator runbooks |
| M13-04 | OPEN | Capacity report and observability verification |
| M14-01 | OPEN | Reproducible build and immutable artefact provenance |
| M14-02 | OPEN | SBOM, scan reports and finding disposition |
| M14-03 | OPEN | Exact-candidate full qualification index |
| M14-04 | OPEN | Recorded release approval and published artefacts |

**Progress calculation:** count only PASS gates. Programme completion percentage = PASS mandatory gates ÷ 17 × 100. Report workstream completion separately using its own PASS count and denominator. OPEN, FAIL and BLOCKED are not completed. A gate may be split into sub-gates in a follow-up revision only if the denominator and prior status are updated transparently.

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
