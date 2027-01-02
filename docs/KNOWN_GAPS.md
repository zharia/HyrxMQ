# HyrxMQ known gaps and release dispositions

**Updated:** 2 January 2027 — current evidence reconciled through 2 January 2027  
**Authority:** subordinate to [Project Mandate](PROJECT_MANDATE.md) and the
[Production Release Path](PRODUCTION_RELEASE_PATH.md).  
**Product contract:** one independent, single-process AMQP broker with selectable `disabled`, `memory`, `file` and `rust-wal` modes. Persistence is disabled by default but is a supported capability; backend-specific recovery and durability guarantees require evidence. Clustering and cross-node failover remain outside scope.

This register distinguishes implementation gaps from release decisions.
A passing test is evidence only for the exact boundary exercised.

| ID | Severity / disposition | Gap or limitation | Current evidence | Required action / release treatment |
|---|---|---|---|---|
| KG-001 | **Release blocker — owner decision** | The proposed first-release contract has not been formally approved. | Single-node AMQP/TCP profile with persistence disabled by default and opt-in `file`/`rust-wal` backends, explicit authentication and supported Kubernetes minor range are documented and technically exercised. | Owner must approve the versioned support profile, non-goals and known-gap acceptance before release sign-off. |
| KG-002 | **Release blocker — workload owner input** | No production workload target or measured capacity envelope has been approved. | Fast CI and protocol tests establish correctness at tested sizes; these are not representative production capacity benchmarks. | Supply representative publish/consume rates, payload distribution, fan-out, concurrent connections, latency objectives, burst profile and memory budget. Then measure throughput, p50/p95/p99, queue growth, RSS/cgroup headroom and saturation behaviour on the intended host. |
| KG-003 | **Security sign-off required** | Production certificate lifecycle policy is incomplete: trust-store ownership, not-yet-valid handling policy, revocation expectations, renewal and rotation are not yet a documented operator contract. | All four client libraries passed positive AMQPS/mTLS with server validation and required client certificates in [interop run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767). Expired server/client certificate rejection passed in [fast CI #711](https://github.com/zharia/HyrxMQ/actions/runs/53194959655). | Document CA issuance and trust ownership, supported expiry/revocation behaviour, renewal cadence, rotation/redeploy steps and incident response. TLS certificate hot reload is not provided; certificate replacement requires process restart/redeploy. |
| KG-004 | **Qualified operational boundary** | TLS shutdown is bounded but intentionally abrupt when the serial OpenSSL read is blocked. | The TLS listener selects an async-signal-safe SIGTERM/SIGINT handler that calls `_exit(0)`; the idle-TLS-peer shutdown probe passed in [multi-client run #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767), with listener closure checked after process exit. | Document that TLS shutdown is OS-level process/socket termination, not a TLS `close_notify` handshake or message drain. Queues/unacked deliveries are discarded on process exit only in `disabled` and `memory` modes; file and Rust WAL recovery follows their documented journal/checkpoint semantics. Do not advertise graceful TLS shutdown. |
| KG-005 | **Operations gap — documented limitation** | Metrics are formatters, not an HTTP scrape endpoint. Aggregate AMQP transport byte counters and in-flight publish reassembly bytes/current admission ceiling are now exposed. Per-connection byte breakdowns, separate routing/redelivery/nack/reject/confirm counters, protocol-error taxonomy and host/process pressure remain absent. | Live channel/unacked/auth/resource/byte and in-flight admission metrics are covered by non-zero fixtures in `tests/phase10/metrics_export_test.mojo`; that focused step passed in [fast CI #670](https://github.com/zharia/HyrxMQ/actions/runs/53187279273), whose later Router test failed on an incorrect FIFO test count now corrected. | First release must not advertise an in-process `/metrics` endpoint. Use orchestrator telemetry for host/cgroup pressure; add routing/redelivery/confirm/error metrics where an operational decision depends on them. See [observability contract](OBSERVABILITY.md) and [Gate 06](engineering/GATE_06_OPERATIONS_OBSERVABILITY.md). |
| KG-006 | **Accepted limitation if documented** | Automatic client-library connection/topology recovery has not been proven. | Each client passed explicit fresh-connection reconnect after broker replacement and in-flight unacknowledged delivery requeue after a connection-only drop, with `redelivered=true`, in [interop run #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710). | State that applications must implement reconnect and topology recreation. Do not claim automatic recovery or transparent failover. Add library-specific recovery probes only if the support contract later promises it. |
| KG-007 | **Not proven — non-blocking absent an advertised guarantee** | Ordering under concurrent publishers and acknowledgement idempotence across ambiguous client disconnect windows have not been qualified as a system-wide guarantee. | Per-client nack/reject, QoS, transactions, multiple consumers and in-flight redelivery tests pass. | Document the current ordering/acknowledgement semantics. Add multi-publisher ordering and duplicate/ambiguous-ack probes before advertising stronger guarantees. |
| KG-008 | **Supply-chain review required** | The CI scan threshold is enforced, but residual Medium/Low findings still require triage and an explicit remediation/exception record. | Kubernetes lifecycle [run #76](https://github.com/zharia/HyrxMQ/actions/runs/53192893386) passed source/image Trivy scans, CycloneDX SBOM generation and the no-HIGH/no-CRITICAL threshold on Kubernetes 1.36.8, 1.37.0 and 1.38.0. The retained report contains 51 package/CVE occurrences across 18 unique CVEs (15 Medium, 3 Low); source scan results contain zero vulnerability/misconfiguration findings. | Use [the 1 January 2027 scan-triage report](security/SCAN_TRIAGE_2027-01-01.md) for the remaining GCC/libstdc++/glibc binary reachability review, safe runtime-package minimisation, package remediation and owner-approved residual exceptions. The pinned Flare OpenSSL API review and runtime linkage assertion are complete. Repeat scans on the exact published digest. A passing threshold is not a claim of zero vulnerabilities or a formal risk acceptance. |
| KG-009 | **Release engineering blocker** | No final, published versioned application image digest, source-to-image provenance/attestation, signed release decision or release-candidate bundle exists yet. | The renderer rejects mutable image tags and requires a sha256 digest; the base image is digest-pinned; CI retains build and SBOM evidence. | Build from a clean, pinned checkout; publish the image, digest, checksums, SBOM, provenance and release notes; qualify that exact digest and record the signed release decision. |
| KG-010 | **Accepted limitation — operator responsibility** | Log collection and rotation are not broker-managed; structured JSON is emitted to stdout. | Runtime stdout, severity filtering, redaction, two-connection lifecycle/method/broker-operation correlation passed in [interop run #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710). | Configure container-runtime or journald collection, retention and access controls. HyrxMQ does not open or rotate log files; complete distributed tracing is not claimed. |

## Qualification status

**Exact-head refresh — 2 January 2027, source revision `5373748`:**
[Hyrx fast CI #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306316)
passed 5/5 jobs (105 steps), including native/module builds, Router regressions,
WSS/TLS, browser compatibility, dashboard and container-image builds.
[Hyrx qualification #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306295)
has passed 6/7 jobs so far: phases 0–8, integration/fuzz/performance/unit,
HyrxWASM 250,000-cycle soak, and the persistence/recovery E2E. Phase 9–10
security/lifecycle qualification remained active at this documentation update.
[Four-client interoperability #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306265)
passed logging correlation, active-peer shutdown, Node/Java/Go and Pika
AMQP/mTLS and large-body/consumer-push suites; broker-replacement reconnect
and in-flight redelivery stages remained active. Do not treat either active
workflow as green until its final job conclusion is successful.

The persistence E2E exact-head receipt includes Rust-WAL durable publish and
restart recovery with ordinal continuation, Router checkpoint-publication
EIO propagation, WAL fsync EIO propagation, native-file SIGKILL recovery,
EACCES containment and EROFS containment. Target-host storage A/B and sustained
rotation/checkpoint/recovery soak remain separate M1.1 exit gates; injected
filesystem errors do not prove physical disk-full or host power-loss behaviour.


The current machine-readable client matrix is
[`interop_client_feature_matrix.json`](../program-increments/v0.0.5/reports/interop_client_feature_matrix.json).
The principal current receipts are:

- [Fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600):
  broker and Router regression, production image, auth guard, TLS/WSS,
  credential rotation, metrics/logging, ACL, auth-rate limiting and all named
  AMQP parser/fuzz regressions passed.
- [Four-client interop #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710):
  Node, Java, Go and Pika mTLS, heartbeat, transaction, consumer, QoS,
  nack/reject, in-flight disconnect redelivery and lifecycle probes passed.
- [Integrated four-client requalification #169](https://github.com/zharia/HyrxMQ/actions/runs/53193330767):
  Pika lifecycle 25/25, Node/Java/Go three-cycle broker replacement,
  connection-only in-flight redelivery for all four clients, and bounded
  idle-TLS-peer process termination passed.
- [Expiry-vector requalification #700](https://github.com/zharia/HyrxMQ/actions/runs/53194959655):
  PASS — an expired but correctly chained client certificate was rejected
  with an explicit certificate-expired TLS alert; an expired server leaf
  signed by the trusted CA and matching the requested hostname was rejected
  with X.509 verification code 10.
- [Kubernetes lifecycle #76](https://github.com/zharia/HyrxMQ/actions/runs/53192893386):
  Kubernetes 1.36.8, 1.37.0 and 1.38.0 matrices passed, including image
  scanning, SBOM generation, manifest digest enforcement and lifecycle tests.
  Current manifest requalification is tracked separately in
  [run #76](https://github.com/zharia/HyrxMQ/actions/runs/53192893386).
- [Bounded failure/backpressure run #42](https://github.com/zharia/HyrxMQ/actions/runs/53190937674):
  PASS — eight-consumer cancellation with exact 200-message accounting,
  200-message queue-exhaustion round-trip, 100/100 rapid reconnects and
  50/50 malformed-frame handshakes while the broker remained healthy.
  passed the eight-consumer cancel scenario, exact per-message accounting,
  slow-consumer drain, 100 rapid reconnects and 50 malformed-frame handshakes.
  The consumer-cancellation ownership defect found during qualification is
  fixed: only the cancelling consumer's unacknowledged deliveries are requeued.
  [Fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600)
  includes consumer ownership and bulk prefetch ACK/NACK Router regressions.
- [Runtime observability probe](https://github.com/zharia/HyrxMQ/actions/runs/53180640475)
  verifies per-connection correlation across lifecycle, AMQP method-dispatch
  and selected broker-operation events for two concurrent sessions.

| KG-011 | **Operations gap — not advertised** | Broker-managed backup/restore and point-in-time recovery tooling are not provided. | Native file and Rust WAL restart recovery, checkpoints and failure containment are qualified; these do not constitute a backup/restore workflow. | Document an offline/consistent snapshot procedure and restore validation for each backend before advertising backup/restore objectives. |
| KG-012 | **Production workload qualification required** | Persistent-volume capacity, latency, filesystem semantics and provider-specific failure behaviour have not been qualified across production storage providers. | Local CI filesystem E2E covers restart, SIGKILL, EACCES, EROFS and fsync failure paths. | Qualify the actual production volume class, ownership, capacity, latency, sync semantics, monitoring and recovery objectives before deployment. |

## Explicit non-gaps

The following remain deliberate product-scope exclusions: replication,
clustering, distributed failover and concurrent AMQP/admin-HTTP listener
tiers. Durable queues/messages, WAL/fsync, broker restart recovery and
persistent-volume use are supported capabilities, not scope exclusions.
Backup/restore automation and production-volume qualification remain tracked
gaps above. See [Project Mandate](PROJECT_MANDATE.md).
