# HyrxMQ known gaps and release dispositions

**Updated:** 1 January 2027  
**Authority:** subordinate to [Project Mandate](PROJECT_MANDATE.md) and the
[Production Release Path](PRODUCTION_RELEASE_PATH.md).  
**Product contract:** one independent, single-process, volatile in-memory
AMQP broker. Persistence, durable storage, restart recovery, backup/restore,
persistent volumes, clustering and cross-node failover are not product
requirements and do not appear below as unfinished work.

This register distinguishes implementation gaps from release decisions.
A passing test is evidence only for the exact boundary exercised.

| ID | Severity / disposition | Gap or limitation | Current evidence | Required action / release treatment |
|---|---|---|---|---|
| KG-001 | **Release blocker — owner decision** | The proposed first-release contract has not been formally approved. | Single-node volatile AMQP/TCP profile, explicit authentication and supported Kubernetes minor range are documented and technically exercised. | Owner must approve the versioned support profile, non-goals and known-gap acceptance before release sign-off. |
| KG-002 | **Release blocker — workload owner input** | No production workload target or measured capacity envelope has been approved. | Fast CI and protocol tests establish correctness at tested sizes; these are not representative production capacity benchmarks. | Supply representative publish/consume rates, payload distribution, fan-out, concurrent connections, latency objectives, burst profile and memory budget. Then measure throughput, p50/p95/p99, queue growth, RSS/cgroup headroom and saturation behaviour on the intended host. |
| KG-003 | **Security sign-off required** | Production certificate lifecycle policy is incomplete: trust-store ownership, expiry/not-yet-valid handling policy, revocation expectations, renewal and rotation are not yet a documented operator contract. | All four client libraries passed positive AMQPS/mTLS with server validation and required client certificates in [interop run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). Fast CI also rejects wrong-hostname and untrusted-issuer cases. | Document CA issuance and trust ownership, supported expiry/revocation behaviour, renewal cadence, rotation/redeploy steps and incident response. TLS certificate hot reload is not provided; certificate replacement requires process restart/redeploy. |
| KG-004 | **Operations release gate** | Bounded shutdown with a TLS connection blocked in the serial TLS read path is not proven. | Active plaintext TCP peer shutdown passed in interop run #118; TLS handshake and AMQPS/mTLS tests passed separately. | Either make TLS reads signal-aware/bounded and add a blocked-peer termination test, or explicitly constrain the deployment termination procedure and grace period so an idle/stalled TLS peer cannot indefinitely delay shutdown. Do not equate plaintext shutdown evidence with TLS shutdown evidence. |
| KG-005 | **Operations gap — documented limitation** | Metrics are formatters, not an HTTP scrape endpoint; channel counts, bytes in/out, unacked/delayed gauges, process pressure and detailed protocol-error taxonomy are incomplete. | Prometheus/JSON formatting, cumulative histogram buckets, queue/consumer and message counters are regression-tested in [fast CI #652](https://github.com/zharia/HyrxMQ/actions/runs/53180640511). | First release must not advertise an in-process `/metrics` endpoint. Extend the snapshot or use a separately qualified external telemetry path before claiming full operational metrics. |
| KG-006 | **Accepted limitation if documented** | Automatic client-library connection/topology recovery has not been proven. | Each client has passed explicit fresh-connection reconnect after broker replacement. Each client also passed in-flight unacknowledged delivery requeue after a connection-only drop, with `redelivered=true`, in interop run #118. | State that applications must implement reconnect and topology recreation. Do not claim automatic recovery or transparent failover. Add library-specific recovery probes only if the support contract later promises it. |
| KG-007 | **Not proven — non-blocking absent an advertised guarantee** | Ordering under concurrent publishers and acknowledgement idempotence across ambiguous client disconnect windows have not been qualified as a system-wide guarantee. | Per-client nack/reject, QoS, transactions, multiple consumers and in-flight redelivery tests pass. | Document the current ordering/acknowledgement semantics. Add multi-publisher ordering and duplicate/ambiguous-ack probes before advertising stronger guarantees. |
| KG-008 | **Supply-chain review required** | The CI scan threshold is enforced, but residual Medium/Low findings still require triage and an explicit remediation/exception record. | Kubernetes lifecycle run #45 passed source/image Trivy scans, CycloneDX SBOM generation and the no-HIGH/no-CRITICAL threshold on Kubernetes 1.36.8, 1.37.0 and 1.38.0. | Retain scan artefacts, identify runtime-reachable findings, remediate or record risk-owned exceptions, and repeat scans for the final release image. A passing threshold is not a claim of zero vulnerabilities. |
| KG-009 | **Release engineering blocker** | No final, published versioned application image digest, source-to-image provenance/attestation, signed release decision or release-candidate bundle exists yet. | The renderer rejects mutable image tags and requires a sha256 digest; the base image is digest-pinned; CI retains build and SBOM evidence. | Build from a clean, pinned checkout; publish the image, digest, checksums, SBOM, provenance and release notes; qualify that exact digest and record the signed release decision. |
| KG-010 | **Accepted limitation — operator responsibility** | Log collection and rotation are not broker-managed; structured JSON is emitted to stdout. | Runtime stdout, severity filtering, redaction, two-connection lifecycle/method/broker-operation correlation passed in [interop run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). | Configure container-runtime or journald collection, retention and access controls. HyrxMQ does not open or rotate log files; complete distributed tracing is not claimed. |

## Qualification status

The current machine-readable client matrix is
[`interop_client_feature_matrix.json`](../program-increments/v0.0.5/reports/interop_client_feature_matrix.json).
The principal current receipts are:

- [Fast CI #642](https://github.com/zharia/HyrxMQ/actions/runs/53176148212):
  broker and Router regression, production image, auth guard, TLS/WSS,
  credential rotation, metrics/logging, ACL, auth-rate limiting and all named
  AMQP parser/fuzz regressions passed.
- [Four-client interop #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475):
  Node, Java, Go and Pika mTLS, heartbeat, transaction, consumer, QoS,
  nack/reject, in-flight disconnect redelivery and lifecycle probes passed.
- [Kubernetes lifecycle #45](https://github.com/zharia/HyrxMQ/actions/runs/53174570566):
  Kubernetes 1.36.8, 1.37.0 and 1.38.0 matrices passed, including image
  scanning, SBOM generation, manifest digest enforcement and lifecycle tests.
- [Bounded failure/backpressure run #21](https://github.com/zharia/HyrxMQ/actions/runs/53180640445)
  passed the eight-consumer cancel scenario, exact per-message accounting,
  slow-consumer drain, 100 rapid reconnects and 50 malformed-frame handshakes.
  The consumer-cancellation ownership defect found during qualification is
  fixed: only the cancelling consumer's unacknowledged deliveries are requeued.
  [Fast CI #652](https://github.com/zharia/HyrxMQ/actions/runs/53180640511)
  includes the two-consumer Router regression.
- [Runtime observability probe](https://github.com/zharia/HyrxMQ/actions/runs/53180640475)
  verifies per-connection correlation across lifecycle, AMQP method-dispatch
  and selected broker-operation events for two concurrent sessions.

## Explicit non-gaps

The following are deliberate product-scope exclusions, not defects or
unfinished deliverables: durable queues/messages, WAL/fsync, broker state
surviving restart, state backup/restore, persistent volumes, replication,
clustering, distributed failover and concurrent AMQP/admin-HTTP listener
tiers. See [Project Mandate](PROJECT_MANDATE.md).
