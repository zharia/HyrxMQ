# HyrxMQ first production deployment profile

**Status:** proposed contract; not yet an approved or qualified production
configuration.

**Purpose:** turn PR0 of the
[production release path](PRODUCTION_RELEASE_PATH.md) into one bounded,
testable deployment target. This is the intended first production shape, not
a statement that the current manifests already implement it.

## 1. Product boundary

The first production release is one independent HyrxMQ broker process:

- AMQP 0-9-1 over TCP is the sole mandatory client transport.
- One broker process owns its queues, exchanges, consumers and persistence
  directory.
- Kubernetes may schedule, restart and reattach storage to that process.
  It does not provide broker replication, transparent failover or shared
  queue state.
- Broker clustering, cross-node replication, consensus and horizontal
  sharding are excluded.
- WSS, UDS and admin HTTP are not part of the first production profile unless
  separately qualified and explicitly added to the support contract.
- The admin HTTP listener must not be configured in the current single-tier
  serving binary: it deliberately fails startup rather than pretending to
  serve concurrently with AMQP.

## 2. Target runtime

| Dimension | First-release target | Current evidence / disposition |
|---|---|---|
| Operating system | Linux | Pixi platform is `linux-64`; Linux is the only declared build platform |
| CPU architecture | x86_64 / amd64 | `linux-64` is declared; no arm64 production claim |
| Container runtime | OCI-compatible container | Dockerfile and kind qualification exist |
| Build/runtime base | Ubuntu 22.04 | Both Dockerfile stages currently use Ubuntu 22.04 |
| Application language | Mojo 1.x | Pixi constraint is `mojo >=1.0.0,<2`; exact release toolchain must be pinned |
| Rust toolchain | Rust 1.85.0 for image build | Dockerfile pins 1.85.0; adapter MSRV is 1.85 |
| Deployment orchestrator | Kubernetes | kind lifecycle qualification exists; supported Kubernetes version range is not yet declared |
| Replica count | Exactly one | Deployment uses one replica and `Recreate` |
| Persistent storage | One exclusive writable volume | Current manifests do not include a PVC in the default apply set |

The production build must pin the exact source revision, compiler/toolchain
versions, base-image digest and dependency lock state. Tags such as
`:latest` are not release identities. The supported Kubernetes version
range and storage-driver/filesystem matrix must be selected and qualified
before PR0 closes.

## 3. Network and listener contract

The canonical production AMQP service port is **5672/TCP**.

- Bind the broker to the pod/container interface, not loopback.
- Expose AMQP through a Kubernetes ClusterIP Service by default.
- External exposure requires an explicitly documented ingress/load-balancer
  path and encryption policy.
- Every untrusted network path must be encrypted. Use broker-native TLS or a
  specifically qualified TLS-terminating proxy; do not send SASL PLAIN
  credentials over an untrusted plaintext network.
- Broker-native TLS currently uses the serial TCP serving path. Its capacity
  must be measured against the declared production envelope.
- TLS certificate renewal is an operator-controlled restart/redeploy until
  live certificate reload is implemented and qualified.
- Health probes must test a listener that actually exists in the selected
  binary. Do not configure HTTP probes for port 8080 while admin HTTP is
  disabled or rejected by the single-tier server.
- The first release must use TCP-based startup/liveness/readiness probes or a
  separately qualified local health mechanism. These probes prove listener
  availability, not full application-level dependency health; document that
  limitation.

The production container and Kubernetes Service use 5672. The developer
Docker task intentionally publishes host port 5673 to container port 5672 so
a local RabbitMQ listener on host port 5672 does not conflict. The listen
binary's standalone fallback remains 5673 for local development; the
production image sets `HYRXMQ_PORT=5672` explicitly.

## 4. Persistence and storage contract

Production deployments must use a durable storage backend and a persistent
volume. `disabled` and `memory` are development/test profiles, not
production profiles.

- The persistence directory is mounted at `/var/lib/hyrxmq`.
- The volume is exclusive to the single broker instance; use a storage mode
  that supports the selected filesystem's locking and fsync semantics.
- Kubernetes deployment strategy remains `Recreate`; never attach one
  broker's live WAL directory to multiple replicas.
- The storage backend is a release decision gated by PR1. `rust-wal` is a
  candidate, not yet the approved default: M1.1 remains open for the broker
  failure matrix, target-host A/B evidence and sustained rotation/recovery
  soak. Native `file` remains available and must be evaluated against the
  same declared durability contract.
- No backend may silently fall back after explicit selection. Invalid storage
  mode values must fail startup rather than being interpreted as
  `disabled`.
- The release contract must state which acknowledgement/confirm boundaries
  have crossed stable storage and the failure model covered by that promise.
- Volume class, filesystem, mount options, capacity, expansion and backup
  semantics are deployment-specific qualification items. Do not claim that
  a PVC alone guarantees durability.

A production deployment must not inherit the current Kubernetes ConfigMap's
`HYRXMQ_STORAGE_MODE=disabled` default. A PVC and explicit durable mode are
mandatory before the profile can be approved.

## 5. Authentication and transport security

- Authentication must be explicitly configured; the built-in
  `admin/password` development default must not be reachable in a production
  profile.
- Startup must fail if production mode has no explicitly supplied credential
  source or if a known placeholder/default credential is active.
- Credentials are injected from a Kubernetes Secret or external secret
  manager, not a ConfigMap, image layer, command-line argument or source file.
- Prefer file-backed credentials with restrictive permissions and atomic
  replacement. Existing credential SIGHUP reload does not revoke established
  sessions.
- SASL PLAIN is acceptable only over a protected network path.
- TLS trust, certificate expiry, private-key permissions and renewal are
  explicit operator responsibilities. mTLS is optional by deployment policy;
  if enabled, the client certificate trust chain must be configured and
  tested.
- No secret values may appear in logs, probes, metrics, diagnostics or
  deployment output.

The current checked-in Kubernetes Secret contains `admin/password` and is
for local qualification only. It must never be applied to a shared or
production cluster.

## 6. Resource envelope

The first production profile uses bounded broker resources, but exact CPU,
memory, connection, message-size, queue, exchange and unacked-delivery limits
must be derived from PR5 measurements.

- Kubernetes requests and limits must be set explicitly.
- `HYRXMQ_MAX_MEMORY_BYTES` must be lower than the container memory limit
  by measured headroom for Mojo runtime, TLS, stacks, allocator metadata and
  native libraries. Setting the broker ceiling equal to the cgroup limit is
  not acceptable.
- Connection, frame, message, queue, exchange and unacked-delivery limits
  must be explicit and tested at and beyond the configured boundaries.
- CPU throttling and memory-pressure behaviour must be included in capacity
  qualification.
- The existing 500m/256Mi requests and 2 CPU/512Mi limits are qualification
  values only, not production sizing recommendations.

## 7. Operations and observability boundary

The first production profile must have:

- structured logs to container stdout/stderr, with documented severity and
  correlation behaviour;
- startup, liveness and readiness semantics that match the actual serving
  process;
- bounded graceful shutdown with a documented termination grace period;
- persistence failure diagnostics that identify the failing operation without
  leaking credentials or message payloads;
- an operator runbook for deployment, disk-full, restart, backup/restore,
  credential rotation, TLS renewal and incident recovery.

Concurrent admin HTTP is not currently supported by the single-tier serving
loop. Therefore, the first production profile does not promise an in-process
HTTP management or metrics endpoint. A metrics endpoint, management API or
external telemetry sidecar may be added only after its ownership, consistency,
security and lifecycle are qualified. Until then, do not advertise an HTTP
probe or scrape endpoint that the production binary does not serve.

## 8. Known mismatches to resolve before approval

| ID | Current repository state | Required resolution | Gate |
|---|---|---|---|
| DP-01 | Docker image and local Docker task previously used container port 5673; Kubernetes uses 5672 | Image, container healthcheck, Service and CI host mapping now target container port 5672; await current Docker-image CI evidence | PR0 |
| DP-02 | Initial Kubernetes probes assumed HTTP 8080 although admin HTTP cannot run concurrently | Manifests and kind harness now use TCP socket checks on AMQP 5672; kind lifecycle requalification is pending | PR0 / PR3 |
| DP-03 | Kubernetes ConfigMap selects `disabled`; no PVC is included in default deployment | Make durable storage and exclusive PVC mandatory | PR0 / PR1 |
| DP-04 | The broker retains a development default unless explicitly overridden | Docker image and Kubernetes ConfigMap now enable explicit-auth mode; listener rejects missing credentials and built-in `admin/password`; process-level regression passed fast CI run 48148851913, Docker-image negative checks await run 48149203236. Checked-in Secret remains qualification-only | PR0 / PR2 |
| DP-05 | Dockerfile selects `rust-wal`, while Kubernetes config selects `disabled` | One authoritative production backend decision after M1.1 qualification | PR0 / PR1 |
| DP-06 | The main listen entry point already rejects unknown storage modes during configuration validation | Process-level negative startup regression added; fast CI passed run 48146448084 | Closed |
| DP-07 | Kubernetes uses mutable `:latest` and `IfNotPresent` | Deploy immutable version/digest and record source provenance | PR0 / PR6 |
| DP-08 | Kubernetes resource memory ceiling equals the 512Mi cgroup limit | Establish broker headroom from measured runtime overhead | PR0 / PR5 |
| DP-09 | Supported Kubernetes versions and storage/filesystem matrix are unspecified | Declare and test a bounded compatibility matrix | PR0 / PR6 |
| DP-10 | Current single-tier process cannot serve AMQP and admin HTTP concurrently | Resolved by first-release scope: AMQP TCP only; management HTTP is explicitly excluded, with no false concurrent-listener claim | Scope decision |

These are release blockers or explicit profile constraints, not reasons to
pretend that the current qualification manifests are already production
manifests.

## 9. PR0 exit checklist

- [ ] Approve this first-release deployment shape and its non-goals.
- [ ] Standardise AMQP port 5672 across the binary, Docker image, manifests,
  probes and test harness.
- [ ] Choose and document the supported Kubernetes version range.
- [ ] Choose a storage class/filesystem qualification target and confirm
  single-writer volume semantics.
- [ ] Decide whether the first release exposes only AMQP TCP; management HTTP
  remains excluded unless concurrent serving is delivered.
- [ ] Pass the process-level production-auth regression in CI and verify the
  production image cannot boot without explicit non-default credentials (DP-04).
- [ ] Record the persistence backend as pending PR1 qualification; do not
  advertise a default before the evidence-based decision.
- [ ] Define immutable image provenance and release versioning.
- [ ] Approve workload envelope targets for PR5 measurement.
- [ ] Publish a versioned release contract and known-gap disposition.

**PR0 status: OPEN.** The profile is proposed and the mismatches are
repository-verified; the deployment contract is not yet implemented or
approved.
