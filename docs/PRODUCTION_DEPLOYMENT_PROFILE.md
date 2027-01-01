> **Scope authority:** HyrxMQ is an in-memory broker. Persistence, durable storage, restart recovery, backup/restore and persistent volumes are outside product scope and are not production requirements. This profile is subordinate to [Project Mandate](PROJECT_MANDATE.md).

# HyrxMQ first production deployment profile

**Status:** proposed contract; technical deployment qualification has advanced, but the release profile still requires owner approval and PR5 capacity sizing.

**Purpose:** turn PR0 of the
[production release path](PRODUCTION_RELEASE_PATH.md) into one bounded,
testable deployment target. This is the intended first production shape, not
a statement that the current manifests already implement it.

## 1. Product boundary

The first production release is one independent HyrxMQ broker process:

- AMQP 0-9-1 over TCP is the sole mandatory client transport.
- One broker process owns its volatile queues, exchanges, consumers and message state.
- Kubernetes may schedule and restart that process. A restarted process begins with empty broker state; Kubernetes does not provide broker replication, transparent failover or shared queue state.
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
| Build/runtime base | Ubuntu 26.04 LTS | Both Dockerfile stages pin the official multi-platform manifest digest `sha256:2431ef40ba297198424288808116592542a461063c4abe97e2bbe048582b8d49`; CI upgrades packages and scans the resulting image |
| Application language | Mojo 1.x | Pixi constraint is `mojo >=1.0.0,<2`; exact release toolchain must be pinned |
| Rust toolchain | Rust 1.85.0 for image build | Dockerfile pins 1.85.0; adapter MSRV is 1.85 |
| Deployment orchestrator | Kubernetes | kind lifecycle passes on the default qualification cluster; CI now matrices the three actively maintained upstream minors: 1.36.8, 1.37.4 and 1.38.0 |
| Replica count | Exactly one | Deployment uses one replica and `Recreate` |
| Broker state | Volatile process memory | State is lost on process termination; no PVC or storage backend is required |

The production build pins the Ubuntu 26.04 multi-platform base-image digest
and must pin the exact source revision, compiler/toolchain versions and
dependency lock state. The base image is within Mojo's documented Linux
requirement (glibc 2.34 or later; Modular tests Ubuntu 22.04 LTS or later). The release renderer
requires immutable application image digests; the base image is now digest-pinned; the remaining reproducible release
certification must bind the full build and output image provenance. Tags such as
`:latest` are not release identities. The supported Kubernetes version
range must be selected and qualified before PR0 closes. No storage-driver/filesystem matrix is required.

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

## 4. Volatile state and lifecycle contract

HyrxMQ stores messages, queues, exchanges, consumers and delivery state in volatile process memory. Process termination, replacement or restart loses broker state; clients must republish/redeclare as appropriate. The product makes no persistence, durability, restart-recovery, backup/restore or persistent-volume promise. Kubernetes storage is neither required nor part of this product profile.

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
- an operator runbook for deployment, restart,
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
| DP-01 | Docker image and local Docker task previously used container port 5673; Kubernetes uses 5672 | Image exposes container 5672, healthcheck targets 5672, Service targets 5672 and a live kind pod accepts TCP on 5672; verified in [kind run #16](https://github.com/zharia/HyrxMQ/actions/runs/53151549697) | Closed (qualification baseline) |
| DP-02 | Initial Kubernetes probes assumed HTTP 8080 although admin HTTP cannot run concurrently | Manifests and kind harness use TCP probes on AMQP 5672; rollout, readiness, resources and bounded pod termination passed in [kind run #16](https://github.com/zharia/HyrxMQ/actions/runs/53151549697) | Closed (qualification baseline) |
| DP-03 | Inherited notes requested durable storage and an exclusive PVC | Superseded: persistence is out of scope; no PVC required | Closed by scope correction |
| DP-04 | The broker retains a development default unless explicitly overridden | Docker image enables explicit-auth mode; process-level regression rejects missing credentials and built-in `admin/password`; full fast CI passed [run #585](https://github.com/zharia/HyrxMQ/actions/runs/53151549627). The checked-in Secret remains qualification-only | Closed (implementation/test); operator secret procedure remains PR2 |
| DP-05 | Legacy Docker/Kubernetes storage-mode mismatch | Not a product-contract issue; persistence implementation is historical and unsupported | Out of product scope |
| DP-06 | Legacy storage modes were selectable through the broker startup environment | TCP, UDS and WSS startup reject non-`disabled` modes and legacy storage path/checkpoint variables; config validation rejects non-volatile settings. Startup/config/filter tests and Docker restart-reset qualification passed in [fast CI #513](https://github.com/zharia/HyrxMQ/actions/runs/53119336407). | Closed |
| DP-07 | Kubernetes previously used mutable `:latest` | Manifest template is a placeholder; `scripts/render_k8s_release.sh` rejects tags and requires `registry/name@sha256:<64 hex>`. Renderer test passed in kind [run #16](https://github.com/zharia/HyrxMQ/actions/runs/53151549697); a real published release digest and source attestation remain PR6 | Implemented; release provenance open |
| DP-08 | Kubernetes resource memory ceiling equals the 512Mi cgroup limit | Establish broker headroom from measured runtime overhead | PR0 / PR5 |
| DP-09 | Supported Kubernetes versions were unspecified | Bounded policy now targets the three upstream-maintained minors (1.36, 1.37, 1.38); matrix qualification is running in [kind workflow #18](https://github.com/zharia/HyrxMQ/actions/runs/53152023380). No older/EOL minor is in the support claim | PR0 / PR6; matrix pending |
| DP-10 | Current single-tier process cannot serve AMQP and admin HTTP concurrently | Resolved by first-release scope: AMQP TCP only; management HTTP is explicitly excluded, with no false concurrent-listener claim | Scope decision |

These are release blockers or explicit profile constraints, not reasons to
pretend that the current qualification manifests are already production
manifests.

## 9. PR0 exit checklist

- [ ] Approve this first-release deployment shape and its non-goals.
- [x] Standardise AMQP port 5672 across the binary, Docker image, manifests,
  probes and test harness; kind qualification verified a live listener.
- [x] Define a bounded supported Kubernetes range as upstream-maintained
  minor branches 1.36, 1.37 and 1.38; CI matrix qualification is pending.
- [ ] Decide whether the first release exposes only AMQP TCP; management HTTP
  remains excluded unless concurrent serving is delivered.
- [x] Pass process-level production-auth regression rejecting missing and
  built-in default credentials in CI (DP-04); full fast CI #585 passed.
- [x] Persistence backend selection is not applicable; no backend is part of the product contract.
- [x] Require immutable application image digests in the release manifest
  renderer; publish the actual release image, digest and provenance at PR6.
- [ ] Approve workload envelope targets for PR5 measurement.
- [ ] Publish a versioned release contract and known-gap disposition.

**PR0 status: OPEN.** The deployment baseline (single-node volatile AMQP TCP
on 5672, non-root/read-only hardened container, TCP probes, immutable digest
rendering and a bounded Kubernetes version policy) is now implemented and
has a passing single-cluster qualification. The multi-version matrix is
running. The contract still needs owner approval, a published support/known-gap
register, base-image digest pinning, and PR5 capacity targets before sign-off.
