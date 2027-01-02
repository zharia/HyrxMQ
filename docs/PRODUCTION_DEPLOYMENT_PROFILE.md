> **Scope authority:** HyrxMQ supports selectable persistence; this profile defaults to persistence disabled unless an operator configures a supported backend and durable volume. See [Project Mandate](PROJECT_MANDATE.md).

# HyrxMQ first production deployment profile

**Status:** proposed contract; technical deployment qualification is green across Kubernetes 1.36.8, 1.37.0 and 1.38.0 in [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624), but owner approval and PR5 capacity sizing remain outstanding.

**Purpose:** turn PR0 of the
[production release path](PRODUCTION_RELEASE_PATH.md) into one bounded,
testable deployment target. This is the intended first production shape, not
a statement that the current manifests already implement it.

## 1. Product boundary

The first production release is one independent HyrxMQ broker process:

- AMQP 0-9-1 over TCP is the sole mandatory client transport.
- One broker process owns its queues, exchanges, consumers and message state under the explicitly selected storage mode (`disabled`, `memory`, `file` or `rust-wal`).
- The default `disabled` profile is volatile and restarts empty. `memory` is also volatile. `file` and `rust-wal` recover journaled state from an explicitly mounted persistent volume.
- Kubernetes may schedule and restart that process; it does not provide broker replication, transparent failover or shared queue state.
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
| Deployment orchestrator | Kubernetes | kind lifecycle matrix passed on Kubernetes 1.36.8, 1.37.0 and 1.38.0 in [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624); this qualifies the selected 1.36–1.38 minor range for the exercised deployment profile |
| Replica count | Exactly one | Deployment uses one replica and `Recreate` |
| Broker state | Selectable `disabled`, `memory`, `file` or `rust-wal` | `disabled` is the manifest default and needs no PVC; `memory` is volatile; `file`/`rust-wal` require an explicitly mounted writable PVC and recover journaled state after restart |

The production build pins the Ubuntu 26.04 multi-platform base-image digest
and must pin the exact source revision, compiler/toolchain versions and
dependency lock state. The base image is within Mojo's documented Linux
requirement (glibc 2.34 or later; Modular tests Ubuntu 22.04 LTS or later). The release renderer
requires immutable application image digests; the base image is now digest-pinned; the remaining reproducible release
certification must bind the full build and output image provenance. Tags such as
`:latest` are not release identities. The supported Kubernetes minor range
has been selected as 1.36–1.38 and the tested patches 1.36.8, 1.37.0 and
1.38.0 passed the kind lifecycle matrix in
[run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624).
Owner approval of that support statement remains required before PR0 closes.
A storage-driver/filesystem matrix is required before approving any production profile that enables `file` or `rust-wal`; the default `disabled` profile requires no PVC.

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

The profile's default is `HYRXMQ_STORAGE_MODE=disabled`, so process termination loses broker state. HyrxMQ also supports `file` and `rust-wal` persistence when explicitly configured with a storage path and persistent volume. The chosen mode must be stated in the deployment profile and verified with backend-specific recovery tests.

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
| DP-01 | Docker image and local Docker task previously used container port 5673; Kubernetes uses 5672 | Image exposes container 5672, healthcheck targets 5672, Service targets 5672 and a live kind pod accepts TCP on 5672; matrix verified in [kind run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624) | Closed (three-version qualification) |
| DP-02 | Initial Kubernetes probes assumed HTTP 8080 although admin HTTP cannot run concurrently | Manifests and kind harness use TCP probes on AMQP 5672; rollout, readiness, resources and bounded pod termination passed in [kind run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624) | Closed (three-version qualification) |
| DP-03 | The default Kubernetes profile had no durable storage | Persistence remains disabled by default; operators selecting `file` or `rust-wal` must supply a persistent volume and recovery qualification | Default volatile profile retained; durable profile requires operator configuration |
| DP-04 | The broker retains a development default unless explicitly overridden | Docker image enables explicit-auth mode; process-level regression rejects missing credentials and built-in `admin/password`; reverified in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600). The checked-in Secret remains qualification-only | Closed (implementation/test); operator secret procedure remains PR2 |
| DP-05 | Docker/Kubernetes storage-mode mismatch | Align the selected `HYRXMQ_STORAGE_MODE`, `HYRXMQ_STORAGE_PATH` and mounted volume; the checked-in manifest defaults to `disabled` | Corrected and exact-head qualified in Hyrx qualification #31 and interop #31 |
| DP-06 | Runtime persistence modes were incorrectly disabled | TCP, UDS and WSS now resolve `disabled`, `memory`, `file` and `rust-wal`; startup logs expose the effective mode. Config and recovery qualification is being restored on `main`. | Implemented; four-mode startup/configuration, restart recovery and injected failure paths passed exact-head qualification #31 |
| DP-07 | Kubernetes previously used mutable `:latest` | Manifest template is a placeholder; `scripts/render_k8s_release.sh` rejects tags and requires `registry/name@sha256:<64 hex>`. Renderer and digest enforcement passed in kind [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624); a real published application digest and source attestation remain PR6 | Implemented; release provenance open |
| DP-08 | Kubernetes resource memory ceiling equals the 512Mi cgroup limit | Establish broker headroom from measured runtime overhead | PR0 / PR5 |
| DP-09 | Supported Kubernetes versions were unspecified | Bounded policy targets minors 1.36, 1.37 and 1.38; exact tested patch releases 1.36.8, 1.37.0 and 1.38.0 all passed the kind lifecycle and security-scan matrix in [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624). No older/EOL minor is in the support claim | Closed (qualification); final support-policy approval remains PR0 |
| DP-10 | Current single-tier process cannot serve AMQP and admin HTTP concurrently | Resolved by first-release scope: AMQP TCP only; management HTTP is explicitly excluded, with no false concurrent-listener claim | Scope decision |

These are release blockers or explicit profile constraints, not reasons to
pretend that the current qualification manifests are already production
manifests.

## 9. PR0 exit checklist

- [ ] Approve this first-release deployment shape and its non-goals.
- [x] Standardise AMQP port 5672 across the binary, Docker image, manifests,
  probes and test harness; kind qualification verified a live listener.
- [x] Define and qualify a bounded Kubernetes range covering minors 1.36,
  1.37 and 1.38; tested patches 1.36.8, 1.37.0 and 1.38.0 passed in [kind
  run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624).
- [x] Define the proposed first release as AMQP TCP only; management HTTP and
  concurrent listener tiers are excluded by scope.
- [x] Pass process-level production-auth regression rejecting missing and
  built-in default credentials in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600) (DP-04).
- [ ] Qualify the selected persistence backend and its durability/recovery guarantees for any deployment that enables persistence. The default deployment remains `disabled`.
- [x] Require immutable application image digests in the release manifest
  renderer; publish the actual release image, digest and provenance at PR6.
- [ ] Approve workload envelope targets for PR5 measurement.
- [x] Publish the severity-ranked [known-gaps register](KNOWN_GAPS.md).
- [ ] Approve and version the final release contract and workload envelope.

**PR0 status: OPEN — technical exit artefacts now largely complete.** The
single-node AMQP TCP baseline on 5672, selectable persistence modes, production
authentication guard, immutable-digest renderer, digest-pinned base image,
severity-ranked known-gaps register and Kubernetes 1.36/1.37/1.38 matrix are
implemented and qualified. Persistence recovery is exact-head qualified in
[Hyrx qualification #31](https://github.com/zharia/HyrxMQ/actions/runs/53297306295); production-volume qualification remains open.
The remaining PR0 blockers are owner approval of the final support/contract
wording and PR5 production workload/capacity targets. The actual application
image digest and signed provenance belong to PR6.
