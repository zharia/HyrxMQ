# HyrxMQ on Kubernetes

> **Qualification status — not production-approved.** These manifests
 > These manifests currently contain development defaults: `HYRXMQ_STORAGE_MODE=disabled` is intentionally selected and no PVC is mounted; `file`/`rust-wal` deployments require an explicit persistent-volume configuration. The checked-in Secret contains `admin:replace-before-deploy`;
> resource limits are qualification values rather than production sizing.
> The manifests now use AMQP TCP port 5672 and TCP socket probes; there is no
> concurrent admin HTTP listener in this profile. Do not deploy this
> directory to a shared or production cluster. The proposed first-release
> contract and remediation list are in
> [docs/PRODUCTION_DEPLOYMENT_PROFILE.md](docs/PRODUCTION_DEPLOYMENT_PROFILE.md).

Operational guide for the manifests in [`k8s/`](k8s/). HyrxMQ is a
single-instance broker; the layout below deploys exactly one broker process
with an AMQP TCP listener, configurable through a ConfigMap and credentials
through a Secret. It does not deploy a web or admin HTTP listener.

## 1. Manifest overview

| File | Kind | Purpose |
|------|------|---------|
| `k8s/namespace.yaml` | `Namespace` | Isolates all resources in the `hyrxmq` namespace. Labels it `app.kubernetes.io/part-of: messaging`. |
| `k8s/configmap.yaml` | `ConfigMap` | `hyrxmq-config` — non-secret broker settings injected as environment variables (`envFrom.configMapRef`). |
| `k8s/secret.yaml` | `Secret` | `hyrxmq-credentials` — `Opaque` secret holding `HYRXMQ_USERS` (`stringData`, injected via `envFrom.secretRef`). |
| `k8s/deployment.yaml` | `Deployment` | `hyrxmq` — one broker pod, `Recreate` strategy, health probes, resource limits, graceful-shutdown lifecycle. |
| `k8s/service.yaml` | `Service` | `hyrxmq` — `ClusterIP` exposing AMQP TCP (5672) to in-cluster clients. |

The Deployment selects pods by `app.kubernetes.io/name: hyrxmq`. Both the
ConfigMap and Secret are referenced with `envFrom`, so every key becomes an
environment variable in the container.

## 2. Applying the manifests

Apply the whole directory in one command. `kubectl` orders the namespace and
its dependents automatically:

```bash
kubectl apply -f k8s/
```

Verify:

```bash
kubectl -n hyrxmq get all
kubectl -n hyrxmq get configmap,secret
kubectl -n hyrxmq describe deployment hyrxmq
```

Remove everything:

```bash
kubectl delete -f k8s/
```

> `secret.yaml` ships a placeholder credential (`admin:replace-before-deploy`). Replace it
> with a real secret before applying to any shared cluster — see §4.

## 3. Configuration — ConfigMap (`hyrxmq-config`)

All keys below are injected verbatim into the pod environment and are applied to
the same typed, validated broker configuration. A changed ConfigMap requires a
Pod restart. The versioned file path is optional; the default Deployment uses
environment settings only.

| Variable | Default in ConfigMap | Meaning |
|----------|----------------------|---------|
| `HYRXMQ_HOST` | `0.0.0.0` | Bind address for the AMQP listener. `0.0.0.0` is required inside a pod so the kubelet and Service can reach it. |
| `HYRXMQ_PORT` | `5672` | AMQP listener port (container port `amqp`). |
| `HYRXMQ_REQUIRE_EXPLICIT_AUTH` | `true` | Reject startup unless a credential source is explicitly supplied and the built-in `admin/password` credential is absent. |
| `HYRXMQ_NODE_NAME` | `hyrxmq@localhost` | Node identity used in logging and management output. |
| `HYRXMQ_HEARTBEAT_SECS` | `60` | AMQP heartbeat interval in seconds. |
| `HYRXMQ_FRAME_MAX` | `131072` | Maximum AMQP frame size in bytes (128 KiB). |
| `HYRXMQ_MAX_CONNECTIONS` | `1024` | Maximum concurrent client connections. |
| `HYRXMQ_MAX_MESSAGE_SIZE` | `134217728` | Maximum message size in bytes (128 MiB). |
| `HYRXMQ_MAX_QUEUES` | `65535` | Maximum number of queues. |
| `HYRXMQ_MAX_EXCHANGES` | `65535` | Maximum number of exchanges. |
| `HYRXMQ_IDLE_TIMEOUT_SECS` | `300` | Idle connection timeout in seconds. |
| `HYRXMQ_MAX_MEMORY_BYTES` | `268435456` | Aggregate in-flight publish-reassembly admission budget (256 MiB). This is not a total-process RSS, queue-storage or cgroup-memory cap. |

Edit the ConfigMap to change any value, then restart the pod:

```bash
kubectl -n hyrxmq edit configmap hyrxmq-config
kubectl -n hyrxmq rollout restart deployment/hyrxmq
```

### Advanced variables (not set by default)

The broker also reads these variables. They are intentionally omitted from the
default ConfigMap; add them only when the corresponding feature is used.

| Variable | Purpose |
|----------|---------|
| `HYRXMQ_CONFIG_FILE` | Optional path to a UTF-8 version-1 configuration file. Mount the file read-only; environment values in the ConfigMap override non-empty file values. Validate with `build/hyrxmq-listen config validate` before rollout. |
| `HYRXMQ_VHOST` | Default virtual host override. |
| `HYRXMQ_DEFAULT_QUEUE_CAPACITY` | Default capacity for newly declared queues. |
| `HYRXMQ_MAX_CHANNELS_PER_CONNECTION` | Per-connection open-channel ceiling. |
| `HYRXMQ_MAX_UNACKED` | Outstanding-delivery admission ceiling. |
| `HYRXMQ_MAX_AUTH_FAILURES_PER_MINUTE` | Sliding-window authentication failure threshold. |
| `HYRXMQ_LOG_LEVEL` | Minimum stdout log severity: DEBUG, INFO, WARN or ERROR. |
| `HYRXMQ_TLS_ENABLED`, `HYRXMQ_TLS_CERT`, `HYRXMQ_TLS_KEY` | TCP-tier TLS material. |
| `HYRXMQ_WSS_LISTEN`, `HYRXMQ_WSS_TLS_MODE`, `HYRXMQ_WSS_TLS_PATH`, `HYRXMQ_WSS_TLS_KEY`, `HYRXMQ_WSS_ORIGIN` | WebSocket listener, path-based TLS and origin settings. |
| `HYRXMQ_WSS_TLS_CERT_PEM`, `HYRXMQ_WSS_TLS_KEY_PEM` | Injected WSS certificate chain and private key PEM. Secret values; loaded directly into memory, never written to temporary files. |
| `HYRXMQ_UDS_PATH` | UNIX-domain-socket listener path. |
| `HYRXMQ_ADMIN_HTTP` | Management HTTP endpoint binding. |
| `HYRXMQ_USERS` | Operator-supplied credential table. Comma-separated `username:password[:vhost[:configure,write,read]]` entries (vhost default `/`, perms default all). Non-empty REPLACES the built-in `admin/password` default; empty/absent keeps it. Production mode requires an explicit source and rejects the built-in credential. A malformed entry aborts startup. Delivered through the `hyrxmq-credentials` Secret (§4), not the ConfigMap. |

## 4. Secrets handling

Credentials live in `Secret/hyrxmq-credentials`, not in the ConfigMap.
The manifest uses `stringData` for readability, but `stringData` is
write-only sugar — Kubernetes stores the value base64-encoded in `data`.

- Do **not** commit real credentials. The checked-in `secret.yaml` is a
  placeholder for local clusters only.
- For real deployments, create the secret out-of-band and delete the
  `secretRef` from source control, e.g.:

```bash
kubectl -n hyrxmq create secret generic hyrxmq-credentials \
  --from-literal=HYRXMQ_USERS='admin:<strong-password>'
```

- `HYRXMQ_USERS` encodes the credential list. The checked-in placeholder is
  `admin:replace-before-deploy`; replace it before any shared deployment.
- For injected WSS TLS, add the PEM material to the same Secret (or a
  dedicated Secret referenced by the pod) using keys matching the environment
  names. For example:

```bash
kubectl -n hyrxmq create secret generic hyrxmq-wss-tls \
  --from-file=HYRXMQ_WSS_TLS_CERT_PEM=fullchain.pem \
  --from-file=HYRXMQ_WSS_TLS_KEY_PEM=privkey.pem
```

  The Deployment already imports this Secret as an optional `envFrom.secretRef`.
  Set `HYRXMQ_WSS_TLS_MODE=injected` plus `HYRXMQ_WSS_LISTEN` in the ConfigMap.
- To rotate, update the secret and restart: `kubectl -n hyrxmq rollout restart deployment/hyrxmq`.
- For GitOps, manage the secret with SealedSecrets / SOPS / an external secret
  operator rather than plaintext YAML.

## 5. Probe semantics

The current single-tier listener exposes AMQP TCP only. The manifests therefore
use Kubernetes TCP socket probes against the AMQP listener; they do not assume
an HTTP health endpoint exists.

| Probe | Mechanism | Port | initialDelay | period | timeout | failureThreshold |
|-------|-----------|------|--------------|--------|---------|------------------|
| `startupProbe` | TCP socket | `amqp` (5672) | 5s | 5s | (default 1s) | 10 |
| `livenessProbe` | TCP socket | `amqp` (5672) | 10s | 15s | 5s | 3 |
| `readinessProbe` | TCP socket | `amqp` (5672) | 5s | 10s | 3s | 2 |

- **startupProbe** — waits until the AMQP socket accepts a TCP connection
  before enabling the other probes.
- **livenessProbe** — detects a process whose AMQP listener is no longer
  accepting connections; repeated failures restart the container.
- **readinessProbe** — removes the pod from Service endpoints while the AMQP
  socket is unavailable.

These are transport-level checks, not application-level health checks. They
do not prove semantic broker health, queue progress or successful authentication.
A semantic health endpoint requires a supported concurrent management/health
serving model and is not claimed by these manifests.

## 6. Graceful shutdown

Graceful shutdown combines a `preStop` hook, the container signal, and the
pod's termination grace period:

```yaml
terminationGracePeriodSeconds: 30
lifecycle:
  preStop:
    exec:
      command: ["sh", "-c", "sleep 5 && kill -SIGTERM 1"]
```

Sequence:

1. Kubernetes removes the pod from Service endpoints (traffic drains).
2. `preStop` runs: it waits 5s, then sends `SIGTERM` to PID 1 in the
   container.
3. HyrxMQ's C shim (`src/hyrxmq/shutdown_shim.c`, linked into
   `hyrxmq-listen`) installs `SIGTERM`/`SIGINT` handlers. The handler sets an
   async-signal-safe `volatile sig_atomic_t` flag; the serving loop polls
   `hyrxmq_shutdown_requested()` and calls `begin_shutdown()`.
4. The broker finishes in-flight work and exits. If it has not exited within
   `terminationGracePeriodSeconds` (30s), the kubelet sends `SIGKILL`.

The 5s `preStop` sleep gives endpoint propagation time before the process
begins shutting down. Keep `terminationGracePeriodSeconds` comfortably above
`preStop sleep + drain time`.

## 7. Resource requests and limits

```yaml
resources:
  requests:
    cpu: 500m
    memory: 256Mi
  limits:
    cpu: "2"
    memory: 512Mi
```

- **Requests** (500m CPU / 256Mi) drive scheduling.
- **Limits** (2 CPU / 512Mi) cap the container. The checked-in ConfigMap sets
  `HYRXMQ_MAX_MEMORY_BYTES=268435456` (256 MiB), which limits the aggregate
  declared bytes in active inbound publish-body reassembly. It does **not**
  account for total queued message storage, Mojo/runtime heaps, TLS buffers,
  allocator overhead, stacks or process RSS. The 512 MiB cgroup limit remains
  the outer process-memory boundary; the 256 MiB admission value leaves
  headroom, but it is not a measured production capacity recommendation. PR5
  must still qualify actual RSS/cgroup headroom on the target workload.

## 8. Persistence and volatile operation

The checked-in ConfigMap explicitly sets `HYRXMQ_STORAGE_MODE=disabled` and a dormant `HYRXMQ_STORAGE_PATH=/var/lib/hyrxmq/broker.wal for `file`, or `/var/lib/hyrxmq/wal` for `rust-wal``, so broker state is volatile and a replacement pod starts empty. Persistence is supported but opt-in: configure `HYRXMQ_STORAGE_MODE=file` or `rust-wal` and mount a persistent volume at the configured path. The pod security context sets `fsGroup: 10001` so a suitably provisioned volume can be writable by the broker. `memory` mode provides an in-process journal without restart durability. The startup log records the effective mode. Do not claim recovery unless the selected backend and volume have passed the corresponding recovery qualification.

## 9. Scaling

HyrxMQ is **single-instance by design**. Clustering, replication, and
horizontal sharding are explicit non-goals; a broker instance owns its
queues, state, and volatile state.

- Keep `replicas: 1`. Multiple replicas would each be an independent broker
  with separate volatile state; clustering and shared queue state are not supported.
- The strategy is `Recreate` (not `RollingUpdate`) to avoid overlapping broker
  instances behind the same single-instance Service during replacement.
- To scale capacity, scale the *node* (CPU/memory) — not the replica count.
- Availability is achieved by running independent brokers on separate
  namespaces/volumes, with clients connecting to the relevant Service.

## 10. Troubleshooting

**Pod never becomes Ready / probe failures**
- Confirm the AMQP listener is reachable: `kubectl -n hyrxmq exec deploy/hyrxmq -- bash -c 'echo > /dev/tcp/127.0.0.1/5672'`.
- The probes are TCP socket checks on the AMQP port, not HTTP endpoints. They
  prove listener availability only; they do not inspect storage or queue health.
- Slow startup: raise `startupProbe.failureThreshold` or `periodSeconds`.
- `kubectl -n hyrxmq logs deploy/hyrxmq` and `kubectl -n hyrxmq describe pod <pod>` show probe events and restart reasons.

**Port conflicts**
- `hyrxmq` binds `HYRXMQ_PORT` (5672) inside the pod. A second container in
  the same pod cannot reuse that port.
- A `ClusterIP` Service needs no host ports; only use `NodePort`/`LoadBalancer`
  when external access is required.
- "address already in use" at startup usually means a stale process in the
  image or a changed `HYRXMQ_PORT` that collides with a sidecar.


**Credential/authentication failures**
- Check the `hyrxmq-credentials` secret is present and injected:
  `kubectl -n hyrxmq exec deploy/hyrxmq -- sh -c 'test -n "$HYRXMQ_USERS"'` (checks presence without printing the secret).
- After rotating the secret, restart the deployment.

**Graceful shutdown hangs to `SIGKILL`**
- If the container is killed at the 30s grace deadline, increase
  `terminationGracePeriodSeconds` or reduce drain time. Confirm the image links
  the signal shim (`hyrxmq-listen`) — the plain `mojo run` JIT path does not.


## 11. Production-readiness boundary

The manifests in this directory were used for kind lifecycle qualification.
A successful kind rollout proves that this particular test deployment can
start, respond to its configured probes and terminate; it does not establish
that the checked-in defaults are a production configuration.

Before treating these manifests as production-ready, resolve every deployment
profile mismatch listed in
[docs/PRODUCTION_DEPLOYMENT_PROFILE.md](docs/PRODUCTION_DEPLOYMENT_PROFILE.md),
including the intentionally disabled default persistence mode, the absence of a persistent volume in the default manifest, development credentials, immutable image provenance and resource headroom. A durable deployment must explicitly add the backend path and matching volume mount.

The checked-in deployment remains configured for persistence-disabled operation until an operator explicitly selects a backend and supplies a persistent volume. Do not increase replicas or infer shared state. Do not configure the admin HTTP port in the
current single-tier serving binary: it fails startup when that unsupported
concurrent tier is requested.
