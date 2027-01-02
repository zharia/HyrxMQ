# HyrxMQ operator runbook

**Status:** operational procedure for the single-replica AMQP TCP deployment profile. Persistence is disabled by default; disk-backed modes require an explicitly mounted writable path. This runbook does not confer production approval or capacity certification.

## 1. Product contract

HyrxMQ is one independent broker process with selectable persistence: `disabled`
(default), `memory`, `file` and `rust-wal`. In disabled/memory modes,
queues, exchanges, messages, consumers and unacknowledged deliveries are lost
when that process terminates. File and Rust WAL modes recover journaled state
from the configured path; backup/restore, replication and cross-node failover
remain separate operational capabilities and are not implied by persistence.

The container filesystem contract is documented separately in
[CONTAINER_FILESYSTEM.md](CONTAINER_FILESYSTEM.md): the default profile uses a
read-only root filesystem and no broker-state volume. Disk-backed modes require
a writable volume mounted at `HYRXMQ_STORAGE_PATH` and owned by UID/GID 10001.

The supported first-deployment shape is one Linux amd64 pod, one replica,
AMQP TCP on 5672, SASL PLAIN authentication, and no in-process admin HTTP.
The Kubernetes Service is ClusterIP; exposing it outside the cluster requires
a separately approved ingress/network and TLS design.

## 2. Local Docker qualification

Build the container:

```sh
docker build -t hyrxmq:local .
```

Provide credentials through the environment (not an image layer, command
argument or source file), then start the container:

```sh
export HYRXMQ_USERS='service-user:replace-with-a-long-random-secret'
docker run -d --name hyrxmq --restart unless-stopped \
  -p 5673:5672 \
  -e HYRXMQ_USERS \
  hyrxmq:local
```

The host port is 5673 to avoid collision with a local RabbitMQ service; the
container listens on 5672. Verify the container and logs:

```sh
docker ps --filter name=hyrxmq
docker logs --tail 100 hyrxmq
```

Stop or restart:

```sh
docker stop hyrxmq
docker start hyrxmq
```

A restart creates an empty broker in `disabled`/`memory` modes. In `file`/`rust-wal` modes, the broker replays journaled state from the configured path and mounted volume.

## 3. Kubernetes deployment

Do not apply `k8s/secret.yaml` unchanged. It is a local qualification
placeholder. Create the namespace and ConfigMap, then create the credential
Secret from a protected file or secret manager. Example:

```sh
kubectl create namespace hyrxmq
kubectl -n hyrxmq apply -f k8s/configmap.yaml
kubectl -n hyrxmq create secret generic hyrxmq-credentials \
  --from-literal=HYRXMQ_USERS='service-user:replace-with-a-long-random-secret'
```

The checked-in WSS TLS Secret is optional and not part of the first-release
AMQP-only profile. Do not place private keys in a ConfigMap. The default
ConfigMap explicitly selects `disabled`; to enable `file` or `rust-wal`, update
the mode and mount a persistent volume at `/var/lib/hyrxmq`. For `file`, set
`HYRXMQ_STORAGE_PATH=/var/lib/hyrxmq/broker.wal`; for `rust-wal`, use the
WAL directory `/var/lib/hyrxmq/wal`.

Render the deployment against an actual, published immutable OCI digest:

```sh
bash scripts/render_k8s_release.sh \
  ghcr.io/zharia/hyrxmq@sha256:<64-lowercase-hex-digest> \
  > /tmp/hyrxmq-deployment.yaml
```

The renderer rejects mutable tags. Apply the rendered manifest and Service:

```sh
kubectl apply -f /tmp/hyrxmq-deployment.yaml
kubectl apply -f k8s/service.yaml
kubectl -n hyrxmq rollout status deployment/hyrxmq --timeout=180s
kubectl -n hyrxmq get pods -l app.kubernetes.io/name=hyrxmq -o wide
kubectl -n hyrxmq get service hyrxmq
```

Verify the live service port from a cluster-local diagnostic pod:

```sh
kubectl -n hyrxmq run amqp-check --rm -i --restart=Never \
  --image=busybox:1.36 -- nc -vz hyrxmq 5672
```

The readiness and liveness probes are TCP socket probes. They prove that the
listener accepts TCP, not that an authenticated AMQP publish/consume operation
is succeeding. Confirm end-to-end service health with a client probe using
the same network policy and credentials as the application.

## 4. Health and incident diagnosis

Start with:

```sh
kubectl -n hyrxmq get pods -l app.kubernetes.io/name=hyrxmq
kubectl -n hyrxmq describe pod -l app.kubernetes.io/name=hyrxmq
kubectl -n hyrxmq logs deployment/hyrxmq --since=15m
kubectl -n hyrxmq get events --sort-by=.lastTimestamp
```

Runtime logs are structured JSON on stdout. Set `HYRXMQ_LOG_LEVEL` to
`DEBUG`, `INFO`, `WARN` or `ERROR`; unknown values prevent startup.
Connection accepted/refused/closed and protocol-method records carry
connection-scoped correlation identifiers. Kubernetes/container-runtime
logging owns collection, rotation and retention. HyrxMQ does not create or
rotate broker log files.

The status exporter is a formatter/snapshot API, not an HTTP endpoint. Do not
attempt to scrape `/metrics` from the broker; no in-process metrics HTTP
listener is promised by the first-release profile.

For crash loops or memory pressure, collect the prior container log before
deleting or replacing the Pod:

```sh
kubectl -n hyrxmq logs <pod-name> --previous
kubectl -n hyrxmq describe pod <pod-name>
```

Do not raise the broker memory ceiling to the cgroup limit. The current
Kubernetes resource values are qualification values, not production sizing;
PR5 must set a measured headroom budget before release.

## 5. Credential rotation

Credential-file reload uses SIGHUP. The new file must be complete, correctly
formatted and atomically installed before signalling the process. Use
restrictive file permissions (for example 0600); replace on the same
filesystem with an atomic rename. If parsing fails, the current credential
table remains active. Existing sessions are not revoked by reload.

For Kubernetes Secret-backed environment variables, changing the Secret does
not mutate the already-running process environment. Roll the Pod after
updating the Secret:

```sh
kubectl -n hyrxmq create secret generic hyrxmq-credentials \
  --from-literal=HYRXMQ_USERS='service-user:new-long-random-secret' \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n hyrxmq rollout restart deployment/hyrxmq
kubectl -n hyrxmq rollout status deployment/hyrxmq --timeout=180s
```

The rollout terminates the old process and therefore discards all broker
state. Coordinate client topology recreation and republishing with the
application owner.

## 6. TLS certificate lifecycle

The TLS certificate and key are loaded at process startup. TLS certificate
hot reload is **not implemented**; SIGHUP reloads only the configured
credential file and does not reload TLS material or revoke established
sessions.

### Certificate and trust-store requirements

Use a CA-issued server certificate with a SAN matching the DNS name clients
use, a corresponding private key, and the full issuing chain required by the
client trust store. Keep the private key in a Kubernetes Secret or external
secret manager, restrict file/secret access to the broker service account,
and never place private keys in a ConfigMap, image layer, command argument or
repository. The configured HYRXMQ_TLS_CA_PATH is the trust bundle used by the
broker to validate client certificates when mTLS is enabled; clients
independently validate the broker's server certificate.

The current implementation delegates certificate-chain validation and
certificate time-validity checks to OpenSSL's configured trust store. The
repository does not configure a CRL or OCSP responder/checking policy.
Accordingly, **revocation checking is not a claimed broker capability**.
The owner/operator must define the issuing CA, trust-store ownership, expiry
monitoring, renewal window, revocation handling, compromise response and
rotation cadence before production approval. The exact policy remains a PR2
sign-off item.

### Renewal and rotation procedure

1. Issue the replacement certificate/key from the approved CA. Ensure SAN,
   EKU/key usage, validity period and chain are correct for the intended
   server/client roles.
2. Store the certificate, key and (where applicable) client CA bundle in the
   approved secret manager. Apply restrictive filesystem permissions (for
   example, 0600 for a mounted private-key file).
3. Update the Kubernetes Secret or secret-manager version. Do not overwrite
   the active key in place while assuming the process will reload it.
4. Validate the new material outside the production rollout: verify chain,
   SAN/hostname, dates and key/certificate match; test mTLS client acceptance
   and rejection against the intended trust bundle.
5. Perform a controlled Pod restart/redeploy so the process loads the new
   certificate/key and CA bundle. A restart discards all volatile broker
   queues, messages, consumers and unacknowledged deliveries; coordinate
   clients to pause publishers and recreate topology.
6. Verify the new AMQPS server identity from an ordinary TLS client and,
   when mTLS is enabled, verify a trusted client succeeds while an untrusted
   or missing client certificate is rejected.
7. Retain the old certificate only for the approved overlap period, then
   revoke/retire it through the issuing CA's process and remove old trust
   material according to the operator's policy.

A successful positive handshake alone does not establish expiry, revocation,
renewal or compromise-response policy. The release owner must record how
expired/not-yet-valid certificates are handled by the deployed OpenSSL
configuration, how revocation is performed operationally in the absence of a
broker CRL/OCSP check, and who authorises emergency key rotation.

### Shutdown behaviour during certificate operations

The TLS listener uses a serial blocking-read path. If SIGTERM/SIGINT arrives
while OpenSSL is blocked reading from an idle TLS peer, the TLS-specific
async-signal-safe handler calls _exit(0). This bounds process termination
and lets the operating system close the listening and peer sockets, but it
does **not** perform a TLS close_notify exchange, drain messages or preserve
unacknowledged deliveries. This is deliberately different from plaintext
event-driven TCP shutdown, which stops accepting, closes active peer sockets
and exits after the bounded serving dose.

The idle-TLS-peer process-exit probe passed its dedicated step in
[multi-client workflow #170](https://github.com/zharia/HyrxMQ/actions/runs/53200557279);
the full client workflow is still the retained end-to-end qualification.
Never document this as graceful TLS shutdown or message draining.

## 7. Planned termination / restart

The plaintext TCP event-driven listener responds to SIGTERM/SIGINT, stops
admitting new peers, closes active peer sockets, releases connection/session
state and exits within the tested bound. This is not message draining:
queued and unacknowledged messages are discarded with volatile process state.

Before a planned restart:
1. Notify application owners and stop or pause publishers at the application
   layer.
2. Arrange client reconnect and topology declaration.
3. For plaintext event-driven TCP, allow the tested bounded peer-close path.
   For TLS, expect an immediate process exit without TLS close_notify; do not
   assume the client receives a graceful close alert.
4. Perform the rollout/restart.
5. Confirm readiness and authenticated AMQP connectivity.
6. Verify application topology and resume publishers.
7. Republish any application data that must exist in the new process.

## 8. Escalation evidence

Attach the source commit, image digest, Pod events, current and previous logs,
client library/version, AMQP method/reply code, connection correlation ID,
resource usage, and a minimal reproducible client trace. Do not attach
passwords, private keys, connection URLs containing credentials, or message
payloads containing sensitive data.

## 9. Explicitly unsupported operations

There is no broker-state backup/restore, persistent-volume attachment,
durable-acknowledgement guarantee, cross-node replication, clustering, quorum
recovery, transparent failover, in-process HTTP management endpoint or
automatic server-side client reconnection. Do not run a recovery procedure
that implies any of these capabilities.
