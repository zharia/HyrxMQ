# HyrxMQ operator runbook

**Status:** operational procedure for the single-replica, volatile AMQP TCP
deployment profile. This runbook does not confer production approval or
capacity certification.

## 1. Product contract

HyrxMQ is one independent broker process with volatile in-memory state.
Queues, exchanges, messages, consumers and unacknowledged deliveries are lost
when that process terminates or is replaced. There is no broker-state backup,
restore, replication or restart recovery. Clients must redeclare topology and
republish application state after a process replacement.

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

A restart creates an empty broker. It does not restore messages or topology.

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
AMQP-only profile. Do not place private keys in a ConfigMap.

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

## 6. TLS certificate renewal

The broker's TLS certificate hot reload is not implemented. Renew the
certificate/Secret, validate its chain and key permissions, then perform a
controlled Pod restart/redeploy. Verify the server name, trust chain and (when
enabled) client certificate policy using a live AMQPS client. A successful
handshake does not prove expiry/revocation or renewal policy; those remain PR2
security requirements.

The TLS listener currently uses a serial blocking-read path. The bounded
active-peer shutdown qualification applies to event-driven plaintext TCP, not
to a TLS peer stalled during a blocking read. Do not promise the same
termination bound for TLS until that path is qualified.

## 7. Planned termination / restart

The plaintext TCP event-driven listener responds to SIGTERM/SIGINT, stops
admitting new peers, closes active peer sockets, releases connection/session
state and exits within the tested bound. This is not message draining:
queued and unacknowledged messages are discarded with volatile process state.

Before a planned restart:
1. Notify application owners and stop or pause publishers at the application
   layer.
2. Arrange client reconnect and topology declaration.
3. Perform the rollout/restart.
4. Confirm readiness and authenticated AMQP connectivity.
5. Verify application topology and resume publishers.
6. Republish any application data that must exist in the new process.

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
