# Observability

## Contract

Observability must not become a hidden hot-path tax. The first-release
operational surface is a snapshot/formatter plus structured stdout events.
There is no in-process HTTP admin or `/metrics` endpoint in the first-release
broker profile.

## Implemented status snapshot

`BrokerStatus` is populated by the broker engine, AMQP service and listener.
The JSON and Prometheus formatters expose these current fields:

| Surface | Current state |
|---|---|
| Broker uptime, readiness and listener state | Implemented |
| Declared queues and active consumers | Implemented gauges |
| Ready and unacknowledged messages | Implemented gauges, from live Router/service state |
| Open AMQP channels | Implemented gauge, from per-connection channel ownership |
| Published, delivered, acknowledged and rejected messages | Implemented counters |
| Active and refused connections | Implemented gauge/counter |
| AMQP transport bytes received/sent | Implemented counters at the listener boundary; includes protocol header, frames and heartbeats, but excludes TCP/TLS record overhead |
| In-flight publish reassembly bytes | Implemented gauge for declared body bytes currently being assembled |
| In-flight publish admission ceiling | Implemented gauge exposing the configured max_memory_bytes limit |
| Content errors | Implemented counter |
| Queue-capacity rejection | Implemented counter |
| Memory-admission rejection | Implemented counter |
| SASL authentication failures | Implemented counter |
| Buffer-pool allocations, reuse, capacity and in-use | Implemented counters/gauges |
| Publish and consume latency | Implemented fixed-bucket histograms, count and sum |

The broker service wires `channels`, `messages_unacked`, `auth_failures`,
`memory_rejections`, `queue_rejections`, `inflight_publish_bytes` and
`inflight_publish_bytes_limit` into the live status snapshot. The listener
overlays active/refused connection, transport-byte and content-error counters.
The byte counters measure AMQP octets at the transport contract boundary:
the protocol header, frames and heartbeat traffic are included, while
underlying TCP/IP and TLS record overhead is excluded. The in-flight gauges
report declared body bytes under reassembly and the configured memory
admission ceiling; they are not a measure of total process RSS.

The corresponding formatter fields are exercised with non-zero values by
`tests/phase10/metrics_export_test.mojo`, not merely checked at their default
zero values. The same regression checks the histogram exposition boundaries.

## Metrics not currently exposed

The following are not currently represented by distinct broker metrics:

- per-connection byte breakdowns (aggregate listener counters are exposed);
- total routed-message counts as a separate measure from published/delivered;
- redelivery counts and nack/reject reason breakdowns;
- publisher-confirm counters and confirm latency;
- delayed-message gauges (there is no advertised delayed-message feature);
- a structured AMQP protocol-error taxonomy;
- host CPU/RSS/cgroup pressure and scheduler/transport internals;
- direct p50/p95/p99/p99.9 estimates.

Host-level resource monitoring belongs to the container runtime or orchestrator.
The broker's pool counters are not a substitute for process RSS or cgroup
headroom. Capacity claims must be based on measured deployment workloads, not
inferred from the current gauges.

## Prometheus histogram semantics

Publish and consume histograms use fixed, disjoint internal buckets. The
Prometheus exporter converts those to cumulative `_bucket{le=...}` samples,
including the `+Inf` count. It exports count and sum; it does not calculate
quantiles. Consumers may estimate quantiles from the bucket distribution,
subject to the configured bucket resolution. The cumulative conversion is
covered by a regression that checks each boundary.

## Structured logging

The runtime emits one-line redacted JSON records to standard output.
`HYRXMQ_LOG_LEVEL` sets the minimum severity and invalid values prevent
startup. The qualified event set includes:

- connection accepted, refused and closed;
- AMQP method dispatch, with class/method coordinates;
- queue declaration;
- publish routed and queue-capacity rejected;
- acknowledgement requests.

Each event carries the stable connection identifier as `correlation_id`.
The runtime probe holds two authenticated client connections concurrently and
checks distinct IDs, accept/close continuity and correlation across the
qualified protocol/broker events. It also checks JSON parsing, severity
filtering, escaping and absence of a configured probe secret. The current
probe is `scripts/interop/logging_probe.py`; the latest full qualification is
[multi-client run #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710).

For containers, log collection, rotation and retention belong to the node's
container runtime/logging agent. For systemd services, stdout/stderr are
captured by journald and retention is configured by the operator. HyrxMQ does
not create broker log files or implement a second file-rotation lifecycle.
This event correlation is not distributed tracing or complete engine-internal
instrumentation.

## Startup, readiness and liveness

The production Kubernetes profile uses TCP probes against the AMQP listener
on port 5672:

- startup succeeds when the process has bound the AMQP listener;
- readiness means the AMQP TCP endpoint is accepting connections;
- liveness means the listener remains available, so Kubernetes restarts a
  process whose listener has stopped.

These are transport-level checks, not semantic queue-capacity or dependency
health endpoints. Queue/resource limits are enforced through AMQP backpressure
and explicit protocol errors (for example, queue-full `RESOURCE_ERROR 506`);
a full queue is not by itself a reason to restart a healthy broker. The
profile deliberately does not advertise HTTP probes or an HTTP scrape
endpoint. The probe/resource/termination contract passed the Kubernetes
1.36.8, 1.37.0 and 1.38.0 matrix in
[Kubernetes run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624).

## Graceful shutdown

For event-driven plaintext TCP, SIGTERM/SIGINT is observed on the poll loop.
After the current bounded serving dose, the loop stops and closes live
connections, unregistering consumers and releasing connection-owned state.
A built-process probe keeps an AMQP peer active and verifies peer EOF and
process exit within three seconds in
[multi-client run #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710).

This is bounded connection teardown, not a promise to drain queued messages
or preserve unacknowledged deliveries. Broker state is volatile and is
discarded on process exit. The TLS listener currently uses a serial blocking
read path; shutdown while a TLS peer is stalled in that read is not yet
qualified. The Kubernetes termination grace period bounds orchestration
termination, but is not evidence of graceful TLS-read interruption.

## Credential and configuration reload

SIGHUP reloads the configured credential file by parsing a candidate user
table before replacing the active table. A failed parse leaves the active
table unchanged. This does not reload inline environment credentials, general
broker configuration or TLS certificates. TLS certificate replacement
requires restart/redeploy.

## Diagnostics and non-goals

The current diagnostics are the status snapshot, basic topology description
and aggregate queue/consumer statistics. Structured per-consumer, scheduler
and transport snapshots remain incomplete. Optional tracing, sampling and an
HTTP metrics/admin endpoint are not implemented or advertised.
