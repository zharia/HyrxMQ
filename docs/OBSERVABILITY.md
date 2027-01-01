# Observability

## Principle

Observability must not become a hidden hot-path tax.

## Implementation status (reconciled 1 January 2027)

| Surface | Status | Evidence |
|---------|--------|----------|
| Prometheus text export | IMPLEMENTED as a formatter | `BrokerStatus.to_prometheus()` (`src/hyrxmq/status.mojo`) |
| JSON status export | IMPLEMENTED as a formatter | `BrokerStatus.to_json()` |
| Broker health/readiness/listening state | IMPLEMENTED in status snapshot | `BrokerStatus`; listener overlays connection counters |
| Queue and consumer gauges | IMPLEMENTED | `BrokerStatus.queues`, `consumers` |
| Message published/delivered/acked/rejected counters | IMPLEMENTED in status snapshot | `BrokerStatus` / engine statistics |
| Active/refused connection and content-error counters | IMPLEMENTED in listener status snapshot | `AMQPListener.status()` |
| Buffer-pool counters/gauges | IMPLEMENTED | `PoolStats` exported by `BrokerStatus` |
| Publish/consume latency histograms | IMPLEMENTED, fixed buckets | `LatencyHistogram`; Prometheus exposition uses cumulative buckets |
| Percentile estimates (p50/p95/p99/p99.9) | NOT IMPLEMENTED | Fixed buckets are exported; no quantile calculation is exposed |
| Structured JSON record formatting | IMPLEMENTED | `log_json()` in `src/hyrxmq/logging.mojo` |
| Runtime stdout sink | IMPLEMENTED | `emit_log()` emits one redacted JSON line per enabled event |
| Log severity filtering | IMPLEMENTED | `HYRXMQ_LOG_LEVEL=DEBUG|INFO|WARN|ERROR`; startup rejects unknown values |
| Secret-field redaction | IMPLEMENTED, conservative | `redact_fields_json()` / `log_json_redacted()` |
| Connection correlation | IMPLEMENTED for the qualified event set | Lifecycle, AMQP method-dispatch, queue declaration, publish routed/rejected and acknowledgement-request records carry the per-connection `correlation_id`; two simultaneous client sessions are checked in [interop run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475) |
| Log rotation/retention | HOST RESPONSIBILITY | Use container-runtime log rotation or systemd journal retention; broker intentionally does not open or rotate a log file |
| Graceful shutdown | QUALIFIED for event-driven plaintext TCP | SIGTERM stops the loop, closes active peer sockets and releases per-connection state; runtime probe passes within 3 seconds |
| TLS blocked-read shutdown | NOT PROVEN | TLS uses the serial blocking transport path; see the release-path risk |
| Credential reload | IMPLEMENTED | SIGHUP requests credential-file reload; not general config or TLS certificate reload |
| HTTP `/metrics` endpoint | NOT IMPLEMENTED | Formatter exists; first-release profile excludes in-process admin HTTP |
| Tracing | NOT IMPLEMENTED | No trace context or sampling implementation |

## Metrics

The current snapshot/exporter covers broker readiness, listener state,
queue/consumer counts, message publish/delivery/ack/reject counts, active and
refused connections, content errors, buffer-pool statistics, and publish/
consume latency histograms.

It does **not** yet provide a complete operational metric set. Missing or
unproven metrics include routing counts, redelivery and nack/reject reasons,
publisher-confirm counters, channel counts, bytes in/out, resource pressure
outside the buffer pool, protocol-error taxonomy, and end-to-end latency
percentiles. The `auth_failures` status field is present in the serialized
shape but is not yet wired to a live listener counter; do not treat it as an
observed metric.

## Histograms

Publish and consume histograms use fixed, disjoint internal buckets. The
Prometheus exporter converts these to cumulative `_bucket{le=...}` samples,
as required by the Prometheus exposition format. The histogram currently
exports count and sum; it does not calculate p50, p95, p99 or p99.9. Consumers
may estimate quantiles from bucket data, subject to bucket resolution.

## Structured logging

The runtime emits one-line redacted JSON records to standard output.
`HYRXMQ_LOG_LEVEL` sets the minimum severity and is validated before the
broker starts. The first lifecycle events include `connection.accepted`,
`connection.refused` and `connection.closed`; accepted/closed records use
the same connection ID as `correlation_id`.

For containers, log collection, rotation and retention belong to the node's
container runtime/logging agent. For systemd services, stdout/stderr are
captured by journald and retention is configured by the operator. HyrxMQ does
not create broker log files or implement a second file-rotation lifecycle.
Do not claim full connection tracing: protocol and broker-operation records
are not yet emitted with the connection ID.

The runtime probe in `scripts/interop/logging_probe.py` checks JSON validity,
correlation continuity, severity filtering and absence of the configured
probe secret.

## Graceful shutdown

For event-driven plaintext TCP, SIGTERM/SIGINT is observed on the poll loop.
After the current bounded serving dose, the loop stops and closes every live
connection, unregistering its consumers and releasing connection-owned state.
A built-process probe keeps an AMQP peer active and verifies peer EOF and
process exit within three seconds.

This is bounded connection teardown, not a promise to drain queued messages or
preserve unacknowledged deliveries. Broker state is volatile and is discarded
on process exit. TLS currently uses a serial blocking read path; shutdown
during a stalled TLS read remains unqualified.

## Tracing

Tracing is not implemented. When introduced, it must be optional and
sampling-aware. Never make verbose tracing the default for high-throughput
production workloads.

## Diagnostics

Available diagnostics are limited to the current status snapshot, basic
topology description and queue/consumer statistics. Structured snapshots for
connections, consumers, scheduler and transport internals remain incomplete.
