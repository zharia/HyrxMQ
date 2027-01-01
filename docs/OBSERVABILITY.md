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
| Log severity filtering | IMPLEMENTED | `log_level_rank()` / `should_log()` |
| Secret-field redaction | IMPLEMENTED, conservative | `redact_fields_json()` / `log_json_redacted()` |
| Log sink / rotation | NOT IMPLEMENTED | Caller currently owns destination; no built-in stdout/file sink or rotation |
| End-to-end connection correlation | NOT IMPLEMENTED | Formatter accepts a correlation field; no connection ID propagation through protocol/broker paths |
| Graceful shutdown signal path | IMPLEMENTED | SIGTERM/SIGINT through `shutdown_shim.c`; bounded in-flight drain semantics remain unproven |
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

The current logging module provides one-line JSON formatting, severity
filtering, escaping and conservative sensitive-field redaction. It is a
formatter only. No built-in output sink, file rotation, retention, shipping,
or connection-ID propagation is implemented.

## Tracing

Tracing is not implemented. When introduced, it must be optional and
sampling-aware. Never make verbose tracing the default for high-throughput
production workloads.

## Diagnostics

Available diagnostics are limited to the current status snapshot, basic
topology description and queue/consumer statistics. Structured snapshots for
connections, consumers, scheduler and transport internals remain incomplete.
