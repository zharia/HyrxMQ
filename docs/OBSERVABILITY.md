# Observability

## Principle

Observability must not become a hidden hot-path tax.

## Implementation status (reconciled 1 January 2027)

| Surface | Status | Evidence |
|---------|--------|----------|
| Prometheus text export | IMPLEMENTED as a formatter | `BrokerStatus.to_prometheus()` (`src/hyrxmq/status.mojo`) |
| JSON status export | IMPLEMENTED as a formatter | `BrokerStatus.to_json()` |
| Structured JSON record formatting | IMPLEMENTED | `log_json()` in `src/hyrxmq/logging.mojo` |
| Log severity filtering | IMPLEMENTED | `log_level_rank()` / `should_log()` |
| Secret-field redaction | IMPLEMENTED, conservative | `redact_fields_json()` / `log_json_redacted()` |
| Log sink / rotation | NOT IMPLEMENTED | Caller currently owns destination; no built-in stdout/file sink or rotation |
| End-to-end connection correlation | NOT IMPLEMENTED | Formatter accepts a correlation field; no connection ID propagation through protocol/broker paths |
| Graceful shutdown | IMPLEMENTED | `AMQPListener.begin_shutdown()`; SIGTERM/SIGINT via `shutdown_shim.c` |
| HTTP `/metrics` endpoint | NOT IMPLEMENTED | Formatter exists; first-release profile excludes in-process admin HTTP |
| Histograms (p50/p95/p99) | NOT IMPLEMENTED | — |
| Tracing | NOT IMPLEMENTED | — |

## Metrics

Expose at least:

- messages published
- messages routed
- messages delivered
- messages acknowledged
- redeliveries
- rejects/nacks
- confirms
- queue depth
- consumer count
- connection count
- channel count
- bytes in/out
- routing latency
- delivery latency
- persistence latency
- errors
- dropped/rejected messages
- resource usage

## Histograms

Latency histograms should support:

- p50
- p95
- p99
- p99.9

where measurement cost is acceptable.

## Tracing

Tracing should be optional and sampling-aware.

Never make verbose tracing the default for high-throughput production workloads.

## Diagnostics

Provide controlled diagnostic snapshots for:

- topology
- connections
- queues
- consumers
- resource pressure
- persistence
- scheduler
- transport
