# GATE_06_OPERATIONS_OBSERVABILITY.md

**Reconciled:** 1 January 2027
**Historical assessment baseline:** 11 September 2026
**Assessor:** Automated evidence reconciliation + source review

---

## Gate verdict: PARTIAL PASS

**Scope reconciliation — 1 January 2027:** the first-production-release
profile is a single AMQP TCP listener. Concurrent TCP/UDS/WSS/admin-HTTP
serving is explicitly deferred and is not a v0.0.5 or PR3 blocker (DP-10).
The remaining M5.2 log sink/rotation/correlation work remains open. The
separate restart/reconnect churn harness is tracked under M6.2.

## 1. Metrics

| Metric | Status | Evidence |
|--------|--------|----------|
| messages published | IMPLEMENTED | engine statistics; `BrokerStatus.to_prometheus()` / `to_json()` |
| messages routed | NOT IMPLEMENTED | — |
| messages delivered | IMPLEMENTED | engine statistics; status exporter |
| messages acknowledged | IMPLEMENTED | engine statistics; status exporter |
| messages rejected | IMPLEMENTED | engine statistics; status exporter |
| redeliveries | NOT IMPLEMENTED | — |
| rejects/nacks by reason | NOT IMPLEMENTED | — |
| confirms | NOT IMPLEMENTED | — |
| queue depth / queue count | IMPLEMENTED | Router queue state; status queue gauge |
| consumer count | IMPLEMENTED | Router consumer state; status consumer gauge |
| active connections | IMPLEMENTED | `AMQPListener.status()` |
| refused connections | IMPLEMENTED | `AMQPListener.status()` |
| channel count | NOT IMPLEMENTED | — |
| bytes in/out | NOT IMPLEMENTED | — |
| publish/consume latency buckets | IMPLEMENTED | `LatencyHistogram`, exported by `BrokerStatus.to_prometheus()` |
| routing/delivery latency | NOT IMPLEMENTED as distinct metrics | — |
| p50/p95/p99/p99.9 quantiles | NOT IMPLEMENTED | Fixed buckets are exposed; no quantile calculation is exposed |
| content errors | IMPLEMENTED | `AMQPListener.status()` |
| protocol error taxonomy | NOT IMPLEMENTED | — |
| buffer-pool allocations/reuses/capacity/in-use | IMPLEMENTED | `BrokerStatus.pool_stats` |
| general process/resource pressure | NOT IMPLEMENTED | — |

**Prometheus histogram correction — 1 January 2027:** source review found
that the internal latency buckets are disjoint, whereas Prometheus histogram
`_bucket{le=...}` samples must be cumulative. The exporter now accumulates
the internal buckets when rendering. A regression test checks every boundary
and the `+Inf` count in
`tests/phase10/metrics_export_test.mojo`. This is a correctness fix to the
export format, not a claim that percentile values are directly calculated.

The JSON and Prometheus exporters are pure formatters. There is no HTTP
`/metrics` endpoint in the first-release profile.

## 2. Structured logging

| Requirement | Status | Evidence |
|-------------|--------|----------|
| One-line JSON log records | TESTED | `log_json()`; `tests/phase10/logging_test.mojo` |
| Level filtering | TESTED | `log_level_rank()` / `should_log()` |
| JSON escaping | TESTED | `logging_test.mojo` |
| Conservative sensitive-field redaction | IMPLEMENTED | `redact_fields_json()` / `log_json_redacted()` |
| Configurable stdout/stderr/file sink | NOT IMPLEMENTED | Formatter only |
| File rotation/retention | NOT IMPLEMENTED | No file sink |
| Per-connection correlation propagation | NOT IMPLEMENTED | Correlation field is accepted by formatter but not propagated from connection identity through protocol/broker logs |

**Assessment:** the logging module remains a formatting/filtering primitive.
No sink, rotation or log shipping is present. M5.2 remains open.

## 3. Histograms

| Requirement | Status |
|-------------|--------|
| Publish/consume fixed-bucket histograms | IMPLEMENTED |
| Correct cumulative Prometheus bucket exposition | IMPLEMENTED; regression test added 1 January 2027 |
| p50/p95/p99/p99.9 direct estimates | NOT IMPLEMENTED |

The fixed buckets provide distribution observations and count/sum. They do
not yield exact percentile values.

## 4. Tracing

| Requirement | Status |
|-------------|--------|
| Optional tracing | NOT IMPLEMENTED |
| Sampling-aware | NOT IMPLEMENTED |
| Controlled verbosity | NOT IMPLEMENTED |

## 5. Diagnostics

| Requirement | Status | Evidence |
|-------------|--------|----------|
| Topology snapshot | PARTIAL | `HyrxEngine.describe_topology()` (text/AST description, not structured) |
| Connection snapshot | PARTIAL | active/refused counts only; no per-connection records |
| Queue snapshot | PARTIAL | `Router.queue_depth()`, `queue_names()` |
| Consumer snapshot | PARTIAL | aggregate consumer count; no per-consumer snapshot |
| Resource pressure | PARTIAL | buffer-pool counters only |
| Scheduler snapshot | NOT IMPLEMENTED | — |
| Transport snapshot | NOT IMPLEMENTED | — |

## 6. Operational controls

| Requirement | Status |
|-------------|--------|
| Graceful shutdown seam | IMPLEMENTED (`AMQPListener.begin_shutdown()`) |
| SIGTERM/SIGINT handler installation | IMPLEMENTED (`shutdown_shim.c` and `shutdown.mojo`) |
| Credential-file reload | IMPLEMENTED via SIGHUP; serving-thread reload |
| General configuration reload | NOT IMPLEMENTED |
| TLS certificate hot reload | NOT IMPLEMENTED |
| Bounded in-flight drain deadline | NOT PROVEN |
| Log rotation | NOT IMPLEMENTED |

The old 2026 assessment's "OS signal handlers NOT IMPLEMENTED" row is
superseded: the current listen entry point installs SIGTERM/SIGINT handling.
The shutdown seam and signal wiring do not, by themselves, prove bounded
in-flight draining.

## 7. Regression evidence

The current focused metrics and logging regression sources are:

- `tests/phase10/metrics_export_test.mojo`
- `tests/phase10/logging_test.mojo`

The historical **52/0 PASS** count is retained only as a dated 2026 baseline;
it is not a current 2027 qualification receipt. The metrics-exporter and
structured-logging regression tests are now explicit steps in fast CI. Both
`PHASE10_METRICS_EXPORT_TEST=PASS` and `PHASE10_LOGGING_TEST=PASS` were
observed in the Build and Router regression job of
[fast CI #536](https://github.com/zharia/HyrxMQ/actions/runs/53141815376).
The other fast-CI jobs are completing independently; this focused job passed.

## 8. Gate artifacts

| Artifact | Location |
|----------|----------|
| Observability requirements | `docs/OBSERVABILITY.md` |
| Metric export | `src/hyrxmq/status.mojo` |
| Structured logging | `src/hyrxmq/logging.mojo` |
| Metrics tests | `tests/phase10/metrics_export_test.mojo` |
| Logging tests | `tests/phase10/logging_test.mojo` |
| This gate | `docs/engineering/GATE_06_OPERATIONS_OBSERVABILITY.md` |
