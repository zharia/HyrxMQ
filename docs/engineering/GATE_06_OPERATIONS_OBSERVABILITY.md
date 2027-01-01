# GATE_06_OPERATIONS_OBSERVABILITY.md

**Reconciled:** 1 January 2027
**Historical assessment baseline:** 11 September 2026
**Assessor:** Automated evidence reconciliation + source review

---

## Gate verdict: PARTIAL PASS

**Scope reconciliation — 1 January 2027:** the first-production-release
profile is a single AMQP TCP listener. Concurrent TCP/UDS/WSS/admin-HTTP
serving is explicitly deferred and is not a v0.0.5 or PR3 blocker (DP-10).
The logger now has a runtime stdout sink and connection-lifecycle correlation;
log retention/rotation is delegated to the container runtime or journald.
Full protocol/broker correlation and full operational metrics remain open.
The event-driven plaintext TCP/UDS shutdown path now closes active peers
within a bounded deadline; TLS serial-read shutdown is not yet qualified.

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
| One-line JSON log records | TESTED | `emit_log()` / `log_json()`; `tests/phase10/logging_test.mojo` |
| Runtime stdout sink | TESTED | `HYRXMQ_LOG_LEVEL`; live `logging_probe.py` |
| Level filtering | TESTED | `log_level_rank()` / `should_log()`; runtime INFO/WARN threshold probe |
| JSON escaping | TESTED | `logging_test.mojo` |
| Conservative sensitive-field redaction | TESTED | `redact_fields_json()`; runtime probe confirms probe secret absent |
| Connection lifecycle correlation | TESTED | accept/refuse/close records carry stable `conn_id`; runtime probe checks accept/close continuity |
| Container/systemd rotation and retention | OPERATOR RESPONSIBILITY | stdout/stderr are collected by container runtime or journald; no broker file rotation |
| Protocol/broker operation correlation | TESTED for selected events | Queue declaration, publish routed/rejected and acknowledgement-request records carry the same connection correlation ID; two concurrent sessions are verified in [interop #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475) |

**Assessment:** the runtime sink and lifecycle correlation are implemented and
the workflow's focused probes passed in [interop run #41](https://github.com/zharia/HyrxMQ/actions/runs/53146897758). The workflow later failed in a separate Pika publisher-confirm assertion; that assertion has been corrected in commit `63180d7` and rerun. M5.2 is PARTIAL until protocol/broker events are correlated and the operator retention profile is documented.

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
| Active-peer teardown | TESTED for event-driven plaintext TCP/UDS; close_all releases service state |
| Bounded shutdown | TESTED for active plaintext TCP peer; exit + peer EOF within 3 seconds in interop run #41 |
| Message drain / unacked preservation | NOT PROVIDED; volatile broker state is discarded on process exit |
| TLS shutdown during blocked read | NOT PROVEN; serial TLS path can block signal polling |
| Credential-file reload | IMPLEMENTED via SIGHUP; serving-thread reload |
| General configuration reload | NOT IMPLEMENTED |
| TLS certificate hot reload | NOT IMPLEMENTED |
| Log rotation | OPERATOR RESPONSIBILITY; stdout is collected by container runtime/journald |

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
All jobs in fast CI #551 passed, including the broker build, router regressions,
ephemeral image, HyrxWASM native/module and browser compatibility. The runtime
logging and shutdown probe steps subsequently passed in interop run #41.

## 8. Gate artifacts

| Artifact | Location |
|----------|----------|
| Observability requirements | `docs/OBSERVABILITY.md` |
| Metric export | `src/hyrxmq/status.mojo` |
| Structured logging | `src/hyrxmq/logging.mojo` |
| Metrics tests | `tests/phase10/metrics_export_test.mojo` |
| Logging tests | `tests/phase10/logging_test.mojo` |
| This gate | `docs/engineering/GATE_06_OPERATIONS_OBSERVABILITY.md` |
