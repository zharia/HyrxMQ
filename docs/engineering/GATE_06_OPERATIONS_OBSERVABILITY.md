# GATE_06_OPERATIONS_OBSERVABILITY.md

**Reconciled:** 2 January 2027  
**Historical assessment baseline:** 11 September 2026  
**Assessor:** Source review and current CI evidence

---

## Gate verdict: PARTIAL PASS

The first-release observability and operations contract is now materially
qualified. The broker exposes live channel, unacknowledged-message,
authentication-failure, queue-rejection and memory-rejection status, AMQP
transport byte counters, and in-flight publish-reassembly bytes against the
configured admission ceiling, in addition to queue/consumer, message, listener,
pool and histogram values. The Prometheus/JSON formatter regression asserts
non-zero values for these counters and gauges. Runtime structured logging, selected broker-operation
correlation, secret redaction and bounded active plaintext TCP shutdown passed
with two concurrent sessions in [interop run #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710).

The production Kubernetes probes are explicitly transport-level startup,
readiness and liveness checks on AMQP TCP 5672. The three-version lifecycle,
resource and shutdown matrix passed in [Kubernetes run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624).

PR3 remains open for separate routing/redelivery/nack/reject/confirm metrics,
protocol-error taxonomy, host/process pressure supplied by the orchestrator
rather than the broker, and incomplete structured diagnostics. These are documented limitations; the
first-release profile does not claim an HTTP metrics endpoint or distributed
tracing.

## 1. Metrics

| Metric | Status | Evidence |
|---|---|---|
| Broker uptime/readiness/listener state | IMPLEMENTED | `BrokerStatus` |
| Queue count and ready-message depth | IMPLEMENTED | Router queue state and `BrokerStatus` |
| Consumer count | IMPLEMENTED | Router consumer state |
| Open channel count | IMPLEMENTED | `AMQPService.status()` counts per-connection open channels |
| Unacknowledged delivery count | IMPLEMENTED | `AMQPService.status()` aggregates live per-connection unacked counts |
| Messages published/delivered/acked/rejected | IMPLEMENTED | Engine statistics and status exporter |
| Active/refused connections | IMPLEMENTED | Listener status overlay |
| Content errors | IMPLEMENTED | AMQP service/listener status |
| Queue-capacity rejections | IMPLEMENTED | AMQP service counter, Prometheus/JSON fields |
| Memory-admission rejections | IMPLEMENTED | AMQP service counter, Prometheus/JSON fields |
| In-flight publish reassembly bytes/current admission limit | IMPLEMENTED | AMQP service status snapshot; formatter fields and non-zero fixture in metrics exporter regression |
| SASL authentication failures | IMPLEMENTED | AMQP service counter, Prometheus/JSON fields |
| Buffer-pool allocations/reuses/capacity/in-use | IMPLEMENTED | `PoolStats` |
| Publish/consume latency buckets | IMPLEMENTED | `LatencyHistogram`, fixed buckets/count/sum |
| Cumulative Prometheus histogram exposition | IMPLEMENTED and regression-tested | `metrics_export_test.mojo` checks every bucket and `+Inf` |
| AMQP transport bytes received/sent | IMPLEMENTED | Listener counters include AMQP header/frame/heartbeat octets; TCP/TLS record overhead excluded |
| Separate routed-message counter | NOT IMPLEMENTED | — |
| Redelivery and nack/reject reason counters | NOT IMPLEMENTED | — |
| Publisher-confirm counters/latency | NOT IMPLEMENTED | — |
| Delayed-message gauge | NOT APPLICABLE to advertised feature set | No delayed-message feature is promised |
| Protocol-error taxonomy | NOT IMPLEMENTED | — |
| Per-connection byte breakdowns | NOT IMPLEMENTED | Aggregate listener counters only |
| Host CPU/RSS/cgroup/scheduler pressure | HOST/ORCHESTRATOR RESPONSIBILITY | Broker exports pool and active in-flight publish gauges, not process RSS/cgroup pressure |
| Direct p50/p95/p99/p99.9 estimates | NOT IMPLEMENTED | Consumers may estimate from fixed buckets |

The current regression populates non-zero channel, unacked, rejected-message,
connection, content-error, memory-rejection, queue-rejection and
authentication-failure values. This verifies formatter output; source review
confirms the service wires its live counters into the status snapshot. It does
not create an HTTP endpoint.

## 2. Structured logging

| Requirement | Status | Evidence |
|---|---|---|
| One-line JSON records | TESTED | `emit_log()`, `log_json()`, `logging_test.mojo` |
| Runtime stdout sink | TESTED | Live process probe |
| Severity filtering | TESTED | INFO/WARN/DEBUG thresholds |
| JSON escaping | TESTED | `logging_test.mojo` and runtime parser |
| Conservative secret redaction | TESTED | Secret absence assertion |
| Connection lifecycle correlation | TESTED | Accepted/refused/closed records carry stable connection ID |
| Protocol method correlation | TESTED | Class/method coordinates and the same connection ID |
| Selected broker-operation correlation | TESTED | Queue declaration, publish routed/rejected and ack-request events |
| Two simultaneous connection identities | TESTED | Runtime probe asserts unique IDs and accept/close continuity for two real AMQP sessions in [interop #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710) |
| Log retention/rotation | OPERATOR RESPONSIBILITY | Container runtime or journald; broker does not manage files |

**Assessment:** M5.2 is PASS for the defined first-release event contract.
This is structured event correlation, not distributed tracing or complete
engine instrumentation. There is no broker-managed file sink or rotation.

## 3. Startup, readiness and liveness

The Kubernetes profile uses separate TCP socket probes on AMQP 5672:

- startup: the process has bound the AMQP listener;
- readiness: the listener is accepting TCP connections;
- liveness: the listener remains available; a failed liveness probe restarts
  the process.

They deliberately test transport availability, not free queue capacity or
end-to-end application health. Queue-full and resource-admission conditions
remain explicit AMQP backpressure/errors; they must not cause Kubernetes
restart loops. The manifest defines different probe delays/periods/failure
thresholds. The three-version qualification passed with TCP port 5672,
resource requests/limits and process termination in
[Kubernetes run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624).

## 4. Tracing and diagnostics

| Requirement | Status |
|---|---|
| Distributed tracing/context propagation | NOT IMPLEMENTED |
| Sampling-aware tracing | NOT IMPLEMENTED |
| Structured per-connection snapshots | PARTIAL — correlation exists in selected events; no general connection snapshot API |
| Structured per-consumer snapshots | NOT IMPLEMENTED |
| Scheduler/transport snapshots | NOT IMPLEMENTED |
| Host resource pressure | Supplied by the container runtime/orchestrator, not the broker |

## 5. Operational controls

| Requirement | Status |
|---|---|
| Graceful shutdown seam | IMPLEMENTED (`AMQPListener.begin_shutdown()`) |
| SIGTERM/SIGINT installation | IMPLEMENTED (`shutdown_shim.c`, `shutdown.mojo`) |
| Active plaintext TCP peer teardown | TESTED — peer EOF/process exit within three seconds in [interop #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710) |
| Volatile queue drain / unacked preservation | NOT PROVIDED — process exit discards broker state by contract |
| TLS shutdown while blocked in serial read | QUALIFICATION IN PROGRESS |
| Credential-file SIGHUP reload | IMPLEMENTED and regression-tested |
| General configuration reload | NOT IMPLEMENTED |
| TLS certificate hot reload | NOT IMPLEMENTED; restart/redeploy required |
| Log rotation | OPERATOR RESPONSIBILITY |

The TLS serving path now installs an async-signal-safe signal handler that
uses `_exit(0)` while the process is blocked in serial OpenSSL read. This is a
bounded immediate process exit; it is not a graceful TLS `close_notify` or
message drain, and volatile queued/unacked state is discarded. The live
`tls_shutdown_probe.py` result is being qualified in the current interop run.
The Kubernetes termination grace period remains an orchestration ceiling,
not a promise of a TLS close handshake.

## 6. Regression evidence

- Fast CI [run #670](https://github.com/zharia/HyrxMQ/actions/runs/53187279273) compiled the listener and passed the non-zero metrics exporter regression; its later Router test failed on the then-current, subsequently corrected FIFO test count. A full rerun is required before recording an overall fast-CI PASS.
  broker/Router regressions, authentication guard, explicit storage-mode startup (disabled by default),
  credential-file rotation, TCP TLS/mTLS, WSS TLS, metrics and logging,
  ACL/vhost authorization, authentication rate limiting, AMQP frame,
  field-table, stateful-method and end-to-end service fuzz tests; native
  module and Chromium/Firefox/WebKit compatibility all passed.
- Interoperability [run #141](https://github.com/zharia/HyrxMQ/actions/runs/53188027843), TLS blocked-read shutdown probe step: PASS; the workflow's client-suite tail was still running at this update.
  runtime JSON logging, two-connection correlation, secret redaction,
  severity filtering and bounded active plaintext TCP shutdown passed.
- Kubernetes [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624):
  Kubernetes 1.36.8, 1.37.0 and 1.38.0 lifecycle, scans, SBOM, digest and
  termination checks passed.

## 7. Gate artifacts

| Artifact | Location |
|---|---|
| Observability requirements | `docs/OBSERVABILITY.md` |
| Metric export | `src/hyrxmq/status.mojo` |
| Structured logging | `src/hyrxmq/logging.mojo` |
| Metrics tests | `tests/phase10/metrics_export_test.mojo` |
| Logging tests | `tests/phase10/logging_test.mojo` |
| This gate | `docs/engineering/GATE_06_OPERATIONS_OBSERVABILITY.md` |
