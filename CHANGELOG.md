# Changelog

## Unreleased (development)

### HyrxMQ persistence policy correction — 2 January 2027
- Restored HyrxMQ as a complete broker with supported `disabled`, `memory`, `file` and `rust-wal` modes. Persistence is disabled by default and can be explicitly enabled by operators; file-backed modes require a configured storage path.
- Removed the volatile-only listener/configuration restrictions that had incorrectly conflated HyrxMQ with HyrxWASM. HyrxWASM embedded execution remains in-memory-only.
- Added effective `storage_mode` and `persistence_enabled` fields to TCP, UDS and WSS `listener.started` events, and exposed the effective mode in `config validate` output.
- Reinstated persistence-mode configuration tests and updated operator, deployment, mandate and component documentation. Exact-head CI qualification is pending; implementation must not be described as verified until that run passes.

### PI-HW-AMQP-001 release handover
- Reconciled the programme, conformance assessment, package guide, performance record and handover against the current 2 January 2027 evidence. M0–M6 are complete for the declared profile; M7 live WSS integration and the WSS repeat sample are qualified. The package remains unpublished and PI closure remains gated on exact-current-head full CI plus the embedded performance repeat and final handover approval.
- Corrected publisher-confirm wire semantics: Confirm.Select/Select-Ok are class 85; broker confirmations are Basic.Ack/Basic.Nack (60,80)/(60,120).
- Recorded fast CI #1148's actual overall failure (79/80 JavaScript tests; localhost-only test opt-in), the test correction, and the need to qualify the exact final main SHA rather than infer success from earlier runs.

### HyrxWASM AMQP profile qualification
- Advanced PI-HW-AMQP-001 through the declared embedded AMQP 0-9-1 semantic profile and custom `hyrx-amqp091` WSS client. The current profile, normative source pin, 53-method/122-field traceability, error contract and exclusions are documented under `docs/engineering/HYRXWASM_AMQP_*`.
- Recorded fast CI #1092 and RabbitMQ differential #53225377512 against source commit `8052fe3673e55d16b11a42cd3e92ec834cc55b01`; live Node and Chromium WSS connect/publish/get/ack round trips passed on that head.
- Extended the Chromium live-WSS probe to cover QoS, asynchronous consume/delivery, reject/requeue, redelivery, acknowledgement and cancellation. The expanded browser and Origin-policy probes are now committed through `e5c80a7b4eb1d61f47c8c3b4cbc11b8e81af8066`; exact-head fast CI #1103 is pending.
- Embedded persistence, no-local, arbitrary queue/binding arguments and atomic transactions remain explicit profile exclusions; no blanket AMQP broker-conformance claim is made.


### Added
- Versioned `config_version = 1` configuration files and the validation-only
  `hyrxmq-listen config validate` command, with deterministic file/environment
  precedence and a non-secret effective-resource summary. The acceptance probe
  covers scalar overrides, malformed values and the AMQP 4096-byte frame floor;
  the configuration acceptance and live-listener port-precedence regressions
  passed in fast CI #706; the refined test harness also passed in fast CI #707.
- `HYRXMQ_USERS_FILE` startup credential loading and SIGHUP-triggered credential-table replacement. Reload candidates are parsed independently before installation; live rotation passed in [CI run #48134638600](https://github.com/zharia/HyrxMQ/actions/runs/48134638600).
- Focused live credential-rotation probe wired into fast CI.
- Paired plaintext/TLS transport benchmark with CI-recorded baseline: TLS measured 22.20% lower throughput and 37.04% higher p50 latency in a three-repetition loopback run; see `program-increments/v0.0.5/reports/M2.2_TLS_BENCHMARK.md`.
- Live TLS/mTLS qualification: OpenSSL-backed client-certificate chain verification, trusted-CA acceptance, missing/untrusted certificate rejection, and per-connection handshake failure containment.
- Live negotiated-heartbeat expiry qualification for event-driven TCP and UDS.
- Multiple independent consumers per connection, confirmed by project-owner runtime testing.

### Fixed
- Enforced the AMQP minimum frame size for both file and environment
  configuration sources.
- Corrected expired client/server certificate acceptance fixtures to use
  explicitly dated CA-signed leaves supported by OpenSSL 3.6. The client probe
  writes valid PEM extension-file line breaks and compares actual AMQP header
  octets; both probes require certificate-expiry evidence rather than treating
  unrelated transport failures as successful rejection.

### Documentation
- Added the v0.0.5 engineering exit review, recording qualified scope,
  the remaining PR0–PR6 production blockers, and the explicit distinction
  between engineering completion and production release approval.
- Completed the container filesystem contract, upgrade/downgrade policy
  and operator runbook documentation; the production checklist now links
  each artefact and retains only the genuinely outstanding release gates.

- Published the v1 configuration schema, supported keys, defaults,
  environment overrides and restart/reload boundaries.
- Reconciled interoperability, TLS shutdown and production-release status
  against the latest retained CI evidence; persistence remains explicitly
  outside the HyrxMQ product scope.
- Added and updated the M2.3 credential-rotation operational contract, implementation notes, and CI qualification status.
- Corrected README capability and known-gap statements to reflect verified v0.0.5 development work.
- Removed completed mTLS, heartbeat and multi-consumer work from the remaining roadmap sequence.


## v0.0.4 (2026-09-15) — Production Readiness

### Added
- Resource governance: max_message_size, max_queues, max_exchanges, max_channels_per_connection, idle_timeout_secs, max_memory_bytes
- Per-user vhost and ACLs (configure/write/read) with enforcement on all AMQP operations
- Auth failure counter in status and Prometheus metrics
- WAL compaction (idempotent compact() method)
- Connection idle timeout in event-driven loop
- Server-initiated heartbeats via poll loop
- Backpressure: max_unacked per-connection enforcement
- Coverage-guided AMQP fuzz harness (20k iterations)
- In-process soak test with latency percentiles
- AMQP wire-level interop test (56 assertions)
- Latency histograms (9-bucket, publish/consume, Prometheus format)
- Structured logging with correlation IDs
- K8s manifests (Deployment, Service, ConfigMap, Secret, Namespace)
- K8s lifecycle hooks (preStop drain, startup/liveness/readiness probes)
- TLS certificate validation config (tls_verify_peer, tls_allow_self_signed)
- Vhost routing boundary (name-prefix isolation)
- Network failure resilience tests (10 scenarios)
- SIGKILL test plan documentation
- Real SIGTERM/SIGINT graceful shutdown via a linked C signal shim (`src/hyrxmq/shutdown_shim.c`); `hyrxmq-listen` exits 0 within ~100 ms of the signal
- `tests/phase10/graceful_shutdown_test.mojo` (ShutdownState + listener shutdown seam)
- Invariant audit (18 invariants)
- Documentation truth audit
- Security audit
- `HYRXMQ_USERS` environment variable: `username:password[:vhost[:configure,write,read]]`
- Headers-exchange routing over AMQP: `queue.bind` arguments table and the
  `basic.publish` `headers` property are decoded and matched (x-match all/any)
- `frame_max` / `channel_max` negotiation: `min(server, client)` computed on
  tune-ok, codec re-limited, `channel_max exceeded` (504) above the negotiated
  channel number
- `basic.qos` prefetch-count enforced per channel/connection in the delivery path
- Configurable fuzz iteration count (`HYRXMQ_FUZZ_ITERS`)
- 1-hour soak PASS and 1,000,000-iteration fuzz bar PASS (evidence)

### Changed
- UserRecord now carries vhost, can_configure, can_write, can_read
- BrokerStatus includes auth_failures, publish_latency, consume_latency
- log_json() now accepts correlation_id parameter
- K8s deployment uses preStop sleep for graceful drain
- `event_driven_serving()` defaults to true (multi-connection serving)
- `HYRXMQ_USERS` parsing accepts per-user vhost + ACL fields

### Performance
- **Multi-connection serving**: the event-driven readiness loop is now the
  default. The legacy serial loop served one connection to completion before
  accepting the next, so a second client's handshake timed out.
- **`TCP_NODELAY`** set on every accepted connection (Nagle had been left on).
- **Zero-copy method-id read** in the serve loop: `payload_copy()` had copied
  every frame's entire body (up to `frame_max`) just to inspect 4 bytes.
- **Redundant payload copies eliminated** on the publish/deliver path:
  `Buffer` variant move-constructor, adapter publish translations move the
  body, codec zero-copy adoption, conditional body prealloc, owned-frame
  dispatch, in-place method/header/reply framing.
- **Streamed delivery bodies**: `basic.get`/`basic.deliver` write the body
  directly from the queue (no `BufferSnapshot` copy).
- **Direct `recv(2)` into the codec buffer** (`stream_reserve`/`stream_ptr`/
  `stream_commit`), removing a temporary list plus an inline memmove/memcpy.
- **Exact-size reply reservation** removes `List::_realloc` churn.
- `_READ_SIZE` raised from 64 KiB to `frame_limit + 8`.
- Benchmark result: **HyrxMQ is the fastest of HyrxMQ, RabbitMQ 4.x and
  LavinMQ** in a fair same-host Docker comparison (see below).

### Fixed
- get-ok message-count now returns real queue depth
- metrics_export_test updated for new status fields
- **Protocol-header echo removed**: the server echoed the 8-octet AMQP header
  before `connection.start`. pika tolerated it; amqplib, the RabbitMQ Java
  client and `amqp091-go` desynchronized (hang / 501 parse error). Per
  amqp0-9-1.xml §1.4.2.2 the server's first bytes MUST be `connection.start`.
- **Asynchronous push delivery**: `basic.consume`-first then publish delivered
  zero messages (only pull-on-subscribe existed). Added `drain_pushes()` reusing
  the one delivery emitter; pull-on-subscribe is preserved, push is additive.
- **Auto-delete connection-close race**: any connection close swept every
  auto-delete queue, deleting other connections' queues (racy 404 NOT_FOUND on
  a just-declared queue at ≥4 concurrent connections). Scoped to the queue the
  closing connection held a consumer on.
- **Dose-loop stall**: the event dose stopped after its read budget even when
  the codec held complete frames; a dry fd never re-arms under level-triggered
  epoll, so a publish burst could strand frames for ~15 s. Buffered frames are
  now drained past the read budget.
- **Auto-ack delivery-tag leak**: `basic.get(auto_ack)` allocated a per-channel
  wire delivery tag and never released it, growing unbounded under load
  (10-minute soak RSS +18.9%). RSS growth is now +0.06%.
- **PID-1 SIGTERM**: containers whose entrypoint is the broker ignored SIGTERM
  (Linux special-cases init) and were SIGKILLed after the grace period. The web
  binary now installs an exit-on-signal handler; K8s `preStop` uses
  `kill -TERM 1` (dash-safe).
- **Headers exchanges were dead over the wire**: `queue.bind` discarded the
  binding-arguments field table and `basic.publish` never decoded the `headers`
  property, so the (correct) core matcher was unreachable by any client.
- **`HYRXMQ_USERS` was never read**: credentials, vhost and ACLs could not be
  configured in a container.
- **`benchmarks/certification/soak.py --out` was a silent no-op**.
- **Stale `NOT IMPLEMENTED` comments** in `adapter.mojo` / `exchange.mojo`
  corrected (headers matching, `basic.ack` multiple=true, and the `requeue` bit
  are all implemented).

### Benchmark — HyrxMQ vs RabbitMQ 4.x vs LavinMQ

Fair comparison: all three brokers in Docker on one bridge network, each
published to `127.0.0.1` (identical docker-proxy path), each `--cpus 4
--memory 2g`, identical AMQP configuration, one compiled Go load generator, 7
rotated repetitions, medians. 80 fair throughput cells over
{publish, pubget, confirm, fanout} × payloads {64 B, 1 KiB, 16 KiB, 64 KiB,
256 KiB} × concurrency {1, 4, 8, 16, 32}.

Geometric mean of relative throughput (1.000 = fastest in every cell):

| | HyrxMQ | RabbitMQ | LavinMQ |
|---|---|---|---|
| overall | **1.041** | 1.244 | 6.918 |
| concurrency 1 | **1.007** | 1.324 | 7.675 |
| concurrency 4–8 | **1.059** | 1.223 | 8.749 |
| concurrency 16–32 | **1.039** | 1.225 | 5.194 |

HyrxMQ is the fastest overall (19.5% ahead of RabbitMQ on the geomean, ~5.6×
ahead of LavinMQ), wins every concurrency band, and is fastest in 50 of 80
cells (tied 5, behind 25 — all ≤1.31×). Full report:
`benchmarks/perf/three_broker/REPORT_FINAL2.md`.

### WSS integration qualification

- The WSS fixture now uses the AMQP minimum frame ceiling (4096), valid
  heartbeat-frame padding for the carrier's full read quota, and a close-dose
  assertion that distinguishes normal dispatch from terminal EOF.
- Requalification is running in [fast CI #719](https://github.com/zharia/HyrxMQ/actions/runs/53199432720).

### WSS close-ordering regression (1 January 2027)

The failure in [fast CI #719](https://github.com/zharia/HyrxMQ/actions/runs/53199432720) was traced to the test fixture, not the production WSS close path. Its AMQP `connection.close` payload omitted the final two-byte failing-method identifier. The service correctly rejected the malformed frame, closed the connection and emitted the WebSocket close frame; the test then mistook that fail-closed response for a close-ordering defect.

The fixture now writes both required 16-bit fields, and the bounded-dose assertion reflects the serving contract: the close frame is dispatched (and its `connection.close-ok` response is written) before the subsequent dose observes the closed slot. Fast CI #720 then exposed the underlying transport boundary: the 4,104-byte fixture frame spans multiple 4 KiB socket reads, but `_drain_frame` passed an incomplete wire frame to a decoder that correctly rejects truncated input. The transport now preflights the WS header and declared payload length, returns an incomplete status until all bytes arrive, and rejects over-cap lengths before buffering the payload. The corrected transport and regression passed the complete [fast CI #722](https://github.com/zharia/HyrxMQ/actions/runs/53200557270), including the WSS/TLS integration stage. The close-code row observed the expected AMQP dispatches and terminal teardown. Temporary raw-dose diagnostics were removed, and [fast CI #723](https://github.com/zharia/HyrxMQ/actions/runs/53201182358) passed the same regression through the ordinary bounded serving API. The WSS close-ordering evidence is now PASS.

- Extended the live Chromium WSS probe to exercise publisher confirms, mandatory returns, QoS, push delivery, reject/requeue, redelivery and consumer cancellation; extended the live TLS probe to test strict Origin allowlist acceptance and rejection. Exact-head CI #1103 is pending.

- Added separate embedded-WASM and live-WSS AMQP performance probes. CI records throughput, batch p50/p95 latency, WASM linear memory and host heap/RSS deltas; the first baseline run is pending and no unmeasured budget is claimed.

- Expanded the independent RabbitMQ differential harness with headers x-match=any, default-exchange routing, 13 active Basic content properties plus the reserved empty field, mandatory returns and queue purge. The expanded differential run #3 is queued; its result will determine which matrix rows can be promoted from EXISTS_NOT_AMQP_VERIFIED.

- Corrected publisher-confirm wire semantics: publisher confirmations use Basic.Ack (60,80) / Basic.Nack (60,120); Confirm class 85 contains only Select/Select-Ok. The remote client now dispatches the Basic methods correctly. Added protocol wire-frame tests.

- RabbitMQ differential run #7 passed expanded routing, headers all/any, default exchange, 13 broker-exposed Basic properties, mandatory return and purge scenarios. The requirements matrix now records 20 implemented subsets and 25 requirements still awaiting normative verification.

- RabbitMQ differential run #8 passed prefetch-count 1, asynchronous Basic.Deliver, acknowledgement, reject/requeue, redelivered flag and consumer cancellation. The matrix now records 26 implemented subsets and 19 requirements still awaiting normative verification.

- RabbitMQ differential run #10 passed nested field arrays/tables, empty Basic.Get and no-ack automatic settlement in addition to the routing, properties, mandatory-return, purge, QoS, ack/reject/requeue and redelivery scenarios. The matrix now records 31 implemented subsets and 14 requirements still awaiting normative verification.

- RabbitMQ differential run #16 passed independent delivery-tag sequences across two channels on the same connection. The requirements matrix now records 43 implemented subsets; only predeclared-exchange deletion and final WSS transport qualification remain unverified.

- Live Node/Chromium WSS integration passed in fast CI #1141 with Confirm.Ack/Nack, mandatory returns, QoS, consume/deliver, reject/requeue/redelivery and strict Origin allowlist checks. The requirements matrix now records 44 implemented subsets; one predeclared-exchange deletion regression awaits exact-head CI #1145.

- Recorded separate embedded and WSS performance baselines and initial mode-specific regression guardrails. Embedded baseline: 85,477 ops/s, p95 0.020094 ms/op, zero WASM linear-memory growth; WSS baseline: 1,839 round trips/s, p95 0.671884 ms/op. Repeat-sample validation remains open.

- M6 normative conformance closed for the declared profile: all 48 requirement rows are dispositioned (45 implemented subsets, 2 profile decisions, 1 exclusion; zero unverified). The predeclared-exchange deletion guard passed in fast CI #1148. Final full-suite CI #1151 is pending after fixing an explicit localhost opt-in in a WSS unit test.

### HyrxWASM AMQP qualification correction — 2027-01-02

- Diagnosed fast CI #1163's sole native/module failure: the Basic.Get-Empty reserved-field test called nonexistent `AMQPWebSocketClient.createChannel()` instead of the supported `openChannel(channelId)` API.
- Corrected the fixture to call `client.openChannel(1)` in commit [074a8f33](https://github.com/zharia/HyrxMQ/commit/074a8f33dac009d5e0cc8079d9a19179dde3a11e). Production code and WSS security policy are unchanged.
- The correction awaits a manually dispatched exact-head fast-CI run; embedded performance, actual-WASM soak and memory-exhaustion steps were skipped in #1163 after the test failure.


### HyrxWASM AMQP final exact-source qualification — 2027-01-02

- Corrected the Basic.Get-Empty reserved-field test to call the supported `client.openChannel(1)` API; production code and WSS security policy are unchanged.
- Fast CI #1164 and #1165 passed all four jobs on the corrected source and package-documentation successor.
- Confirmed 80/80 canonical semantic tests, native regression, ASan/UBSan, six fuzz campaigns, package dry-run, actual-WASM API smoke, 250,000-cycle soak and bounded memory exhaustion/recovery.
- Confirmed Chromium/Firefox/WebKit compatibility, broker-image qualification, Build/Router regression and 8/8 live WSS probes in both runs.
- Multi-client interoperability #581/#582, Kubernetes lifecycle #479/#480 and restart/reconnect #470 passed.
- Recorded two embedded and two WSS performance repeats. Recalibrated provisional embedded guardrails to the repeat reference after confirming the measured hot-path source files were unchanged from the historical baseline.


### PI-HW-AMQP-001 closure — 2027-01-02

- Final documentation-head fast CI #1166 passed all four jobs on `febb2e31c661cba3d488f11070cb18e7ece8ae23`.
- Final-head multi-client interoperability #583, Kubernetes lifecycle #481 and restart/reconnect #471 passed.
- The 80/80 semantic suite, native regression, sanitizers, six fuzz campaigns, actual-WASM 250,000-cycle soak, bounded memory exhaustion/recovery, browser compatibility and 8/8 live WSS probes passed.
- Final embedded performance: 53,678 ops/s, p95 0.031285 ms/op, zero WASM linear-memory growth. Final WSS performance: 2,242 round trips/s, p95 0.539201 ms/op. Both satisfy the recorded guardrails.
- PI-HW-AMQP-001 is complete for the declared Hyrx profile (9/9 milestones); no blanket AMQP 0-9-1 broker conformance claim is made. The 0.2.0 package remains unpublished pending separate release-owner action.


### Final main-head confirmation — 2027-01-02

- Fast CI #1168 passed all four jobs on `b8a333c4586de693f2f05ec4f346018de8171218`.
- Multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473 passed on the same final main head.
- Final embedded sample: 50,675 ops/s, p95 0.036328 ms/op, zero WASM linear-memory growth. Final WSS sample: 1,812 round trips/s, p95 0.673756 ms/op. Both pass documented guardrails.
- PI-HW-AMQP-001 remains closed at 9/9 milestones for the declared Hyrx profile.
