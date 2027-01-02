# GATE_03_AMQP_INTEROPERABILITY.md

**Date:** 2026-09-11
**Commit:** 4ec2a0650807777d61a02b3a0242ccd2cc9b9eb0
**Assessor:** Automated + code review
**RabbitMQ reference:** 4.3.5 (rabbitmq:4-management, Docker)
**pika version:** 1.4.4

**Status reconciliation:** 1 January 2027. The historical assessment below
predates the current multi-client work and must be read with the correction
table in §0. The gate remains PARTIAL PASS; this is not a full AMQP conformance
claim. The currently supported client-feature subset has materially expanded
and is evidenced by [workflow #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475).

## 0. Current client evidence (1 January 2027)

| Client / behaviour | Current evidence | Qualification |
|---|---|---|
| Pika 1.4.4 — QoS enforcement, publish/consume/get/ack, nack/reject requeue, in-flight disconnect redelivery, redelivery flag, 9,000-byte multi-frame body, async consumer push, lifecycle, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/pika_content.py`, `pika_push.py`, `pika_lifecycle.py`, `pika_inflight_disconnect.py` | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475); lifecycle 25/25 assertions. |
| Node `amqplib` — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, in-flight disconnect redelivery, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/node_interop.js`, `node_inflight_disconnect.js` | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). |
| RabbitMQ Java client — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, in-flight disconnect redelivery, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/JavaInterop.java`, `JavaInflightDisconnect.java` | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). |
| Go `amqp091-go` — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, in-flight disconnect redelivery, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/go_interop/main.go`, `go_interop/inflight` | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). |
| Silent-peer heartbeat expiry | `scripts/heartbeat_silent_peer.py` | Live Docker qualification passed in fast CI #652; external-client liveness passed for all four (2s negotiated; 5.5s idle) in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). |
| In-flight unacknowledged disconnect recovery | Pika, Node, Java and Go | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475); each client re-received the same unacked body with `redelivered=true` after connection-only loss (no broker restart). |
| TLS/mTLS client matrix | Pika, Node, Java and Go | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475); all validated the server certificate and presented a trusted required client certificate. |
| Queue-capacity rejection | Pika | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475); ordinary publish reports connection-level RESOURCE_ERROR 506, confirm-mode publish receives basic.nack; no false ack or partial delivery. |
| QoS prefetch enforcement | Node, Java, Go and Pika | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475); one unacknowledged delivery at a time, with the next delivery released after ack. |
| `basic.nack(requeue=true)` and `basic.reject(requeue=true)` | Node, Java, Go and Pika | PASS in [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475); same body redelivered with `redelivered=true` for both methods. |
| Pika lifecycle | `scripts/interop/pika_lifecycle.py` | [run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475): 25/25 assertions. |
| Consumer-cancellation ownership | Pika live stress plus Router engine regression | [stress run #21](https://github.com/zharia/HyrxMQ/actions/runs/53180640445) and [fast CI #652](https://github.com/zharia/HyrxMQ/actions/runs/53180640511): cancelling one consumer requeues only its own in-flight messages; sibling deliveries remain acknowledgeable. |


**Expanded feature receipt — 1 January 2027:** [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628) passed the full multi-client workflow. Transactions and multiple consumers per connection passed for Node, Java, Go and Pika. Pika publisher confirms and mandatory unroutable returns (reply code 312) passed; Pika lifecycle passed 24/24. The same run passed structured stdout logging/redaction/correlation and bounded active-peer plaintext TCP shutdown probes.


**Four-client heartbeat and reconnect receipt — run #54:** [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53149984731) passed 2-second heartbeat negotiation with a 5.5-second idle interval and a subsequent passive AMQP operation for Node, Java, Go and Pika. Node, Java and Go each passed three broker replacements and full fresh-connection client suites after each replacement. Pika lifecycle passed 25/25 assertions. Automatic library-managed recovery is deliberately not inferred from fresh-connection tests.

**Four-client complete transport/recovery receipt — run #127:** [multi-client run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475) passed every workflow step. All four client libraries passed AMQPS/mTLS with server verification and required client certificates, and each independently passed in-flight unacknowledged delivery requeue after a connection-only drop with `redelivered=true`. The same run passed Pika's content/push/lifecycle suites (25/25), all-client heartbeat/transactions/multiple-consumers/QoS/nack/reject checks, queue-capacity fail-closed behaviour, runtime structured log correlation/redaction and bounded plaintext TCP shutdown. Automatic client-library recovery remains NOT PROVEN.


**Mutual TLS client matrix — 1 January 2027:** [run #73](https://github.com/zharia/HyrxMQ/actions/runs/53152524580) passed real client-library AMQPS for Node `amqplib`, RabbitMQ Java, Go `amqp091-go` and Pika. All four validated the broker certificate and presented a trusted client certificate. Node, Java and Go completed their full interop suite over mTLS; Pika completed mTLS publish/confirm/get/ack. Pika lifecycle passed 25/25. The CI identity is ephemeral and does not define production CA or certificate-rotation policy.

The first multi-client workflow run exposed a build-runtime packaging defect:
the Pixi listener task did not copy `vendor/libflare_tls.so` into `build/`.
The listener task was corrected in commit
`aa0f9995e640ac58679965a2e0e6e71f32b262f8`. Corrected
[multi-client run #3](https://github.com/zharia/HyrxMQ/actions/runs/53130865452)
passed Node, Java and Go suites plus Pika's 9/9 content assertions. The Java
suite's summary counter was incorrect (it reported zero after polling all ten
messages); each body was still compared individually. The counter defect was
fixed in commit `041d887`, and a subsequent run includes that fix plus Pika's
asynchronous-push probe.

Feature cells not listed as PASS remain NOT PROVEN for that client. The
actual client-library TLS/mTLS matrix is PASS for all four clients in
[run #73](https://github.com/zharia/HyrxMQ/actions/runs/53152524580), including
server validation and a required client certificate. Remaining gaps include
automatic client-library recovery, unacknowledged in-flight delivery across
connection-only loss, and delivery ordering under concurrent publishers.

---

## Gate verdict: PARTIAL PASS (Level A proven, Level B partial)

---

## 1. Compatibility levels achieved

### Level A — TCP + AMQP handshake: PROVEN

Evidence:
- `benchmarks/perf/results.json` — pika connects, negotiates, publishes, consumes
- `scripts/interop/pika_negotiation.py` — handshake gate steps PASS
- `scripts/interop/pika_content.py` — content frame reassembly verified

Steps verified:
| Step | Status | Evidence |
|------|--------|----------|
| TCP connect | PASS | pika connects to HyrxMQ port |
| AMQP header exchange | PASS | 8-byte protocol header consumed |
| connection.start/start-ok | PASS | PLAIN authentication |
| connection.tune/tune-ok | PASS | frame_max, channel_max negotiated |
| connection.open/open-ok | PASS | vhost opened |
| channel.open | PASS | Channel established |
| exchange.declare | PASS | Direct, fanout, topic, headers exchanges |
| queue.declare | PASS | Queues created with config |
| queue.bind | PASS | Bindings established |

### Level B — Publish/Consume/Ack: PARTIALLY PROVEN

| Operation | Status | Evidence |
|-----------|--------|----------|
| basic.publish | PASS | pika publish → HyrxMQ routes |
| basic.deliver | PASS | Consumer receives delivery |
| basic.get | PASS | Synchronous get works |
| basic.ack | PASS | Acknowledgement works |
| basic.nack/reject | PASS | Rejection requeues |
| Content properties | PASS | Byte-faithful content props preserved |
| Multi-frame body | PASS | 9000-byte body reassembled correctly |
| QoS/prefetch enforcement | PASS | All four clients prove prefetch=1 blocks a second unacknowledged delivery and releases it after ack in run #24 |
| Publisher confirms | PASS — four clients | Pika, Node, Java and Go confirm-mode probes passed; Pika queue-capacity confirm rejection returns basic.nack in run #127 |
| Mandatory publish / basic.return | PASS — four clients | Pika, Node, Java and Go mandatory unroutable publish probes passed with reply code 312 |
| TTL | IMPLEMENTED (engine) | Not tested via pika |
| Dead-letter exchange | IMPLEMENTED (engine) | Not tested via pika |
| Exchange-to-exchange | IMPLEMENTED (engine) | Not tested via pika |

### Level C — Extension interoperability: PARTIALLY PROVEN

Publisher confirms, mandatory returns, QoS enforcement, transactions, multiple
consumers, nack/reject requeue, heartbeat liveness and AMQPS/mTLS are exercised
against the four supported client libraries. The matrix is recorded in
`program-increments/v0.0.5/reports/interop_client_feature_matrix.json`.
Automatic client-library recovery and ordering/idempotence under ambiguous
concurrent-publisher failure remain NOT PROVEN.

### Level D — Operational interoperability: PARTIALLY PROVEN

Fresh-process restart/reconnect, connection-only in-flight redelivery,
queue-capacity rejection, structured logging/correlation and bounded plaintext
TCP shutdown have executable qualification. Slow-consumer/backpressure live
qualification and bounded shutdown while a TLS read is blocked remain separate
operations gates.

---

## 2. Differential testing

### RabbitMQ reference baseline

`scripts/interop/pika_lifecycle.py` runs 18 steps against RabbitMQ 4.3.5:
- connect, authenticate (positive + negative), channel.open, exchange.declare,
  queue.declare, queue.bind, basic.publish, basic.deliver, basic.get,
  basic.ack, basic.reject, basic.nack, prefetch, channel.close, connection.close

**Result: 18/18 PASS** (reference baseline).

### HyrxMQ differential

The benchmark harness (`benchmarks/perf/harness.py`) runs the same pika client against both brokers:
- Same connection parameters
- Same exchange/queue/binding topology
- Same publish→get workload
- Same teardown (abrupt close on both sides)

**Result:** HyrxMQ completes the full workload at 1.43x vs RabbitMQ (gate R).

### Behavior classification

| Observable | HyrxMQ | RabbitMQ | Classification |
|------------|--------|----------|----------------|
| Connection negotiation | Works | Works | AMQP requirement |
| Exchange/queue declare | Works | Works | AMQP requirement |
| Publish routing | Works | Works | AMQP requirement |
| basic.get | Works | Works | AMQP requirement |
| basic.deliver | Works | Works | AMQP requirement |
| basic.ack | Works | Works | AMQP requirement |
| basic.nack/reject | Works | Works | AMQP requirement |
| Connection close | Abrupt (no close-ok) | Graceful | Intentional HyrxMQ difference |
| Channel close | Works in current Pika lifecycle probe | Graceful | PASS for the tested client path |
| Default exchange auto-bind | Implemented | Implemented | AMQP requirement |
| Headers exchange matching | x-match=all/any implemented | Correct matching | RESOLVED (D4/D10) |
| Reject requeue position | Tail | Head | Intentional difference (D9) |

---

## 3. Reproducible receipts

| Receipt | Location | Client | Server | Result |
|---------|----------|--------|--------|--------|
| Benchmark run | `benchmarks/perf/results.json` | pika 1.4.4 | HyrxMQ (4ec2a06) | PASS |
| Negotiation gate | `scripts/interop/pika_negotiation.py` | pika 1.4.4 | HyrxMQ | PASS |
| Content frame gate | `scripts/interop/pika_content.py` | pika 1.4.4 | HyrxMQ | PASS |
| RabbitMQ baseline | `scripts/interop/pika_lifecycle.py` | pika 1.4.4 | RabbitMQ 4.3.5 | 18/18 PASS |
| Multi-client baseline | `.github/workflows/hyrx-client-interop.yml` | Pika, Node, Java, Go | HyrxMQ | [run #10 PASS](https://github.com/zharia/HyrxMQ/actions/runs/53131732794) |
| Restart/reconnect churn | `scripts/interop/restart_reconnect_churn.py` | Pika 1.4.4 | HyrxMQ Docker image | [10 restarts PASS](https://github.com/zharia/HyrxMQ/actions/runs/53130006190) |

---

## 4. Known deviations

1. **Close handshake:** protocol close-ok handling is implemented in the AMQP service; Pika lifecycle exercises the tested channel/connection lifecycle. Do not infer broader close-interleaving conformance from the lifecycle suite alone.
2. **Headers exchange:** `x-match=all` / `x-match=any` matching implemented in `src/hyrx/core/exchange.mojo`; covered by `tests/phase2/exchange_test.mojo` (`test_headers_match_all`, `test_headers_match_any`, `test_headers_no_match`). D4/D10 resolved.
3. **Reject ordering:** Decision 0008 implements near-head priority FIFO requeue; exact-head persistent AMQP recovery and interop regression evidence is pending.
4. **Client-managed automatic recovery:** NOT PROVEN; the reconnect probes explicitly create replacement connections.
5. **Concurrent ordering and ambiguous acknowledgement semantics:** not yet qualified as global guarantees.
6. **TLS lifecycle:** positive mTLS is qualified; certificate expiry/revocation/rotation policy and bounded termination during a blocked TLS read remain release items.

---

## 5. Canonical compatibility document

Updated: `docs/RABBITMQ_COMPATIBILITY.md` — stale "NOT PROVEN" status corrected to reflect actual evidence.

No contradictory status remains in the repository.

---

## 6. Regression check

The **52/0 PASS** figure below is the historical 2026 baseline only; it is not
a fresh 2027 full-suite receipt. Current named acceptance receipts are linked
in §0 (fast CI #652, multi-client run #127, stress run #21). A fresh
`pixi run test` from a clean independent checkout remains part of final
release-candidate evidence.

---

## 7. Gate artifacts

| Artifact | Location |
|----------|----------|
| Compatibility Policy | `docs/COMPATIBILITY_POLICY.md` |
| RabbitMQ Compatibility | `docs/RABBITMQ_COMPATIBILITY.md` (updated) |
| Benchmark Results | `benchmarks/perf/results.json` |
| Interop Scripts | `scripts/interop/` |
| This Gate | `docs/engineering/GATE_03_AMQP_INTEROPERABILITY.md` |


**Current expanded evidence — run #127:** [multi-client run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475) passed the entire workflow: four-client mTLS, heartbeat, QoS, nack/reject requeue, transactions, multiple consumers, publisher confirms/mandatory returns, queue-capacity rejection, in-flight unacked disconnect redelivery, Pika lifecycle 25/25, runtime structured logging/correlation/redaction and bounded plaintext TCP shutdown. Manual broker-replacement reconnect remains qualified separately in run #54. Automatic client-library recovery and concurrent-ordering guarantees remain NOT PROVEN. Certificate expiry/revocation/rotation policy and bounded termination during a blocked TLS read remain release work.

**Current expanded evidence — run #127:** [multi-client run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475) passed every workflow step. All four clients passed mTLS, heartbeat, QoS, nack/reject requeue, transactions, multiple consumers, confirms/mandatory returns, queue-capacity rejection and in-flight unacked disconnect redelivery. Pika lifecycle passed 25/25. Runtime stdout logging, severity filtering, secret redaction and lifecycle, method and selected broker-operation correlation passed with two concurrent sessions. Node, Java and Go each passed three process-replacement reconnect cycles. The bounded failure suite separately passed in [stress run #21](https://github.com/zharia/HyrxMQ/actions/runs/53180640445), with consumer-specific requeue semantics also covered by the Router regression in [fast CI #652](https://github.com/zharia/HyrxMQ/actions/runs/53180640511). Automatic client-library recovery, concurrent-publisher ordering and ambiguous-ack idempotence remain NOT PROVEN. Certificate lifecycle policy, TLS blocked-read shutdown and production capacity remain release work.
# GATE_03_AMQP_INTEROPERABILITY.md

**Date:** 2026-09-11
**Commit:** 4ec2a0650807777d61a02b3a0242ccd2cc9b9eb0
**Assessor:** Automated + code review
**RabbitMQ reference:** 4.3.5 (rabbitmq:4-management, Docker)
**pika version:** 1.4.4

**Status reconciliation:** 1 January 2027. The historical assessment below
predates the current multi-client work and must be read with the correction
table in §0. The gate remains PARTIAL PASS; this is not a full AMQP conformance
claim. The currently supported client-feature subset has materially expanded
and is evidenced by workflow #118.

## 0. Current client evidence (1 January 2027)

| Client / behaviour | Current evidence | Qualification |
|---|---|---|
| Pika 1.4.4 — QoS enforcement, publish/consume/get/ack, nack/reject requeue, in-flight disconnect redelivery, redelivery flag, 9,000-byte multi-frame body, async consumer push, lifecycle, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/pika_content.py`, `pika_push.py`, `pika_lifecycle.py`, `pika_inflight_disconnect.py` | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148); lifecycle 25/25 assertions. |
| Node `amqplib` — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, in-flight disconnect redelivery, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/node_interop.js`, `node_inflight_disconnect.js` | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148). |
| RabbitMQ Java client — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, in-flight disconnect redelivery, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/JavaInterop.java`, `JavaInflightDisconnect.java` | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148). |
| Go `amqp091-go` — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, in-flight disconnect redelivery, confirms, mandatory return, multiple consumers, transactions, heartbeat and mTLS | `scripts/interop/go_interop/main.go`, `go_interop/inflight` | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148). |
| Silent-peer heartbeat expiry | `scripts/heartbeat_silent_peer.py` | Live Docker qualification passed in fast CI #642; external-client liveness passed for all four (2s negotiated; 5.5s idle) in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148). |
| In-flight unacknowledged disconnect recovery | Pika, Node, Java and Go | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148); each client re-received the same unacked body with `redelivered=true` after connection-only loss (no broker restart). |
| TLS/mTLS client matrix | Pika, Node, Java and Go | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148); all validated the server certificate and presented a trusted required client certificate. |
| Queue-capacity rejection | Pika | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148); ordinary publish reports connection-level RESOURCE_ERROR 506, confirm-mode publish receives basic.nack; no false ack or partial delivery. |
| QoS prefetch enforcement | Node, Java, Go and Pika | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148); one unacknowledged delivery at a time, with the next delivery released after ack. |
| `basic.nack(requeue=true)` and `basic.reject(requeue=true)` | Node, Java, Go and Pika | PASS in [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148); same body redelivered with `redelivered=true` for both methods. |
| Pika lifecycle | `scripts/interop/pika_lifecycle.py` | [run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148): 25/25 assertions. |


**Expanded feature receipt — 1 January 2027:** [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628) passed the full multi-client workflow. Transactions and multiple consumers per connection passed for Node, Java, Go and Pika. Pika publisher confirms and mandatory unroutable returns (reply code 312) passed; Pika lifecycle passed 24/24. The same run passed structured stdout logging/redaction/correlation and bounded active-peer plaintext TCP shutdown probes.


**Four-client heartbeat and reconnect receipt — run #54:** [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53149984731) passed 2-second heartbeat negotiation with a 5.5-second idle interval and a subsequent passive AMQP operation for Node, Java, Go and Pika. Node, Java and Go each passed three broker replacements and full fresh-connection client suites after each replacement. Pika lifecycle passed 25/25 assertions. Automatic library-managed recovery is deliberately not inferred from fresh-connection tests.

**Four-client complete transport/recovery receipt — run #118:** [multi-client run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148) passed every workflow step. All four client libraries passed AMQPS/mTLS with server verification and required client certificates, and each independently passed in-flight unacknowledged delivery requeue after a connection-only drop with `redelivered=true`. The same run passed Pika's content/push/lifecycle suites (25/25), all-client heartbeat/transactions/multiple-consumers/QoS/nack/reject checks, queue-capacity fail-closed behaviour, runtime structured log correlation/redaction and bounded plaintext TCP shutdown. Automatic client-library recovery remains NOT PROVEN.


**Mutual TLS client matrix — 1 January 2027:** [run #73](https://github.com/zharia/HyrxMQ/actions/runs/53152524580) passed real client-library AMQPS for Node `amqplib`, RabbitMQ Java, Go `amqp091-go` and Pika. All four validated the broker certificate and presented a trusted client certificate. Node, Java and Go completed their full interop suite over mTLS; Pika completed mTLS publish/confirm/get/ack. Pika lifecycle passed 25/25. The CI identity is ephemeral and does not define production CA or certificate-rotation policy.

The first multi-client workflow run exposed a build-runtime packaging defect:
the Pixi listener task did not copy `vendor/libflare_tls.so` into `build/`.
The listener task was corrected in commit
`aa0f9995e640ac58679965a2e0e6e71f32b262f8`. Corrected
[multi-client run #3](https://github.com/zharia/HyrxMQ/actions/runs/53130865452)
passed Node, Java and Go suites plus Pika's 9/9 content assertions. The Java
suite's summary counter was incorrect (it reported zero after polling all ten
messages); each body was still compared individually. The counter defect was
fixed in commit `041d887`, and a subsequent run includes that fix plus Pika's
asynchronous-push probe.

Feature cells not listed as PASS remain NOT PROVEN for that client. The
actual client-library TLS/mTLS matrix is PASS for all four clients in
[run #73](https://github.com/zharia/HyrxMQ/actions/runs/53152524580), including
server validation and a required client certificate. Remaining gaps include
automatic client-library recovery, unacknowledged in-flight delivery across
connection-only loss, and delivery ordering under concurrent publishers.

---

## Gate verdict: PARTIAL PASS (Level A proven, Level B partial)

---

## 1. Compatibility levels achieved

### Level A — TCP + AMQP handshake: PROVEN

Evidence:
- `benchmarks/perf/results.json` — pika connects, negotiates, publishes, consumes
- `scripts/interop/pika_negotiation.py` — handshake gate steps PASS
- `scripts/interop/pika_content.py` — content frame reassembly verified

Steps verified:
| Step | Status | Evidence |
|------|--------|----------|
| TCP connect | PASS | pika connects to HyrxMQ port |
| AMQP header exchange | PASS | 8-byte protocol header consumed |
| connection.start/start-ok | PASS | PLAIN authentication |
| connection.tune/tune-ok | PASS | frame_max, channel_max negotiated |
| connection.open/open-ok | PASS | vhost opened |
| channel.open | PASS | Channel established |
| exchange.declare | PASS | Direct, fanout, topic, headers exchanges |
| queue.declare | PASS | Queues created with config |
| queue.bind | PASS | Bindings established |

### Level B — Publish/Consume/Ack: PARTIALLY PROVEN

| Operation | Status | Evidence |
|-----------|--------|----------|
| basic.publish | PASS | pika publish → HyrxMQ routes |
| basic.deliver | PASS | Consumer receives delivery |
| basic.get | PASS | Synchronous get works |
| basic.ack | PASS | Acknowledgement works |
| basic.nack/reject | PASS | Rejection requeues |
| Content properties | PASS | Byte-faithful content props preserved |
| Multi-frame body | PASS | 9000-byte body reassembled correctly |
| QoS/prefetch enforcement | PASS | All four clients prove prefetch=1 blocks a second unacknowledged delivery and releases it after ack in run #24 |
| Publisher confirms | PASS — four clients | Pika, Node, Java and Go confirm-mode probes passed; Pika queue-capacity confirm rejection returns basic.nack in run #118 |
| Mandatory publish / basic.return | PASS — four clients | Pika, Node, Java and Go mandatory unroutable publish probes passed with reply code 312 |
| TTL | IMPLEMENTED (engine) | Not tested via pika |
| Dead-letter exchange | IMPLEMENTED (engine) | Not tested via pika |
| Exchange-to-exchange | IMPLEMENTED (engine) | Not tested via pika |

### Level C — Extension interoperability: PARTIALLY PROVEN

Publisher confirms, mandatory returns, QoS enforcement, transactions, multiple
consumers, nack/reject requeue, heartbeat liveness and AMQPS/mTLS are exercised
against the four supported client libraries. The matrix is recorded in
`program-increments/v0.0.5/reports/interop_client_feature_matrix.json`.
Automatic client-library recovery and ordering/idempotence under ambiguous
concurrent-publisher failure remain NOT PROVEN.

### Level D — Operational interoperability: PARTIALLY PROVEN

Fresh-process restart/reconnect, connection-only in-flight redelivery,
queue-capacity rejection, structured logging/correlation and bounded plaintext
TCP shutdown have executable qualification. Slow-consumer/backpressure live
qualification and bounded shutdown while a TLS read is blocked remain separate
operations gates.

---

## 2. Differential testing

### RabbitMQ reference baseline

`scripts/interop/pika_lifecycle.py` runs 18 steps against RabbitMQ 4.3.5:
- connect, authenticate (positive + negative), channel.open, exchange.declare,
  queue.declare, queue.bind, basic.publish, basic.deliver, basic.get,
  basic.ack, basic.reject, basic.nack, prefetch, channel.close, connection.close

**Result: 18/18 PASS** (reference baseline).

### HyrxMQ differential

The benchmark harness (`benchmarks/perf/harness.py`) runs the same pika client against both brokers:
- Same connection parameters
- Same exchange/queue/binding topology
- Same publish→get workload
- Same teardown (abrupt close on both sides)

**Result:** HyrxMQ completes the full workload at 1.43x vs RabbitMQ (gate R).

### Behavior classification

| Observable | HyrxMQ | RabbitMQ | Classification |
|------------|--------|----------|----------------|
| Connection negotiation | Works | Works | AMQP requirement |
| Exchange/queue declare | Works | Works | AMQP requirement |
| Publish routing | Works | Works | AMQP requirement |
| basic.get | Works | Works | AMQP requirement |
| basic.deliver | Works | Works | AMQP requirement |
| basic.ack | Works | Works | AMQP requirement |
| basic.nack/reject | Works | Works | AMQP requirement |
| Connection close | Abrupt (no close-ok) | Graceful | Intentional HyrxMQ difference |
| Channel close | Works in current Pika lifecycle probe | Graceful | PASS for the tested client path |
| Default exchange auto-bind | Implemented | Implemented | AMQP requirement |
| Headers exchange matching | x-match=all/any implemented | Correct matching | RESOLVED (D4/D10) |
| Reject requeue position | Tail | Head | Intentional difference (D9) |

---

## 3. Reproducible receipts

| Receipt | Location | Client | Server | Result |
|---------|----------|--------|--------|--------|
| Benchmark run | `benchmarks/perf/results.json` | pika 1.4.4 | HyrxMQ (4ec2a06) | PASS |
| Negotiation gate | `scripts/interop/pika_negotiation.py` | pika 1.4.4 | HyrxMQ | PASS |
| Content frame gate | `scripts/interop/pika_content.py` | pika 1.4.4 | HyrxMQ | PASS |
| RabbitMQ baseline | `scripts/interop/pika_lifecycle.py` | pika 1.4.4 | RabbitMQ 4.3.5 | 18/18 PASS |
| Multi-client baseline | `.github/workflows/hyrx-client-interop.yml` | Pika, Node, Java, Go | HyrxMQ | [run #10 PASS](https://github.com/zharia/HyrxMQ/actions/runs/53131732794) |
| Restart/reconnect churn | `scripts/interop/restart_reconnect_churn.py` | Pika 1.4.4 | HyrxMQ Docker image | [10 restarts PASS](https://github.com/zharia/HyrxMQ/actions/runs/53130006190) |

---

## 4. Known deviations

1. **Close handshake:** protocol close-ok handling is implemented in the AMQP service; Pika lifecycle exercises the tested channel/connection lifecycle. Do not infer broader close-interleaving conformance from the lifecycle suite alone.
2. **Headers exchange:** `x-match=all` / `x-match=any` matching implemented in `src/hyrx/core/exchange.mojo`; covered by `tests/phase2/exchange_test.mojo` (`test_headers_match_all`, `test_headers_match_any`, `test_headers_no_match`). D4/D10 resolved.
3. **Reject ordering:** Requeues to tail (D9), not head like RabbitMQ.
4. **Client-managed automatic recovery:** NOT PROVEN; the reconnect probes explicitly create replacement connections.
5. **Concurrent ordering and ambiguous acknowledgement semantics:** not yet qualified as global guarantees.
6. **TLS lifecycle:** positive mTLS is qualified; certificate expiry/revocation/rotation policy and bounded termination during a blocked TLS read remain release items.

---

## 5. Canonical compatibility document

Updated: `docs/RABBITMQ_COMPATIBILITY.md` — stale "NOT PROVEN" status corrected to reflect actual evidence.

No contradictory status remains in the repository.

---

## 6. Regression check

- Full test suite: **52/0 PASS**
- Benchmark harness produces consistent results

---

## 7. Gate artifacts

| Artifact | Location |
|----------|----------|
| Compatibility Policy | `docs/COMPATIBILITY_POLICY.md` |
| RabbitMQ Compatibility | `docs/RABBITMQ_COMPATIBILITY.md` (updated) |
| Benchmark Results | `benchmarks/perf/results.json` |
| Interop Scripts | `scripts/interop/` |
| This Gate | `docs/engineering/GATE_03_AMQP_INTEROPERABILITY.md` |


**Current expanded evidence — run #118:** [multi-client run #118](https://github.com/zharia/HyrxMQ/actions/runs/53176155148) passed the entire workflow: four-client mTLS, heartbeat, QoS, nack/reject requeue, transactions, multiple consumers, publisher confirms/mandatory returns, queue-capacity rejection, in-flight unacked disconnect redelivery, Pika lifecycle 25/25, runtime structured logging/correlation/redaction and bounded plaintext TCP shutdown. Manual broker-replacement reconnect remains qualified separately in run #54. Automatic client-library recovery and concurrent-ordering guarantees remain NOT PROVEN. Certificate expiry/revocation/rotation policy and bounded termination during a blocked TLS read remain release work.
