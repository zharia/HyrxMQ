# GATE_03_AMQP_INTEROPERABILITY.md

**Date:** 2026-09-11
**Commit:** 4ec2a0650807777d61a02b3a0242ccd2cc9b9eb0
**Assessor:** Automated + code review
**RabbitMQ reference:** 4.3.5 (rabbitmq:4-management, Docker)
**pika version:** 1.4.4

**Status reconciliation:** 1 January 2027. The historical assessment below
predates the current multi-client work and must be read with the correction
table in §0. The gate remains PARTIAL PASS; this is not a full AMQP conformance
claim.

## 0. Current client evidence (1 January 2027)

| Client / behaviour | Current evidence | Qualification |
|---|---|---|
| Pika 1.4.4 — QoS method, content publish, consume, get, ack, empty-get, 9,000-byte multi-frame body and async consumer push | `scripts/interop/pika_content.py`, `pika_push.py` | PASS in [M6.1 run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794); repeat-restart churn also passed ten cycles in [M6.2 run #1](https://github.com/zharia/HyrxMQ/actions/runs/53130006190). |
| Node `amqplib` — QoS method, publish/consume/ack, basic.get/get-empty, confirms, mandatory return | `scripts/interop/node_interop.js` | PASS in [run #10](https://github.com/zharia/HyrxMQ/actions/runs/53131732794). |
| RabbitMQ Java client — QoS method, publish/consume/ack, basic.get/get-empty, confirms, mandatory return | `scripts/interop/JavaInterop.java` | PASS in run #10; summary counter corrected in `041d887`. |
| Go `amqp091-go` — QoS method, publish/consume/ack, basic.get/get-empty, confirms, mandatory return | `scripts/interop/go_interop/main.go` | PASS in run #10. |
| Silent-peer heartbeat expiry | `scripts/heartbeat_silent_peer.py` | Live Docker qualification passed in fast CI #513/#514. |
| Restart / reconnect | `scripts/interop/restart_reconnect_churn.py` | Pika 1.4.4: ten broker restarts, volatile topology reset and reconnect all PASS; other clients not yet covered. |
| `basic.nack(requeue=true)` and redelivery flag | Node `amqplib`, RabbitMQ Java client, Go `amqp091-go`, and Pika lifecycle | PASS in [multi-client run #15](https://github.com/zharia/HyrxMQ/actions/runs/53140405339); each client re-read the same body with `redelivered=true`. `basic.reject` is being qualified separately. |
| Pika lifecycle | `scripts/interop/pika_lifecycle.py` | [run #11](https://github.com/zharia/HyrxMQ/actions/runs/53140220248): 18/18 assertions, including negative authentication, nack/requeue, redelivery flag and fresh reconnect. |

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

Feature cells not listed as PASS remain NOT PROVEN for that client. In
particular, the current scripts do not yet provide uniform per-client coverage
for TLS, transactions, nack/requeue, multiple consumers, QoS, heartbeat and
automatic recovery policy.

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
| QoS/prefetch method | PASS (method acceptance) | All four clients accept prefetch=10; enforcement with multiple unacknowledged deliveries remains NOT TESTED |
| Publisher confirms | SUPPORTED; PARTIAL CLIENT COVERAGE | Node, Java and Go suites; Pika not yet covered in the external-client matrix |
| Mandatory publish / basic.return | SUPPORTED; PARTIAL CLIENT COVERAGE | Node, Java and Go suites; Pika not yet covered in the external-client matrix |
| TTL | IMPLEMENTED (engine) | Not tested via pika |
| Dead-letter exchange | IMPLEMENTED (engine) | Not tested via pika |
| Exchange-to-exchange | IMPLEMENTED (engine) | Not tested via pika |

### Level C — Extension interoperability: NOT TESTED

### Level D — Operational interoperability: NOT TESTED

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
| Channel close | Not implemented | Graceful | NOT IMPLEMENTED |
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

1. **Connection close:** HyrxMQ does not send `connection.close-ok` / `channel.close-ok`. Abrupt close on benchmark side to maintain symmetry.
2. **Headers exchange:** `x-match=all` / `x-match=any` matching implemented in `src/hyrx/core/exchange.mojo`; covered by `tests/phase2/exchange_test.mojo` (`test_headers_match_all`, `test_headers_match_any`, `test_headers_no_match`). D4/D10 resolved.
3. **Reject ordering:** Requeues to tail (D9), not head like RabbitMQ.
4. **No channel.close:** Channel lifecycle not fully implemented.
5. **Client matrix incomplete:** publisher confirms and mandatory return are implemented and exercised by Node, Java and Go probes; Pika coverage and uniform feature-by-client results remain open.
6. **Feature gaps remain:** TLS per-client interoperability, transactions, heartbeat negotiation and failure/reconnect semantics are not yet uniformly qualified.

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
