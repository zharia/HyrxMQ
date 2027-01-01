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
| Pika 1.4.4 — QoS enforcement, publish/consume/get/ack, nack/reject requeue, redelivery flag, 9,000-byte multi-frame body, async consumer push, lifecycle, confirms, mandatory return, multiple consumers and transactions | `scripts/interop/pika_content.py`, `pika_push.py`, `pika_lifecycle.py` | PASS in [expanded run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628); lifecycle 24/24 assertions. |
| Node `amqplib` — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, confirms, mandatory return, multiple consumers, transactions | `scripts/interop/node_interop.js` | PASS in [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628). |
| RabbitMQ Java client — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, confirms, mandatory return, multiple consumers, transactions | `scripts/interop/JavaInterop.java` | PASS in [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628); summary counter corrected in `041d887`. |
| Go `amqp091-go` — QoS enforcement, publish/consume/ack, basic.get/get-empty, nack/reject requeue, confirms, mandatory return, multiple consumers, transactions | `scripts/interop/go_interop/main.go` | PASS in [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628). |
| Silent-peer heartbeat expiry | `scripts/heartbeat_silent_peer.py` | Live Docker qualification passed in fast CI #535; external-client idle heartbeat liveness passed for Node, Java, Go and Pika (2s negotiated; 5.5s idle) in [interop run #54](https://github.com/zharia/HyrxMQ/actions/runs/53149984731). |
| Per-client heartbeat liveness | Node, Java, Go and Pika | PASS in [run #53](https://github.com/zharia/HyrxMQ/actions/runs/53148907270): 2s negotiated heartbeat, 5.5s idle, passive RPC succeeds on original connection. |
| Restart / reconnect | `scripts/interop/restart_reconnect_churn.py`, `restart_reconnect_clients.py` | Pika 1.4.4: ten cycles; Node, Java and Go: three manual reconnect cycles each, all PASS in [run #53](https://github.com/zharia/HyrxMQ/actions/runs/53148907270). Automatic client recovery and in-flight unacked disconnect semantics remain NOT PROVEN. |
| QoS prefetch enforcement | Node, Java, Go and Pika | PASS in [extended run #24](https://github.com/zharia/HyrxMQ/actions/runs/53141021246); one unacknowledged delivery at a time, with the next delivery released after ack. |
| `basic.nack(requeue=true)` and `basic.reject(requeue=true)` | Node, Java, Go and Pika | PASS in run #24; same body redelivered with `redelivered=true` for both methods. |
| Pika lifecycle | `scripts/interop/pika_lifecycle.py` | [run #53](https://github.com/zharia/HyrxMQ/actions/runs/53148907270): 25/25 assertions, including 2s heartbeat/5.5s idle, negative authentication, nack/reject, QoS, confirms, mandatory return, multiple consumers, transactions and fresh reconnect. |


**Expanded feature receipt — 1 January 2027:** [run #42](https://github.com/zharia/HyrxMQ/actions/runs/53147456628) passed the full multi-client workflow. Transactions and multiple consumers per connection passed for Node, Java, Go and Pika. Pika publisher confirms and mandatory unroutable returns (reply code 312) passed; Pika lifecycle passed 24/24. The same run passed structured stdout logging/redaction/correlation and bounded active-peer plaintext TCP shutdown probes.


**Four-client heartbeat and reconnect receipt — 1 January 2027:** [run #54](https://github.com/zharia/HyrxMQ/actions/runs/53149984731) passed 2-second heartbeat negotiation with a 5.5-second idle interval and a subsequent passive AMQP operation for Node, Java, Go and Pika. In the same workflow, Node, Java and Go each passed three broker replacements; each cycle proved volatile topology loss (404) and reran the full client's AMQP suite against the replacement process. Pika lifecycle passed 25/25 assertions. Automatic library-managed recovery is deliberately not inferred from these fresh-connection tests.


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


**Current expanded evidence — run #53:** all four clients pass heartbeat liveness at 2s negotiated / 5.5s idle. Node, Java and Go each pass three manual fresh-reconnect cycles after process replacement; Pika lifecycle passes 25/25. See the M6.1/M6.2 receipts and machine-readable matrix for detailed cell status.


**Four-client TLS receipt — run #73:** [workflow #73](https://github.com/zharia/HyrxMQ/actions/runs/53152524580) passed the Node, Java 5.21.0 and Go AMQPS/mTLS suites and Pika required-client-certificate AMQPS (`PIKA_MTLS=PASS`). This closes the positive live mTLS interoperability cells for all four clients. Certificate expiry/revocation policy, rotation/renewal, negative matrix cases and sustained adversarial testing remain PR2 security qualification.
