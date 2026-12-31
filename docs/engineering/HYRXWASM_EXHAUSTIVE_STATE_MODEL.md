# HyrxWASM Bounded Exhaustive State Model

**Status:** FSM-01 passed; FSM-02 implemented and awaiting CI.  
**FSM-01 evidence:** full-repository CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624).  
**FSM-02 candidate:** commit `0cdb761bb67c566dbf3c074c4a9c10f1f55e428b`; CI run [53037985759](https://github.com/zharia/HyrxMQ/actions/runs/53037985759) is in progress.  
**Implementation:** `src/hyrx_wasm/tests/wasm_smoke.mjs`, sections “Bounded exhaustive delivery-state exploration” and “FSM-02: two-consumer bounded exhaustive exploration”.

## Model boundary

The first model deliberately uses a finite, small state space:

| Dimension | Bound |
|---|---|
| Queues | 1 |
| Queue capacity | 2 messages, counting ready and in-flight |
| Consumers | 1 |
| Consumer prefetch | 1 |
| Operations | Publish, consume/register, next/deliver, ACK, reject, unregister/cancel |
| Trace depth | 0 through 4 operations |
| Enumerated traces | 1 + 6 + 36 + 216 + 1,296 = **1,555** |

Each trace begins from a freshly initialised engine state. The WASM module instance is reused and the engine is shut down/reinitialised between traces. An independent JavaScript reference model is advanced in lockstep with the real WASM-backed engine.

## Invariants checked after every operation

1. **Queue occupancy:** ready depth equals the model's ready-message count; in-flight messages remain part of capacity accounting.
2. **Capacity:** a publish succeeds only when ready plus in-flight occupancy is below two. Rejected publishes leave the state unchanged.
3. **FIFO and identity:** each delivered payload and message ID matches the next message predicted by the reference model.
4. **Delivery count:** first delivery and redelivery counts match the model.
5. **Prefetch:** a second delivery request while one delivery is outstanding returns the prefetch-limit result and does not mutate state.
6. **Empty delivery:** requesting from an empty queue returns the no-message result.
7. **Settlement:** ACK removes the in-flight message and increments acknowledged accounting; reject returns it to the ready tail and increments rejected accounting.
8. **Cancellation:** unregistering a consumer requeues its outstanding delivery, removes the consumer and preserves message accounting.
9. **Accounting:** published, delivered, acknowledged, rejected, queue and consumer statistics match the reference model after each transition.
10. **Invalid settlement:** ACK/reject without an in-flight delivery fails without mutating the model state.

The model also verifies payload bytes, message IDs and delivery counts on every successful delivery.

## Passing evidence

Full-repository CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624) passed all three jobs. The HyrxWASM job passed the native suite, ASan/UBSan, six seeded fuzz campaigns, actual WASM/JS smoke, this 1,555-trace bounded model, maximum topology, exact 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery.

## Explicit limitations

This is bounded exhaustive testing, not a proof of correctness or an unbounded state-space exploration. It does not yet enumerate:

- More than two simultaneously registered consumers or prefetch values above one.
- Multiple queues, exchanges, binding/unbinding, deletion/redeclaration and routing-topology transitions in the same exhaustive state model.
- Identifier wrap/exhaustion, counter saturation or allocation failure at every transition.
- Concurrent operations. ABI 1.x remains single-threaded and per-instance.

Existing seeded fuzz campaigns independently exercise multi-queue routing and dynamic topology; they do not replace the missing exhaustive topology model.

## Next model increments

### FSM-02 — two-consumer delivery and cancellation

**Status: passed in full CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209).**

The implementation enumerates every action trace of depth zero through four over 11 operations: publish; register consumer 1/2; next for consumer 1/2; ACK for consumer 1/2; reject for consumer 1/2; and cancel consumer 1/2. This is 1 + 11 + 121 + 1,331 + 14,641 = **16,105 traces**. The engine is reset between traces; each consumer has prefetch one and the shared queue has capacity two.

The independent reference model checks shared capacity, FIFO delivery, message identity, delivery counts, prefetch, empty delivery, ACK/reject accounting, cancellation redelivery, consumer counts and queue depth after every action. It also attempts cross-consumer settlement using another consumer's delivery tag and requires `INVALID_DELIVERY` without mutation. The implementation is committed in `0cdb761bb67c566dbf3c074c4a9c10f1f55e428b`. Full CI run [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209) passed all four jobs, including the 16,105-trace two-consumer model.

### FSM-03 — bounded topology and routing

**Status: passed in full CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163).** The implementation enumerates 2,801 traces up to depth four over seven operations: declare queue, declare direct exchange, bind, unbind, publish, delete queue and delete exchange. The finite domain has one queue, one exchange, one routing key and capacity two. It checks duplicate/missing declarations, binding ownership, unroutable publish, capacity rejection, deletion cleanup, redeclaration, queue depth and statistics after every operation. This is a one-queue/one-exchange topology model; multi-queue and dynamic topology remain covered by seeded fuzz, not yet by exhaustive topology enumeration.

### FSM-04 — failure transitions

**Status: outstanding.** Introduce deterministic allocation-failure injection at the model boundary, then enumerate rollback and state-preservation outcomes. Keep identifier exhaustion and counter saturation as separate bounded partitions so they cannot be mistaken for ordinary allocation failure.

The state bound for each increment must be measured and reported before increasing trace depth. Do not silently replace exhaustive enumeration with random sampling.


## Browser runtime compatibility — implementation and evidence

A Playwright browser smoke harness now exercises the same ABI 1.2 message path in Chromium, Firefox and WebKit, including WebAssembly availability, BigInt message IDs, payload, delivery count, ACK and final queue/consumer statistics. The browser job passed in workflow run [53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607); that overall run was subsequently cancelled while unrelated repository regression work was still running, so the browser job result is evidence only for that job. A later full CI run is repeating the qualification. Exact browser versions are printed by the harness; they are CI image versions, not a blanket statement about every deployed browser release.


## Latest full CI result

Full-repository CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209) passed all four jobs: broker image, HyrxWASM native/WASM/fuzz/soak, Chromium/Firefox/WebKit browser compatibility, and Build/Router regression. The browser job passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. The HyrxWASM job passed the 1,555-trace FSM-01 model and 16,105-trace FSM-02 model.


## FSM-03 passing evidence

Full-repository CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163) passed all four jobs, including FSM-01 (1,555 traces), FSM-02 (16,105 traces) and FSM-03 (2,801 traces). The same run passed native and sanitizer suites, six seeded fuzz campaigns (300,000 executions), actual WASM/JS smoke, browser compatibility, maximum topology, exact 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery. Fuzz corpus artifact: [18360108348](https://github.com/zharia/HyrxMQ/actions/runs/53038797163/artifacts/18360108348).
