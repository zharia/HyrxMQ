# HyrxWASM Bounded Exhaustive State Model

**Status:** first bounded delivery-state model implemented and passing.  
**Evidence:** full-repository CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624).  
**Implementation:** `src/hyrx_wasm/tests/wasm_smoke.mjs`, section “Bounded exhaustive delivery-state exploration”.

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

- Two or more simultaneously registered consumers or prefetch values above one.
- Multiple queues, exchanges, binding/unbinding, deletion/redeclaration and routing-topology transitions in the same exhaustive state model.
- Identifier wrap/exhaustion, counter saturation or allocation failure at every transition.
- Concurrent operations. ABI 1.x remains single-threaded and per-instance.

Existing seeded fuzz campaigns independently exercise multi-queue routing and dynamic topology; they do not replace the missing exhaustive topology model.

## Next model increments

### FSM-02 — two-consumer delivery and cancellation

Extend the reference model to two logical consumers, each with prefetch one, while retaining capacity two. Enumerate all reachable states and transitions for publish, register, next, ACK, reject and cancellation. Include cross-consumer ownership attempts and ensure one consumer cannot settle another consumer's delivery.

### FSM-03 — bounded topology and routing

Add two queues, one direct exchange and a small fixed binding-key domain. Enumerate bind, unbind, publish, delete and redeclare transitions. Verify that routing, queue capacity, deletion and consumer cancellation preserve the same accounting and ownership invariants.

### FSM-04 — failure transitions

Introduce deterministic allocation-failure injection at the model boundary, then enumerate rollback and state-preservation outcomes. Keep identifier exhaustion and counter saturation as separate bounded partitions so they cannot be mistaken for ordinary allocation failure.

The state bound for each increment must be measured and reported before increasing trace depth. Do not silently replace exhaustive enumeration with random sampling.
