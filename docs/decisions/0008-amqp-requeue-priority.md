# Decision 0008 — AMQP requeue priority and ordering

**Status:** Accepted for HyrxMQ native Core / AMQP broker  
**Date:** 2027-01-02  
**Decision owner:** Project owner / maintainer  
**Scope:** Native Hyrx Core queue semantics used by HyrxMQ; not the separate HyrxWASM C queue implementation.

## Context

The native queue previously moved rejected/unacknowledged messages from `_unacked` to the ordinary `_inbox`. Because ordinary ready messages were already in the two-stack FIFO, a rejected message was delivered only after the existing backlog. The behaviour was documented as D9 and the phase-2 tests explicitly encoded it.

The new persistent AMQP delivery-recovery harness exposed the practical consequence: after a client NACKed message 2 with `requeue=true`, message 3 was delivered first. This contradicted the broker's AMQP requeue contract and made the durable redelivery sequence surprising.

## Decision

1. Requeued deliveries take priority over messages that were still ready when the requeue occurred.
2. Requeued deliveries are kept in a dedicated FIFO, separate from the normal ready FIFO. The two-stack implementation is `_requeue_inbox` / `_requeue_outbox`.
3. A single NACK/reject requeues the original owned message without copying its payload.
4. A bulk NACK preserves the original delivery-tag order within the requeued batch.
5. Consumer cancellation/disconnect requeues that consumer's outstanding messages in their delivery order, ahead of the normal ready backlog.
6. Delivery count is incremented on the next delivery; the AMQP `redelivered` flag is true for requeued messages.
7. Queue depth, capacity, max-length trimming, TTL, purge and drain/delete accounting include both requeue FIFO stacks.
8. This is near-head priority behaviour, not a claim of byte-for-byte behavioural identity with every RabbitMQ edge case. Requeue operations are FIFO among themselves; the implementation does not attempt to restore each message to its exact original enqueue index after arbitrary out-of-order settlements.

## Alternatives rejected

- **Keep tail requeue:** rejected because it violates the intended AMQP broker behaviour and was the exact defect reproduced by the delivery harness.
- **Prepend every requeue directly to the normal outbox:** rejected because repeated requeue operations and bulk NACK can reverse the relative order of requeued messages.
- **Sort by storage ordinal/timestamp:** rejected for this increment because it requires an additional persistent ordering contract and is not necessary for near-head FIFO requeue semantics.

## Consequences

- The queue state now contains a normal ready FIFO and a priority requeue FIFO.
- Total ready depth and all bounded-resource accounting must include both.
- Existing tests and documentation that asserted tail requeue are obsolete and must be updated.
- Existing HyrxWASM C queue semantics are separate and are not silently changed by this decision. HyrxWASM must not be described as sharing this native queue implementation; any later requeue-semantics change there requires its own compatibility tests and decision.
- Performance qualification must include the new queue path because it changes the dequeue hot path.

## Verification

Required exact-head evidence:

- [ ] Core single-NACK requeue precedes normal ready backlog.
- [ ] Core bulk-NACK preserves delivery order and precedes backlog.
- [ ] Consumer disconnect requeues owned messages in delivery order.
- [ ] Delivery count / redelivered flag increments correctly.
- [ ] Persistent `file` and `rust-wal` AMQP harness passes publish, ACK, NACK/requeue, restart recovery, order and duplicate checks.
- [ ] Queue depth/capacity/TTL/purge/drain tests pass with requeue entries.
- [ ] Fast CI and full qualification pass on the exact source revision.
- [ ] Current-source performance profile passes the existing thresholds.

The initial harness run failed on the old implementation and demonstrated the ordering defect. The corrective implementation and regression tests are committed; this decision remains under verification until all listed exact-head checks pass.
