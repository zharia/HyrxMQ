---
layout: page
title: Messaging and routing semantics
description: The message model, exchange matching, destination selection, queue transitions and consumer delivery contract implemented by Hyrx Core.
eyebrow: HYRX CORE / MESSAGE SEMANTICS
permalink: /routing-delivery/
---

Hyrx Core treats messaging as a sequence of explicit semantic operations—not as a side effect of a wire protocol. A publication is represented as a canonical message, matched against exchange topology, resolved to a set of destinations, and transferred through queue and delivery state.

This page describes the **implemented Core behaviour**. It distinguishes that behaviour from broader AMQP features, aspirational design goals, and properties that are currently represented only in the Lean reference model.

## The message path

<div class="semantics-pipeline" role="img" aria-label="Producer creates a message; the router evaluates exchange bindings; matching destinations are deduplicated; messages are enqueued; eligible consumers receive delivery tokens; consumers acknowledge or reject deliveries.">
  <div><span>01 · PUBLISH</span><strong>Message</strong><small>Identity · routing key · headers · payload</small></div>
  <i aria-hidden="true">→</i>
  <div><span>02 · MATCH</span><strong>Exchange</strong><small>Type-specific binding evaluation</small></div>
  <i aria-hidden="true">→</i>
  <div><span>03 · RESOLVE</span><strong>Destinations</strong><small>Unique queue set</small></div>
  <i aria-hidden="true">→</i>
  <div><span>04 · ENQUEUE</span><strong>Queue</strong><small>Capacity · FIFO · ownership</small></div>
  <i aria-hidden="true">→</i>
  <div><span>05 · DELIVER</span><strong>Consumer</strong><small>Prefetch · delivery tag · resolution</small></div>
</div>

The router owns the transition between publication and queue admission. The queue owns messages after successful enqueue. A consumer receives a delivery token, while the message itself remains under queue ownership until the delivery is resolved.

## Canonical message and delivery identity

A Core message comprises two distinct parts:

- **Envelope:** an opaque message identifier, routing key, and string-valued headers.
- **Payload:** the message body, held in an owned buffer.

The message identifier identifies the published message. A **delivery tag** identifies one particular attempt to deliver that message from a queue. These identities are not interchangeable: one message may be routed to several queues and may be delivered more than once, with a distinct queue delivery lifecycle.

<div class="semantics-identity">
  <div><span>MESSAGE ID</span><strong>Published message</strong><small>Stable identity carried by routed copies</small></div>
  <b aria-hidden="true">≠</b>
  <div><span>DELIVERY TAG</span><strong>Queue delivery claim</strong><small>Identifies an outstanding delivery to resolve</small></div>
</div>

Routing preserves the message identifier, routing key, headers, and payload for each destination. The single-destination path can transfer the message into its queue without a payload copy. Multi-destination routing creates independent per-destination message ownership and copies payload data as required by the current implementation; it is not a zero-copy fan-out path.

## Exchange matching semantics

An exchange evaluates its bindings using the exchange's configured type. The current Core implements four matching modes:

<div class="semantics-exchange-grid">
  <article>
    <span>DIRECT</span><strong>Exact routing-key match</strong>
    <p>The publication routing key must equal the binding routing key.</p>
    <code>orders.created = orders.created</code>
  </article>
  <article>
    <span>TOPIC</span><strong>Dot-separated word patterns</strong>
    <p><code>*</code> matches exactly one word. <code>#</code> matches zero or more words.</p>
    <code>orders.*.created</code>
    <code>orders.#</code>
  </article>
  <article>
    <span>FANOUT</span><strong>Every bound destination</strong>
    <p>The routing key does not filter bindings. Every destination bound to the exchange is selected.</p>
    <code>all bindings → destinations</code>
  </article>
  <article>
    <span>HEADERS</span><strong>Header argument matching</strong>
    <p><code>x-match=all</code> is the default and requires every declared pair to match. <code>x-match=any</code> requires at least one. A missing message header does not match.</p>
    <code>region=za · tier=gold</code>
  </article>
</div>

Topic matching is performed on dot-separated routing-key words. For example:

| Binding pattern | Routing key | Result | Reason |
|---|---|---|---|
| orders.*.created | orders.v1.created | Match | * matches one word |
| orders.# | orders.created.v1 | Match | # matches multiple words |
| orders.# | orders | Match | # may match zero words |
| orders.* | orders.created.v1 | No match | One word remains unmatched |

### Bindings and destination selection

A binding connects an exchange to a queue and supplies the matching key or arguments. Hyrx also implements exchange-to-exchange bindings: a matching publication can be forwarded from one exchange into another exchange, where the destination exchange applies its own matching rules.

The routing result is a **destination set**, not a list of matching bindings. If two or more bindings on the same exchange select the same queue, that queue receives one routed copy for that publication—not one copy per matching binding. Duplicate binding declarations are also ignored.

The router applies an additional destination deduplication guard while expanding the route. This is important for exchange graphs: the semantic target is the set of selected queues, not the number of paths by which a queue happened to be reached.

## Queue and delivery state

A queue separates messages that are ready to be delivered from messages that have been claimed by consumers but remain unacknowledged.

<div class="semantics-state-flow">
  <div class="semantics-state"><span>READY</span><strong>Pending message</strong><small>Owned by the queue</small></div>
  <i aria-hidden="true">→</i>
  <div class="semantics-state semantics-state-active"><span>DELIVERED</span><strong>Unacknowledged</strong><small>Recorded under a delivery tag</small></div>
  <div class="semantics-state-branches">
    <div><b>ACK</b><span>Delivery resolved; message reclaimed.</span></div>
    <div><b>REJECT</b><span>Discarded or requeued according to the operation.</span></div>
    <div><b>CONSUMER REMOVED</b><span>Outstanding messages are requeued.</span></div>
  </div>
</div>

The implemented queue behaviour includes:

- **FIFO ready order:** enqueue appends to the ready sequence; dequeue claims its head.
- **Distinct unacknowledged state:** dequeue assigns a delivery tag and moves the message into the queue's unacknowledged collection.
- **Acknowledgement:** resolves the specific outstanding delivery tag. An unknown or already-resolved tag returns failure and does not resolve another delivery.
- **Rejection:** removes the outstanding delivery. When requeue is requested, the original message enters a priority FIFO ahead of the normal ready backlog; bulk NACK and consumer teardown preserve delivery order. The next delivery is marked redelivered.
- **Consumer removal:** outstanding messages are moved into the priority requeue FIFO in delivery order so they are not stranded under a vanished consumer.
- **Purge and deletion:** queue lifecycle operations distinguish clearing ready messages from deleting the queue and its outstanding state.

This is near-head priority behaviour, not a claim of exact RabbitMQ parity for arbitrary out-of-order settlements. Requeue operations are FIFO among themselves; see [decision 0008](../docs/decisions/0008-amqp-requeue-priority.md).

## Consumer demand and backpressure

A consumer tracks its configured prefetch and number of active deliveries. Prefetch limits how many deliveries may remain outstanding for that consumer:

- A prefetch value of **zero** means unlimited.
- A positive prefetch value prevents another delivery once active deliveries reach the limit.
- Recording a delivery increments the active count.
- Acknowledgement decrements the active count, clamped at zero.
- Removing a consumer requeues its unacknowledged messages.

Queue admission is bounded. The configured queue capacity rejects an enqueue when the capacity is exhausted; the caller receives an unsuccessful admission result. The configured maximum queue length applies its drop-head trimming policy. These are distinct controls: capacity is a hard admission boundary, while maximum length selects an overflow policy.

A bounded queue is part of the message contract. It prevents a producer from silently converting sustained consumer under-capacity into unbounded queue growth.

## What is implemented—and what should not be inferred

| Behaviour | Current Core position |
|---|---|
| Direct, topic, fanout and headers exchanges | Implemented and covered by routing tests |
| * and # topic matching | Implemented in the native matcher |
| Headers x-match=all / any | Implemented; missing headers do not match |
| Destination deduplication | Implemented for multiple matching bindings |
| Exchange-to-exchange bindings | Implemented |
| Queue capacity and maximum-length trimming | Implemented |
| Consumer prefetch accounting | Implemented |
| Unroutable mandatory publish return | Implemented at the broker/protocol integration boundary |
| Alternate exchanges | Not claimed by this page |
| Exactly-once delivery or global ordering | Not guaranteed |
| Concurrent router mutation | Not a current Core guarantee; router state is single-threaded |
| Complete Lean-to-Mojo refinement proof | Not established |

The Lean formalisation specifies selected abstract message, routing, queue, and delivery properties. It is not a proof of the native Mojo implementation. In particular, the current formal routing model is a reference abstraction; it does not yet establish that the executable topic matcher, exchange-graph expansion, destination ordering, and all native edge cases refine that model.

## Engineering references

- [Core engine contract](https://github.com/zharia/HyrxMQ/blob/main/docs/CORE_ENGINE.md)
- [Routing specification](https://github.com/zharia/HyrxMQ/blob/main/docs/ROUTING.md)
- [Semantic invariants and implementation evidence](https://github.com/zharia/HyrxMQ/blob/main/docs/SEMANTIC_INVARIANTS.md)
- [Formalisation scope and open obligations](https://github.com/zharia/HyrxMQ/blob/main/docs/FORMALIZATION.md)
- [Memory and ownership model](https://github.com/zharia/HyrxMQ/blob/main/docs/MEMORY_MODEL.md)
- [RabbitMQ compatibility matrix](https://github.com/zharia/HyrxMQ/blob/main/docs/RABBITMQ_COMPATIBILITY.md)
