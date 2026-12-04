---
layout: page
title: Routing and delivery
description: From publication to destination: exchanges, bindings, queues, consumers and acknowledgement.
permalink: /routing-delivery/
---
## Message flow
A producer publishes a message with routing metadata. Hyrx evaluates the topology, resolves matching destinations, enqueues or hands off the message, and dispatches it to eligible consumers. A delivery remains outstanding until acknowledged, rejected or otherwise resolved according to the delivery contract.

## Routing concepts
- **Direct routing:** match a routing key to a binding key.
- **Topic routing:** match structured routing keys using topic-style patterns.
- **Fan-out:** distribute to every bound destination.
- **Headers routing:** match message headers against binding arguments.
- **Bindings:** connect exchanges and queues and define routing relationships.
- **Alternate exchanges:** provide an alternate route where supported.

Routing is deterministic for a fixed topology and input. A queue matched by multiple bindings should not receive unintended duplicate copies from one publication.

## Queue and consumer lifecycle
Queues have explicit capacity, ordering and acknowledgement state. Consumers have lifecycle and prefetch state. A delivery token identifies a particular delivery; it is not the message itself.

When a consumer disconnects, outstanding deliveries are requeued according to the defined semantics. Rejection and requeue ordering may differ from RabbitMQ; consult the compatibility matrix rather than assuming equivalence.

## Backpressure
A bounded queue is a correctness feature, not merely a performance optimisation. When capacity is exhausted, the system must expose a defined outcome.

## Canonical specifications
- [Routing](https://github.com/zharia/HyrxMQ/blob/main/docs/ROUTING.md)
- [Protocol](https://github.com/zharia/HyrxMQ/blob/main/docs/PROTOCOL.md)
- [Failure semantics](https://github.com/zharia/HyrxMQ/blob/main/docs/FAILURE_SEMANTICS.md)
- [RabbitMQ compatibility](https://github.com/zharia/HyrxMQ/blob/main/docs/RABBITMQ_COMPATIBILITY.md)
