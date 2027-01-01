---
layout: page
title: Reliability and volatile delivery
description: Delivery, acknowledgement, backpressure and process-lifecycle semantics for an in-memory broker.
permalink: /reliability/
---
## The volatile-state contract

HyrxMQ is an in-memory broker. Queues, exchanges, messages, consumers and
delivery state exist only for the lifetime of the running process. Process
termination or replacement loses broker state. There is no supported durable
queue mode, write-ahead log, checkpoint, disk-backed state, restart recovery,
backup/restore or persistent-volume contract.

AMQP queue and message durability flags do not change this product boundary.
They may be accepted as protocol metadata for interoperability, but they do
not cause broker state to survive process termination. Applications must not
infer durability from a successful publish, publisher confirm or durable
queue declaration.

## Reliability within the supported contract

Reliability work concerns the behaviour of the live in-memory broker:

- What has been acknowledged to the producer?
- Which messages are ready, unacknowledged or in flight?
- What happens to unacknowledged deliveries when a connection closes?
- How are redelivery, acknowledgement and ordering semantics maintained?
- What happens under queue exhaustion, memory pressure or slow consumers?
- How are malformed frames and per-connection failures contained?
- Does graceful shutdown stop admission, drain bounded in-flight work and exit?
- What state is deliberately lost when the process terminates?

Failure classes include client disconnects, consumer cancellation, unroutable
publication, queue exhaustion, memory pressure, process crashes and malformed
network input. Each needs an observable result and a documented recovery path
appropriate to volatile operation. After restart, applications must recreate
topology and republish work according to their own business-state policy.

## Historical research

The repository retains persistence and crash-recovery experiments from an
earlier engineering direction. They are historical artefacts only; their code,
tests and reports do not describe supported HyrxMQ capabilities and are not
release gates. See the [Project Mandate](https://github.com/zharia/HyrxMQ/blob/main/docs/PROJECT_MANDATE.md)
for the normative boundary.

- [Failure semantics](https://github.com/zharia/HyrxMQ/blob/main/docs/FAILURE_SEMANTICS.md)
- [Quality gates](https://github.com/zharia/HyrxMQ/blob/main/docs/QUALITY_GATES.md)
