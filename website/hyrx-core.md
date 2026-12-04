---
layout: page
title: Hyrx Core
description: "The in-process messaging engine: semantic operations first, transport only when required."
permalink: /hyrx-core/
---
## Purpose
Hyrx Core is the minimal, generic messaging substrate. It should be testable without sockets, systemd, AMQP, TLS, disk, a browser or a simulation. Its public contract is expressed in messaging operations rather than internal data structures or protocol frames.

## Core concepts
- **Message and envelope:** payload plus generic metadata for identity, routing and delivery.
- **Endpoint:** a logical source or destination identity.
- **Exchange and route:** deterministic mapping from publication metadata to destinations.
- **Queue:** bounded delivery buffer with explicit ordering and acknowledgement semantics.
- **Consumer:** registered delivery target with lifecycle, demand and prefetch state.
- **Delivery:** token identifying a particular delivery, distinct from the message.
- **Backpressure:** explicit resource limits and failure rather than uncontrolled growth.
- **Ownership:** deliberate transfer and release of buffers, avoiding copies where proven safe.

## The hot path
    acquire / create -> route -> enqueue / handoff -> dispatch -> consume -> acknowledge / release

Allocation count, copying, cache behaviour, synchronisation, scheduler wakeups and queue contention matter. Optimisation must preserve semantic invariants.

## Embedded first
The direct embedded API is the lowest-cost execution path. It does not need to serialise a message, open a socket or cross a process boundary. It suits modular applications, actor-like components, local application services, simulation agents, workflow stages and internal event pipelines.

## What Core does not own
Hyrx Core is not a broker daemon, protocol implementation, database, service manager or simulation framework. It does not require AMQP. The AMQP adapter translates external protocol operations into canonical Hyrx operations.

## Engineering references
- [Core engine](https://github.com/zharia/HyrxMQ/blob/main/docs/CORE_ENGINE.md)
- [Semantic invariants](https://github.com/zharia/HyrxMQ/blob/main/docs/SEMANTIC_INVARIANTS.md)
- [Memory model](https://github.com/zharia/HyrxMQ/blob/main/docs/MEMORY_MODEL.md)
