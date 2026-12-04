---
layout: page
title: Architecture
description: A layered design that keeps the semantic engine independent from protocols and deployment.
permalink: /architecture/
---
## Architectural layers
| Layer | Responsibility |
|---|---|
| 0 — Hyrx Core | Message model, endpoints, routing, queues, consumers, delivery, acknowledgement, backpressure and lifecycle |
| 1 — Hyrx Embedded | Direct API for applications embedding Hyrx in-process |
| 2 — Hyrx Local | Local IPC, initially Unix-domain sockets |
| 3 — Hyrx Network | Hyrx-native network transport, initially TCP |
| 4 — Protocol adapters | Translation between external wire protocols and canonical Hyrx operations |
| 5 — HyrxMQ | Product assembly: listeners, AMQP, persistence, security, management and operations |

## Protocol boundary
An AMQP frame is decoded at the protocol edge. Its operation is translated into a canonical Hyrx operation, routed by the core, and encoded again for delivery. A direct Hyrx producer bypasses the protocol layer entirely. AMQP is an interoperability adapter, not the internal canonical message representation.

## Data plane and control plane
**Data plane:** publish, route, enqueue, deliver, acknowledge and flow-control.

**Control plane:** configuration, topology administration, users, permissions, diagnostics, metrics and lifecycle.

The control plane must not impose unnecessary work on the hot message path.

## Invariants
- HyrxMQ may depend on Hyrx; Hyrx must not depend on HyrxMQ.
- AMQP frames are not the canonical internal message representation.
- TCP is not mandatory for embedded Hyrx.
- HyrxMQ is not required for embedded use.
- Simulation concepts do not belong in the messaging substrate.
- Optimisation must not change message semantics.

See [architecture](https://github.com/zharia/HyrxMQ/blob/main/docs/ARCHITECTURE.md), [invariants](https://github.com/zharia/HyrxMQ/blob/main/docs/ARCHITECTURE_INVARIANTS.md) and [decisions](https://github.com/zharia/HyrxMQ/tree/main/docs/decisions).
