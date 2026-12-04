---
layout: page
title: Hyrx and HyrxMQ
description: Two deliberately separate products, joined by a one-way dependency.
permalink: /platform/
---
## The distinction

**Hyrx** is the general-purpose messaging substrate. It provides the semantic machinery for messages, endpoints, routing, queues, consumers, delivery, acknowledgement, backpressure, ownership and lifecycle.

**HyrxMQ** is the broker product assembled on top of Hyrx. It adds the network-facing and operational capabilities expected of a standalone broker: protocol listeners, AMQP 0-9-1 interoperability, persistence, security, management, metrics and service integration.

| Concern | Hyrx | HyrxMQ |
|---|---|---|
| Message and envelope semantics | Core responsibility | Uses Hyrx |
| Routing and queues | Core responsibility | Exposes broker topology |
| Embedded application API | Yes | Not required |
| AMQP 0-9-1 protocol | Adapter boundary | Broker interface |
| Network listeners | Optional transport layers | Product assembly |
| Persistence and recovery | Integration seam | Operational responsibility |
| Authentication and administration | Not a core concern | Product responsibility |
| Service deployment | Not required | Standalone service |

## Dependency direction

    Application -> Hyrx API -> Hyrx Core
                                  ^
                                  |
                               HyrxMQ
                                  +-- AMQP 0-9-1
                                  +-- listeners / TLS
                                  +-- persistence
                                  +-- security
                                  +-- management

HyrxMQ may depend on Hyrx. Hyrx must not depend on HyrxMQ, AMQP, SCR or application-specific frameworks.

## Why keep them separate?

- Embedded use remains lightweight.
- Protocol compatibility remains an adapter concern.
- Other products can build on the substrate.
- The broker can evolve operationally without redefining core semantics.

See the [project mandate](https://github.com/zharia/HyrxMQ/blob/main/docs/PROJECT_MANDATE.md) and [architecture specification](https://github.com/zharia/HyrxMQ/blob/main/docs/ARCHITECTURE.md).
