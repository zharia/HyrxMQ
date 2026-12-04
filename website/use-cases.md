---
layout: page
title: Use-cases
description: Embedded components, local services, distributed systems, agents and event-driven applications.
permalink: /use-cases/
---
## Embedded application components
Use Hyrx directly when components within one application need explicit message boundaries without a separate broker process. This suits modular applications, actor-like designs, plugin systems and internal event pipelines.

## Agent and simulation systems
An agent may contain independently scheduled components for perception, cognition, memory, planning and action. Hyrx can provide generic endpoint and routing machinery between them. The domain model remains outside Hyrx: the engine need not know what an agent or simulation is.

## Local service architectures
Use local transports when components run in separate processes on the same machine. Unix-domain sockets are a natural starting point for local IPC evaluation.

## Distributed services
Use network transports when components genuinely cross machine or network boundaries. Hyrx-native transport and AMQP interoperability are distinct choices with distinct protocol contracts.

## Workflow and event-processing systems
Queues and consumers connect workflow stages, decouple producers from workers and absorb bursts within configured resource limits.

## Telemetry and event pipelines
Publish structured events to routed destinations where independent consumers process, aggregate or persist them. Evaluate throughput and durability separately.

## Existing AMQP estates
HyrxMQ offers an interoperability route for applications already speaking AMQP 0-9-1. Migration must be based on the features actually used, not protocol-name equivalence alone.

## Choosing the right component
| Need | Starting point |
|---|---|
| Same-process component messaging | Hyrx embedded |
| Same-host process messaging | Hyrx local transport |
| Native network messaging | Hyrx network transport |
| Existing AMQP clients | HyrxMQ |
| Durable broker workload | HyrxMQ plus the documented persistence mode |
| Agent/simulation internals | Hyrx embedded or local, based on process topology |

These are architectural fit statements, not blanket production-readiness claims. Validate each transport, durability and failure requirement against current implementation evidence.
