---
layout: page
title: HyrxMQ
description: A standalone broker built on Hyrx, exposing AMQP 0-9-1 to existing messaging clients.
permalink: /hyrxmq/
---
## What it is
HyrxMQ is the standalone operational packaging of Hyrx for deployments that need a separately managed broker and interoperability with the AMQP 0-9-1 ecosystem.

## Product surfaces
1. **AMQP data plane** — client connections, channels, exchanges, queues, bindings, publish, consume and acknowledgement.
2. **Management** — topology and operational administration.
3. **CLI and configuration** — explicit, validated startup configuration and diagnostics.
4. **Metrics and logs** — machine-readable status and structured operational output.
5. **Service integration** — Linux/systemd lifecycle and deployment.

The precise availability of each surface is governed by implementation and release evidence; a documented target is not automatically a shipped feature.

## Who it is for
- Teams adopting AMQP 0-9-1 without binding their application architecture to one broker implementation.
- Developers who need a local or network-accessible broker.
- Existing AMQP clients whose workflows can be validated against the compatibility matrix.
- Platform teams that want an independently managed messaging service.

## Single-node boundary
The initial HyrxMQ product is single-node. The project does not inject distributed consensus or clustering abstractions into Hyrx Core merely to anticipate a future distributed broker.

## Start evaluating
- [AMQP compatibility]({{ '/compatibility/' | relative_url }})
- [Deployment]({{ '/deployment/' | relative_url }})
- [Security]({{ '/security/' | relative_url }})
- [Reliability]({{ '/reliability/' | relative_url }})
- [Configuration specification](https://github.com/zharia/HyrxMQ/blob/main/docs/CONFIGURATION.md)
- [RabbitMQ migration guide](https://github.com/zharia/HyrxMQ/blob/main/docs/MIGRATION_FROM_RABBITMQ.md)
