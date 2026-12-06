---
layout: page
title: Messaging without unnecessary transport
description: A native messaging substrate for software that needs fast, composable communication — embedded first, connected when required.
eyebrow: THE HYRX PLATFORM
permalink: /
---

Hyrx separates **what messaging means** from **how messages travel**. Build with one coherent messaging model, whether components share a process, a machine or a network.

<div class="hero-actions">
  <a class="hero-action primary" href="{{ '/start-here/' | relative_url }}">Explore the platform <span aria-hidden="true">→</span></a>
  <a class="hero-action" href="https://github.com/zharia/HyrxMQ">View source on GitHub <span aria-hidden="true">↗</span></a>
</div>

<div class="grid-links">
  <a href="{{ '/hyrx-core/' | relative_url }}"><strong>Hyrx Core</strong><small>The native messaging engine: messages, endpoints, routing, queues, delivery and acknowledgement — without a broker or network requirement.</small></a>
  <a href="{{ '/hyrxmq/' | relative_url }}"><strong>HyrxMQ</strong><small>A standalone AMQP 0-9-1 broker built on Hyrx, with persistence, security and operational facilities.</small></a>
  <a href="{{ '/hyrxpp/' | relative_url }}"><strong>Hyrx++</strong><small>A computational object runtime for identity, authority, provider access and resource lifecycle across heterogeneous systems.</small></a>
  <a href="{{ '/architecture/' | relative_url }}"><strong>Architecture</strong><small>One semantic core. Multiple execution boundaries. Explicit dependency direction.</small></a>
  <a href="{{ '/use-cases/' | relative_url }}"><strong>Use-cases</strong><small>Embedded applications, local services, distributed systems, agents and event pipelines.</small></a>
</div>

## Messaging and computation, working together

Hyrx Core and HyrxMQ coordinate messages. Hyrx++ coordinates the computational objects those messages can reference: tensors, frames, datasets, memory regions and intermediate state. It separates object identity, access authority and lifecycle from the physical provider that exposes the data.

<a class="hero-action" href="{{ '/hyrxpp/' | relative_url }}">Explore Hyrx++ <span aria-hidden="true">→</span></a>

## One messaging model. Multiple execution boundaries.

<div class="architecture-strip" role="img" aria-label="Hyrx Core is the semantic foundation, with embedded, local IPC and network execution paths, and HyrxMQ providing the AMQP broker product.">
  <div class="architecture-step"><strong>Hyrx Core</strong><span>SEMANTICS</span></div>
  <div class="architecture-step"><strong>Embedded</strong><span>IN-PROCESS</span></div>
  <div class="architecture-step"><strong>Local IPC</strong><span>UNIX SOCKETS</span></div>
  <div class="architecture-step"><strong>HyrxMQ</strong><span>AMQP BROKER</span></div>
</div>

Hyrx is the messaging substrate. HyrxMQ is the independently deployable broker built upon it. A component communicating inside one process should not need to become a network client; a system crossing a process or machine boundary should not need an entirely different semantic model.

The diagram is a conceptual map, not a claim that every transport is equally mature or available in every build. See [transport status]({{ '/transports/' | relative_url }}).

## Designed around a different boundary

Traditional broker-first architectures make the broker the centre of every interaction. Hyrx instead places canonical messaging semantics in a reusable engine. Applications can embed that engine directly, use local IPC when process isolation is useful, or adopt a broker and network protocol when distribution calls for them.

- **Embedded by design:** no broker process or network hop is required for direct in-process messaging.
- **Protocol independent:** AMQP 0-9-1 is an interoperability adapter, not the core message model.
- **Operational when needed:** HyrxMQ packages the engine as a standalone broker for existing AMQP clients and service deployments.
- **Measured, not mythologised:** performance, compatibility and reliability claims are tied to specific evidence and qualification scope.

## Explore the documentation

- [Start here]({{ '/start-here/' | relative_url }}) · [Platform boundary]({{ '/platform/' | relative_url }}) · [Architecture]({{ '/architecture/' | relative_url }})
- [Routing and delivery]({{ '/routing-delivery/' | relative_url }}) · [Transports]({{ '/transports/' | relative_url }}) · [Deployment]({{ '/deployment/' | relative_url }})
- [Reliability]({{ '/reliability/' | relative_url }}) · [Security]({{ '/security/' | relative_url }}) · [Performance]({{ '/performance/' | relative_url }}) · [Project status]({{ '/status/' | relative_url }})

<div class="callout"><strong>Engineering principle</strong><br>Make the semantic operation efficient first. Add transport cost only when transport is actually required.</div>

The canonical source and engineering record live in the [HyrxMQ repository](https://github.com/zharia/HyrxMQ). This site is a guided explanation; specifications, source, tests and benchmark reports remain authoritative.
