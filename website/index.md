---
layout: page
title: Messaging without unnecessary transport
description: Hyrx is a native messaging substrate. HyrxMQ is its standalone AMQP 0-9-1 broker product.
eyebrow: THE HYRX PLATFORM
permalink: /
---
Hyrx begins with a simple proposition: **messaging semantics should not be dictated by the most expensive transport**.

A component talking to another component in the same process should not need to become a network client. A service crossing a process or machine boundary should be able to do so without changing the conceptual messaging model.

Hyrx is the messaging substrate. HyrxMQ is the independently deployable broker built upon it.

<div class="grid-links">
<a href="{{ '/hyrx-core/' | relative_url }}"><strong>Hyrx Core</strong><small>Messages, endpoints, routing, queues, delivery and acknowledgement — without a broker or network requirement.</small></a>
<a href="{{ '/hyrxmq/' | relative_url }}"><strong>HyrxMQ</strong><small>A standalone AMQP 0-9-1 broker with transport, persistence, security and operational surfaces.</small></a>
<a href="{{ '/architecture/' | relative_url }}"><strong>Architecture</strong><small>Layering, dependency direction and invariants.</small></a>
<a href="{{ '/use-cases/' | relative_url }}"><strong>Use-cases</strong><small>Embedded applications, local services, distributed systems and event pipelines.</small></a>
</div>

## One messaging model, multiple execution boundaries

    Application components
             |
             v
          Hyrx API
             |
       +-----+-------------------+
       |                         |
    Embedded                  Local IPC
       |                         |
       +------------+------------+
                    |
              Network layer
                    |
          +---------+----------+
          |                    |
      Hyrx-native          AMQP adapter
                               |
                             HyrxMQ

The diagram expresses the architectural model, not a claim that every transport is equally mature or available in every build. See [transport status]({{ '/transports/' | relative_url }}).

## Explore

- [Start here]({{ '/start-here/' | relative_url }}) · [Hyrx and HyrxMQ]({{ '/platform/' | relative_url }}) · [Architecture]({{ '/architecture/' | relative_url }})
- [Routing and delivery]({{ '/routing-delivery/' | relative_url }}) · [Use-cases]({{ '/use-cases/' | relative_url }}) · [Deployment]({{ '/deployment/' | relative_url }})
- [Reliability]({{ '/reliability/' | relative_url }}) · [Security]({{ '/security/' | relative_url }}) · [Performance]({{ '/performance/' | relative_url }}) · [Project status]({{ '/status/' | relative_url }})

## Engineering posture

The project distinguishes **specified**, **implemented**, **tested**, **demonstrated**, and **production-qualified**. These are not synonyms. Public claims should be traceable to code, repeatable tests, interoperability evidence or dated benchmark reports.

<div class="callout"><strong>Project principle</strong><br>Make the semantic operation cheap first. Add transport cost only when transport is actually required.</div>

The canonical source and engineering record live in the [HyrxMQ repository](https://github.com/zharia/HyrxMQ). This site is a guided explanation, not a replacement for the specifications.
