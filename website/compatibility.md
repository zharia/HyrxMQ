---
layout: page
title: AMQP compatibility
description: AMQP 0-9-1 is an interoperability boundary with an explicit compatibility contract.
permalink: /compatibility/
---
## Why AMQP 0-9-1?
AMQP 0-9-1 gives HyrxMQ a route into an established ecosystem of clients, libraries and tooling. The protocol adapter translates external operations into Hyrx semantics; AMQP frames are not the internal canonical message representation.

## Compatibility is not binary
Two brokers speaking AMQP 0-9-1 may differ in edge cases, defaults, extensions and operational behaviour. Compatibility must be evaluated feature by feature:
- exchange types, bindings and routing keys
- queue declaration and lifecycle
- publish flags and mandatory returns
- consumer registration and prefetch
- acknowledgements, rejects and requeue ordering
- publisher confirms
- connection and channel lifecycle
- authentication, TLS, persistence and redelivery

## Migration from RabbitMQ
1. Inventory the features your applications actually use.
2. Map them to the HyrxMQ compatibility matrix.
3. Identify broker-specific extensions and assumptions.
4. Test topology, publish/consume and acknowledgement behaviour.
5. Test confirms, TLS, authentication and recovery.
6. Benchmark representative workloads.
7. Switch traffic only after acceptance criteria pass.

- [Compatibility matrix](https://github.com/zharia/HyrxMQ/blob/main/docs/RABBITMQ_COMPATIBILITY.md)
- [Migration guide](https://github.com/zharia/HyrxMQ/blob/main/docs/MIGRATION_FROM_RABBITMQ.md)
- [Protocol specification](https://github.com/zharia/HyrxMQ/blob/main/docs/PROTOCOL.md)
