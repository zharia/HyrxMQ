---
layout: page
title: Deployment
description: Embed the engine or operate HyrxMQ as a separately managed Linux service.
permalink: /deployment/
---
## Deployment modes

### Embedded Hyrx
The application links or embeds Hyrx directly. There is no separate broker process, network listener or AMQP requirement for the direct path.

### Local broker service
Run HyrxMQ as a local service and connect over supported network or local IPC transports. This separates application process lifecycles while keeping the broker on the same host.

### Network broker
Run HyrxMQ as an independently managed broker accessed over TCP/TLS and AMQP 0-9-1. This is the natural model for existing AMQP clients and services on other hosts.

## Linux and systemd
The documented target environment is GNU/Linux with systemd integration. Service hardening, user identity, filesystem permissions, resource limits, restart behaviour and shutdown semantics are deployment requirements.

## Containers
Containers can be used as packaging and isolation targets. Container orchestration is not an architectural dependency of Hyrx Core.

## Operational qualification
Establish exact version, build, configuration, transport, authentication mode, volatile-state contract, resource limits and failure behaviour. Broker state is lost on process replacement; no persistent volume is required or supported. Benchmark on representative hardware and record the host and software signature.

See [deployment](https://github.com/zharia/HyrxMQ/blob/main/docs/DEPLOYMENT.md), [systemd](https://github.com/zharia/HyrxMQ/blob/main/docs/SYSTEMD.md) and [configuration](https://github.com/zharia/HyrxMQ/blob/main/docs/CONFIGURATION.md).
