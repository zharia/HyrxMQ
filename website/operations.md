---
layout: page
title: Operations and observability
description: Configuration, metrics, logs, diagnostics and service lifecycle.
permalink: /operations/
---
## Operational surfaces
HyrxMQ is intended to be operated as a service, not merely invoked as a library. Product surfaces include configuration and CLI workflows, broker status, structured logs, metrics, management interfaces and system service integration.

## Metrics and diagnostics
Useful measurements include published, routed, delivered and acknowledged messages; redeliveries; queue depth; consumer and connection counts; bytes in and out; latency; persistence activity; errors and resource pressure.

Observability should be useful without imposing a hidden hot-path tax. Histograms and tracing require explicit attention to cost and sampling.

## Configuration
Configuration should be explicit, typed, validated before startup and deterministic. Invalid configuration should prevent the service from entering a ready state. Settings that require restart should be identified.

## Current implementation boundary
A metrics formatter or JSON status exporter does not by itself mean a network HTTP endpoint, latency histograms or tracing are wired into the running broker. Consult the current status of each surface.

- [Observability](https://github.com/zharia/HyrxMQ/blob/main/docs/OBSERVABILITY.md)
- [Management](https://github.com/zharia/HyrxMQ/blob/main/docs/MANAGEMENT.md)
- [Management API](https://github.com/zharia/HyrxMQ/blob/main/docs/MANAGEMENT_API.md)
- [Configuration](https://github.com/zharia/HyrxMQ/blob/main/docs/CONFIGURATION.md)
