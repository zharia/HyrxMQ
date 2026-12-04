---
layout: page
title: Transports
description: Choose the physical path that fits the boundary; preserve the semantic contract.
permalink: /transports/
---
## Transport is a realisation, not the message model
Hyrx separates the semantic operation from the mechanism used to move it. A local message should not pay network costs merely because network transports exist elsewhere.

| Path | Intended boundary | Position |
|---|---|---|
| Direct / embedded | Same process | Primary low-cost path |
| Unix-domain socket | Same host, separate processes | Local IPC path |
| Shared memory | Same host, separate processes | Candidate requiring qualification |
| TCP | Network clients and services | Baseline network transport |
| TLS over TCP | Secure network connection | Network security layer |
| QUIC | Hyrx-native network transport | Future/extension direction unless qualified |
| AMQP 0-9-1 over TCP/TLS | External AMQP clients | Interoperability path |

## Transport contract
A transport must preserve, or explicitly document limitations for, message identity, routing, delivery, acknowledgement, ordering, backpressure, failure semantics and cancellation.

## Selecting a path
- Same process: direct embedded API.
- Same host, separate process: evaluate Unix-domain sockets first.
- Networked Hyrx-native components: TCP is the baseline.
- Existing AMQP clients: AMQP 0-9-1 through HyrxMQ.

Shared memory introduces lifecycle, synchronisation, ownership, stale-state, crash recovery, ABI compatibility, security and NUMA concerns. It is an optimisation candidate, not an assumption in the core architecture.

See [transport architecture](https://github.com/zharia/HyrxMQ/blob/main/docs/TRANSPORTS.md).
