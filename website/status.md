---
layout: page
title: Project status
description: A candid view of implementation evidence, open gaps and the current qualification boundary.
permalink: /status/
---
## Read status as evidence, not marketing
A feature can be specified without being implemented; code can exist without comprehensive tests; tests can pass without demonstrating production suitability.

| Evidence level | Meaning |
|---|---|
| Specified | Written contract or design exists |
| Implemented | Code exists for the behaviour |
| Tested | Executable tests exercise the behaviour |
| Proven / demonstrated | Repeatable evidence exists for the stated scope |
| Production-qualified | Required release, security, reliability and operational gates have been met |

## Areas with implementation evidence
The repository contains implementation and test evidence across core message identity, routing, queue and consumer lifecycle, bounded queue behaviour, AMQP framing and interoperability, TLS paths, structured status/logging and selected persistence/recovery scenarios.

## Known qualification gaps
The engineering record identifies incomplete areas. Depending on the release baseline, these include fine-grained authorization, connection and I/O timeouts, global resource limits, complete metrics endpoint wiring, latency histograms, tracing and untested storage failure scenarios.

Do not treat this list as exhaustive or immutable. Release checklists, invariant registers and current status files are authoritative.

## Current engineering record
- [Project definition](https://github.com/zharia/HyrxMQ/blob/main/docs/PROJECT.md)
- [Project mandate](https://github.com/zharia/HyrxMQ/blob/main/docs/PROJECT_MANDATE.md)
- [Current program increment](https://github.com/zharia/HyrxMQ/tree/main/program-increments/v0.0.4)
- [Release checklist](https://github.com/zharia/HyrxMQ/blob/main/program-increments/v0.0.4/reports/RELEASE_CHECKLIST.md)
- [Semantic invariant register](https://github.com/zharia/HyrxMQ/blob/main/docs/SEMANTIC_INVARIANTS.md)
- [Engineering status](https://github.com/zharia/HyrxMQ/blob/main/docs/engineering/CURRENT_STATE.md)
