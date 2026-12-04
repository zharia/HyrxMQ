---
layout: page
title: Reliability and persistence
description: Durability is an explicit cost centre, and recovery semantics are part of the contract.
permalink: /reliability/
---
## Ephemeral and durable messaging
Not every message needs disk durability. Persistence adds latency, storage work and operational complexity. Hyrx keeps the in-memory path conceptually distinct from durable broker operation. Choose a durability mode deliberately and understand what it promises under process, operating-system and storage failure.

## Persistence architecture
The documented design considers a write-ahead journal, append-only segments, indexes, checkpoints, recovery scanning and compaction where justified. Exact semantics must be read from implementation and release evidence; an architectural component list is not proof that every mechanism is complete.

## Recovery questions
- What has been acknowledged to the producer?
- Which messages survive process termination?
- What happens to unacknowledged deliveries?
- How are incomplete or corrupt records detected?
- What is replayed after restart?
- What happens on disk full, permission failure or interrupted sync?
- Which recovery scenarios have executable tests?

## Failure semantics
Failure classes include client disconnects, consumer cancellation, unroutable publication, queue exhaustion, memory pressure, storage errors, process crashes and malformed network input. Each needs an observable result and a documented recovery path.

The repository includes crash/recovery tests, but the test matrix also records scenarios that remain untested or partially tested. Do not infer a complete durability guarantee from the existence of a journal.

- [Persistence](https://github.com/zharia/HyrxMQ/blob/main/docs/PERSISTENCE.md)
- [Failure semantics](https://github.com/zharia/HyrxMQ/blob/main/docs/FAILURE_SEMANTICS.md)
- [Quality gates](https://github.com/zharia/HyrxMQ/blob/main/docs/QUALITY_GATES.md)
