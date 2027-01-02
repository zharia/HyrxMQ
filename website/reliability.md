---
layout: page
title: Reliability and persistence modes
description: Delivery, acknowledgement, backpressure, persistence and process-lifecycle semantics for HyrxMQ.
permalink: /reliability/
---
## The broker state contract

HyrxMQ is a complete AMQP broker with four explicit storage modes:

- `disabled` (default): no journal is attached; broker state is volatile and is lost when the process exits.
- `memory`: an in-process journal; no restart durability.
- `file`: native file-backed journal and recovery.
- `rust-wal`: segmented Rust WAL with checkpoint and recovery support.

The operator selects the mode through `HYRXMQ_STORAGE_MODE`. File-backed modes
require `HYRXMQ_STORAGE_PATH` and a writable parent volume in container
deployments. The native `file` mode expects a journal file path; `rust-wal`
expects a WAL directory. The startup event reports the effective mode, whether a journal
is attached, and whether durable storage is enabled. An operator may set
`HYRXMQ_STORAGE_MODE=disabled` to override dormant path/WAL configuration
without opening storage.

AMQP queue durability and message delivery-mode flags are meaningful only
within the selected broker storage policy. A durable declaration or publisher
confirm in `disabled` or `memory` mode does not imply restart durability.
File and Rust WAL guarantees are backend-specific and must be qualified
against the actual volume and failure model; the existence of a journal alone
is not a claim of fsync-at-every-publish.

## Reliability within each mode

Reliability work concerns the behaviour of the live broker in every mode:

- What has been acknowledged to the producer?
- Which messages are ready, unacknowledged or in flight?
- What happens to unacknowledged deliveries when a connection closes?
- How are redelivery, acknowledgement and ordering semantics maintained?
- What happens under queue exhaustion, memory pressure or slow consumers?
- How do journal append, sync, checkpoint and recovery failures surface?
- How are malformed frames and per-connection failures contained?
- Does graceful shutdown stop admission, checkpoint/flush where configured,
  and exit within a bounded interval?

In `disabled` and `memory` modes, process replacement loses broker state.
In `file` and `rust-wal` modes, the broker replays the configured journal;
applications remain responsible for business-level idempotency, deduplication,
domain transactions and external state consistency.

## Qualification

Backend tests cover journal framing, topology and message recovery, tombstones,
crash-tail handling, checkpoint ordering, WAL prefix reclamation, disk errors
and restart behaviour. Production claims must cite the exact-head qualification
run and the volume/backend configuration used. Historical research records are
not substitutes for current executable evidence.

See the [Project Mandate](https://github.com/zharia/HyrxMQ/blob/main/docs/PROJECT_MANDATE.md)
and [Persistence guide](https://github.com/zharia/HyrxMQ/blob/main/docs/PERSISTENCE.md).
