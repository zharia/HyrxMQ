# Persistence

## Principle

Persistence is an optional, explicit cost centre.

Durable messaging must provide crash-consistent semantics without forcing all in-process ephemeral messages through disk.

## Candidate architecture

- write-ahead log
- append-only segments
- indexes
- checkpoints
- recovery scanner
- compaction policy if required
- configurable durability mode

## Implemented backends

The broker currently supports `disabled`, `memory`, `file`, and opt-in
`rust-wal` storage modes. The native Mojo `file` backend remains the default
durable file implementation; `rust-wal` uses the Rust `durability` crate
through the HyrxMQ C ABI adapter.

The Rust WAL stores complete HyrxMQ journal frames as opaque payloads. HyrxMQ
owns topology snapshots and recovery semantics: it commits a versioned
checkpoint sidecar before reclaiming fully covered WAL segments. Startup seeds
the recovery builder from that checkpoint and replays the suffix from its
exclusive next ordinal. A reclaimed WAL prefix without a valid checkpoint is
rejected. Set `HYRXMQ_STORAGE_MODE=rust-wal` to opt in; the
`HYRXMQ_CHECKPOINT_RECORDS` setting controls periodic checkpoint cadence in
journal records (zero disables periodic checkpoints, not the final
graceful-shutdown checkpoint).

## Durability modes

At minimum distinguish conceptually:

- ephemeral
- buffered durable
- durable/flush-bounded
- strict durability

Exact semantics must be specified before implementation.

## Recovery requirements

Validated by `tests/phase8/storage_test.mojo` and
`tests/phase10/persistence_crash_test.mojo`:

- clean shutdown — **TESTED** (sync-before-replay equivalence; v0.0.3)
- crash during append — **TESTED** (torn-tail detection + truncation)
- crash during rotation — **NOT TESTED** (M1.1 implementation pending)
- crash during checkpoint publication — **TESTED** (14 process-kill boundaries
  across fsync, rename and unlink; checkpoint sidecar recovery validates the
  committed generation)
- partial final record — **TESTED** (test_crash_tail_recovery + phase10 framing corruption)
- corrupted record — **TESTED** (CRC-32 rejection; phase10 body-byte flip fails closed)
- missing segment — **NOT TESTED** (no segment rotation)
- disk full — **PARTIALLY TESTED** (phase10 FailingOps raises on append; cleaner error path)
- permission failure — **TESTED** (EACCES on an existing WAL append; M1.3)
- read-only filesystem during append — **TESTED** (injected EROFS; M1.3)
- process killed immediately before/after real fsync — **TESTED** (M1.2; not a host power-loss test)
- replay after unclean termination — **TESTED** (torn-tail replay; interrupted pread; M1.2)
- WAL write-ahead (unrouted message recovered) — **TESTED** (phase10)
- ack / remove tombstones — **TESTED** (phase10)
- multi-queue persistence — **TESTED** (phase10; durable recovered, non-durable not materialized)

## Performance

Measure separately:

- no persistence
- buffered persistence
- strict durability

Do not use durable benchmarks to characterize the latency of the in-memory engine.

## Data integrity

Use checksums or equivalent integrity mechanisms where appropriate.

Recovery must fail safely rather than silently producing incorrect topology or message state.
