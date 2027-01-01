> **HISTORICAL / NON-NORMATIVE — NOT A HYRXMQ PRODUCT SPECIFICATION.** HyrxMQ is an in-memory broker. Persistence is explicitly outside product scope and is not an optional mode, supported capability, roadmap item or release gate. This document records legacy persistence implementation and research only. It is subordinate to [Project Mandate](PROJECT_MANDATE.md); none of the implementation details or open items below create product obligations. Any `OPEN` labels below describe the historical state of that research at the time it was written; they are not current HyrxMQ backlog or release gates.

# Historical persistence implementation notes

## Historical principle

The following describes an earlier engineering direction, not the current HyrxMQ product contract.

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

## Historical durability notes — not a release requirement

The names below are conceptual categories, not a claim that four selectable
modes are implemented. The production contract must specify the exact
acknowledgement boundary, ordering, crash model and performance cost of every
supported mode before it is advertised:

- **Ephemeral:** accepted state may be lost on process termination.
- **Buffered durable:** data is written to the operating system but may not
  yet have crossed a stable-storage barrier.
- **Flush-bounded:** the documented acknowledgement boundary follows the
  relevant WAL sync/fsync barrier.
- **Strict durability:** the strongest supported persistence guarantee,
  including the precise treatment of data and directory metadata.

For each implemented mode, document whether publisher confirms and broker
acknowledgements wait for stable storage, what a successful return guarantees,
and what can be lost after process crash, host power loss or device failure.
Do not use the word "durable" without naming the relevant failure model.

The Rust WAL's append operation is not itself a stable-storage acknowledgement:
HyrxMQ must invoke its sync barrier at the defined durability boundary. A sync
failure must poison/close the WAL wrapper, surface a storage failure and avoid
acknowledging the mutation. Explicit `rust-wal` selection must fail closed on
missing, corrupt or unopenable WAL/checkpoint state. It must never silently
fall back to another backend.

No deployed legacy WALs require migration. Production migration, backend
selection sidecars and rollback machinery are therefore out of scope. The
migration verifier remains an isolated parser/import regression fixture.

## Historical recovery qualification record

The current v0.0.5 implementation and evidence are tracked in
[the production release path](PRODUCTION_RELEASE_PATH.md) and the
[M1.1 Rust WAL adoption gates](engineering/M1.1_RUST_WAL_ADOPTION_GATES.md).
The status below distinguishes demonstrated behaviour from remaining
production qualification:

- Clean shutdown and restart recovery — **TESTED**.
- Append tail truncation and recovery — **TESTED**.
- Rust WAL segment rotation and ordered recovery across at least three
  segments — **TESTED**.
- Checkpoint publication and reclamation process-crash boundaries —
  **TESTED**; checkpoint validity is required before covered WAL history is
  reclaimed.
- Complete-record CRC corruption and invalid inner HyrxMQ frame —
  **TESTED**, fail closed.
- EACCES and EROFS on live append — **TESTED**; errors are surfaced and the
  WAL is not silently replaced.
- Process killed immediately before/after real fsync and during replay —
  **TESTED** within the process-crash model; this is not a host power-loss or
  physical-device failure test.
- Router checkpoint-publication EIO containment — **TESTED** in fast CI.
- Full broker-level disk-full, permission, read-only and fsync matrix across
  remaining maintenance and journal paths — **OPEN**.
- Sustained rotation/checkpoint/recovery soak on the intended deployment
  storage — **OPEN**.
- Target-host native-file versus Rust-WAL A/B benchmark — **OPEN**; hosted
  runner measurements vary and do not justify a default-backend performance
  claim.

The detailed evidence and adoption decision are maintained in
[M1.1 Rust WAL adoption gates](engineering/M1.1_RUST_WAL_ADOPTION_GATES.md).
SIGKILL tests establish process-crash behaviour only. Do not claim protection
against host power loss, controller-cache loss or physical-device failure
without a test and storage-stack contract that actually covers those events.

## Historical performance notes

These measurements are not required for HyrxMQ release qualification. Measure separately:

- no persistence
- buffered persistence
- strict durability

Do not use durable benchmarks to characterize the latency of the in-memory engine.

## Data integrity

Use checksums or equivalent integrity mechanisms where appropriate.

Recovery must fail safely rather than silently producing incorrect topology or message state.
