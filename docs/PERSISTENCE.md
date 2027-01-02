# HyrxMQ persistence

**Status:** supported broker capability. HyrxMQ supports `disabled` (default),
`memory`, `file` and `rust-wal` modes. HyrxWASM embedded execution remains
in-memory-only; this document describes HyrxMQ broker persistence only.

Persistence is selectable at startup. Set `HYRXMQ_STORAGE_MODE=disabled` to
run without a journal, or select `memory`, `file` or `rust-wal`. The native `file` backend treats `HYRXMQ_STORAGE_PATH` as a journal file;
`rust-wal` treats it as a WAL directory. Both require a writable parent volume. The listener reports the selected mode
and whether a journal/durable backend is enabled in the pre-bind `storage.mode.selected` event and the subsequent `listener.started` event.

## Runtime mode semantics

| Mode | Journal | Survives process restart | Storage path |
|---|---|---|---|
| `disabled` | None | No | Ignored; may remain in a versioned baseline when explicitly overridden |
| `memory` | Volatile in-memory journal | No | Ignored |
| `file` | Native Mojo file journal | Yes, subject to the file backend's documented sync and recovery boundary | Required journal file path |
| `rust-wal` | Rust segmented write-ahead log plus HyrxMQ checkpoint sidecar | Yes, subject to WAL sync and checkpoint/recovery contract | Required WAL directory |

The broker defaults to `disabled`. `memory` is not disk persistence: it
retains journal semantics within the process but loses all state at restart.
`file` and `rust-wal` are explicit opt-ins. No mode silently falls back to
another mode when its path or journal is unavailable.

Startup emits `storage.mode.selected` before binding and `listener.started`
after listener startup. Both events include `storage_mode`, `journal_enabled`
and `persistence_enabled`. `journal_enabled` is true for `memory`, `file`
and `rust-wal`; `persistence_enabled` is true only for `file` and `rust-wal`.
These are separate facts and must not be conflated in dashboards or alerts.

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

## Durability contract and qualification

The following durability distinctions must remain explicit in operator and
protocol documentation. Do not infer stable-storage acknowledgement from the
mere presence of a journal:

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
- Router checkpoint-publication EIO containment — **TESTED** by the dedicated `LD_PRELOAD` harness; current exact-head qualification is pending.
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

## Completion tracking

The executable acceptance path for persistence, performance, deployment and release is maintained in the [HyrxMQ completion specification](engineering/HYRXMQ_COMPLETION_SPEC_2027-01.md). Persistence gate status must be updated there with exact-head evidence; this guide remains the operator-facing storage contract.
