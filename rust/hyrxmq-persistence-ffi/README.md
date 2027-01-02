> **SUPPORTED HyrxMQ BACKEND.** This adapter is integrated into `MessageJournal.rust_wal` and selected with `HYRXMQ_STORAGE_MODE=rust-wal`. HyrxMQ defaults to `disabled`; file-backed modes are opt-in. HyrxWASM embedded execution remains in-memory-only. Exact-head qualification status is tracked by the v0.0.5 roadmap and CI.

# HyrxMQ Rust WAL persistence adapter

This crate provides the physical WAL adapter used by HyrxMQ's selectable
`rust-wal` backend. It wraps the Rust durability crate behind a narrow C ABI;
Mojo retains AMQP-specific journal semantics and recovery materialisation.

## Ownership boundary

- HyrxMQ owns journal record encoding, decoding, record types, message
  ordinals, tombstones, recovery materialisation, and broker error mapping.
- durability owns physical WAL framing, CRCs, segment files, rotation,
  torn-tail recovery, and filesystem sync primitives.
- Each complete existing HyrxMQ journal frame is appended as one opaque WAL
  payload. Replay concatenates those payloads in order, reconstructing the
  original journal byte stream.

The library assigns entry IDs starting at one. The adapter returns
entry_id minus one as the HyrxMQ zero-based journal ordinal. This conversion
is a hard boundary invariant, not an interchangeable identifier.

## ABI

See include/hyrxmq_persistence.h.

- hyrx_wal_open: open or resume a WAL directory.
- hyrx_wal_append: append one opaque HyrxMQ frame and return its zero-based
  ordinal. This is not yet a stable-storage acknowledgement.
- hyrx_wal_sync: flush and sync the WAL file and parent directory.
- hyrx_wal_replay: concatenate the valid payload prefix into a caller-owned
  buffer and return the first zero-based journal ordinal. Mojo must pass this
  ordinal to parse_journal as start_seq. If the WAL is empty, the caller must
  derive the next ordinal from its checkpoint state.
- hyrx_wal_replay_from: replay only payloads whose global ordinal is at least
  the checkpoint's next ordinal. Earlier physical records are still traversed
  and CRC-validated. If the filtered suffix is empty, the returned first
  ordinal is the requested minimum, preserving the next-append identity.
- hyrx_wal_free_buffer and hyrx_wal_close: release owned resources.
- hyrx_wal_last_error: retrieve thread-local error text.

A handle is single-thread-owned; callers must serialize operations on it.
The directory lock is lazy: a second handle can open an empty WAL, but only
one handle can append at a time. Closing the active writer releases the lock
for a later handle to resume.

The caller must treat any append or sync failure as a failed persistence
operation and must not continue using a handle after a sync failure. HyrxMQ
must translate such failures through its existing broker-level 541 path.

## Build and tests

From the repository root:

    cargo test --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml

The Rust integration tests exercise raw payload fidelity, 1-based to 0-based
ordinal mapping (including a checkpoint-truncated prefix), checkpoint-filtered
replay with empty-suffix ordinal preservation, checksum validation of covered
records, multi-segment rotation, restart/resume, C ABI replay, torn-tail
repair, fail-closed outer CRC corruption handling, and single-writer
contention/lock release. They also reconstruct the original concatenated
journal byte stream.

The CI workflow also compiles
`tests/c_abi_smoke.c` against the generated static library and public header,
then executes it. It separately compiles and runs the Mojo wrapper against
the same native archive, exercising the actual Mojo-to-Rust call path.

## Verification

The isolated workflow passed on 2026-12-08:
- [Run #24](https://github.com/zharia/HyrxMQ/actions/runs/48016668083):
  rustfmt, all five Rust integration tests, release static-library build, and
  an independently compiled C consumer.
- [Run #37](https://github.com/zharia/HyrxMQ/actions/runs/48017706522):
  the same Rust/C checks plus Pixi/Mojo installation, native linking of the
  Rust static archive into a Mojo executable, and direct Mojo calls to the
  Rust C ABI for open, append, sync, replay, buffer release, and close.
- [Run #44](https://github.com/zharia/HyrxMQ/actions/runs/48018132161):
  the same checks plus compilation and execution through the reusable
  `RustWal` / `RustWalReplay` Mojo wrapper.
- [Run #50](https://github.com/zharia/HyrxMQ/actions/runs/48018660784):
  verifies the declared Rust 1.85 MSRV, then repeats the complete Rust, C ABI,
  and Mojo wrapper test sequence.
- [Run #53](https://github.com/zharia/HyrxMQ/actions/runs/48019098299):
  verifies the modern Mojo `Pointer` wrapper and RAII destruction of the WAL
  handle and replay buffer when the wrapper scope ends.
- [Run #56](https://github.com/zharia/HyrxMQ/actions/runs/48019658506):
  verifies the Rust 1.85 MSRV and full suite with Mojo `List[UInt8]` append
  and replay-to-list conversion.
- [Run #60](https://github.com/zharia/HyrxMQ/actions/runs/48020286477):
  adds and passes the C ABI torn-tail recovery test: truncate the final record,
  reopen and repair, append at the next ordinal, then reopen and replay again.
- [Run #63](https://github.com/zharia/HyrxMQ/actions/runs/48020688860):
  adds and passes a complete-frame CRC-corruption test; reopening fails closed
  and leaves the corrupt segment byte-for-byte unchanged.
- [Run #69](https://github.com/zharia/HyrxMQ/actions/runs/48021502372):
  verifies the Rust 1.85 MSRV, all adapter tests including competing-writer
  rejection and lock release/resume, the C static-library consumer, and the
  compiled Mojo wrapper end-to-end.
- [Run #72](https://github.com/zharia/HyrxMQ/actions/runs/48021750980):
  verifies the same suite plus a Mojo-level inner-frame integrity test: the
  Rust WAL successfully replays a valid outer payload, while HyrxMQ's existing
  `parse_journal` rejects the deliberately corrupted inner record.
- [Run #80](https://github.com/zharia/HyrxMQ/actions/runs/48022218175):
  verifies C ABI segment rotation and restart continuity across at least three
  physical segments, including global ordinal continuity and exact replay.

- [Run #98](https://github.com/zharia/HyrxMQ/actions/runs/48023740487):
  passes the full suite and executes the five-sample Mojo/Rust A/B benchmark;
  RustWal measured 0.968x native throughput on the shared runner.
- [Run #134](https://github.com/zharia/HyrxMQ/actions/runs/48029863027):
  verifies filtered replay through the Mojo wrapper, including empty-suffix
  ordinal continuity.
- [Run #341](https://github.com/zharia/HyrxMQ/actions/runs/48034114839):
  passes Rust 1.85, formatting, all Rust adapter tests, the static C consumer,
  direct Mojo/Rust linking, the A/B harness, and the migration smoke. The
  migration smoke covers all seven non-empty complete-record prefixes,
  idempotent retry, corrupt-source rejection, and checkpoint-seeded recovery
  parity against full replay.
- [Run #344](https://github.com/zharia/HyrxMQ/actions/runs/48034423940):
  repeats the complete suite after removing temporary diagnostic tracing;
  all Rust, C, Mojo, benchmark, seven-prefix migration and checkpoint-seeded
  recovery parity checks pass.


The Linux C ABI and direct Mojo native-link/call path are integrated into
`src/hyrx/core/storage.mojo` through `MessageJournal.rust_wal`. The production
listener selects this backend when `HYRXMQ_STORAGE_MODE=rust-wal`; the default
remains `disabled`.

The migration and checkpoint adoption requirements are tracked in
`docs/engineering/M1.1_RUST_WAL_ADOPTION_GATES.md`. The versioned
`src/hyrx/core/checkpoint.mojo` codec now serializes the complete
`RecoveredTopology`, generation and next global ordinal. It has a fixed empty
snapshot golden fixture, full topology round-trip coverage and CRC-corruption
rejection. Codec, filtered replay and seeded RecoveryBuilder parity passed in
[Persistence FFI run 48035519017](https://github.com/zharia/HyrxMQ/actions/runs/48035519017).
The versioned checkpoint codec is connected to sidecar publication and Rust
WAL prefix reclamation through the broker checkpoint lifecycle. The Mojo
`RecoveryBuilder.seed()` operation now restores a validated topology and
rebuilds the global live-message owner index for applying a checkpoint suffix.
A smoke test compares seeded suffix recovery against full replay, including
redelivery of a message already present in the checkpoint. The semantic-parity test passed in
[Persistence FFI run 48034114839](https://github.com/zharia/HyrxMQ/actions/runs/48034114839).

A reusable Mojo binding exists at `src/hyrx/core/persistence_ffi.mojo`.
`MessageJournal` supports both native `file` and Rust `rust-wal` backends; the
operator selects the backend explicitly at startup.

## Historical A/B benchmark evidence

A Mojo benchmark compares the existing native FileStorage path with RustWal
using the same HyrxMQ frame workload. It runs five fresh, isolated directory
pairs; both backends perform a file sync and a sync of the directory containing
their active journal/segment. Per-sample markers identify which backend reaches
its durability barrier. The harness is at
`benchmarks/persistence_ffi_benchmark.mojo`.

After the persistence workflow has compiled the harness, run:

```sh
pixi run persistence-ffi-benchmark
```

The harness reports all five paired sample durations and per-sample
Rust/native ratios. In [run 48028758212](https://github.com/zharia/HyrxMQ/actions/runs/48028758212),
the individual ratios ranged from 0.931x to 0.952x, with an aggregate of
0.942x (about 5.8% slower for RustWal). Other shared-runner runs ranged from
0.968x to 1.352x, so these timings are diagnostic only and not an adoption
gate. Repeat on an otherwise idle target machine and compare multiple complete
runs before making an adoption decision. A benchmark runtime failure must be
investigated rather than interpreted as a throughput result.

## Current qualification requirements

The backend is integrated, but integration is not itself proof of every
durability property. Current product qualification requires:

- exact-head listener startup tests for `disabled`, `memory`, `file` and
  `rust-wal`, including the selected mode in startup logs;
- Rust WAL restart/checkpoint/ordinal-continuity tests and native-file SIGKILL
  recovery tests;
- append/sync failure containment, including read-only and EROFS injection;
- verification that the configured persistent volume and ownership model are
  correct for the deployment;
- target-host repeated A/B measurements before making performance claims.

The qualification workflow runs these listener-level harnesses on `main`.
Hosted-runner A/B results remain diagnostic; use the exact target host for
performance adoption decisions. Do not infer a stable-storage acknowledgement
from `hyrx_wal_append` alone: the broker's sync/checkpoint policy is the
durability boundary.


## Legacy journal migration verifier

`src/hyrx/core/persistence_migration.mojo` implements a separate, restartable
staging importer. It validates the entire legacy file before opening the
staging WAL, proves the existing parser's frames re-encode byte-for-byte,
resumes only from an exact complete source prefix, checks every appended
ordinal, syncs and closes the WAL, then opens a fresh handle to replay and
compares the exact byte stream, record identities and recovered topology.

The CI smoke fixture exercises a real HyrxMQ journal containing queue and
exchange declarations, a binding, two messages, redelivery markers and an
acknowledgement. It verifies a fresh import, retry idempotence, resumption from
every pre-seeded non-empty complete-record prefix (seven interruption-state
boundaries), and rejection of a CRC-corrupt source without mutating the staged
WAL. It also compares checkpoint-seeded RecoveryBuilder suffix replay against
full-journal recovery, including a suffix tombstone targeting a message that
predates the checkpoint. The full suite's latest execution is pending.

This is a migration verifier, not a production migration command. It does not
publish backend-selection metadata, change startup authority, or provide the
full process-kill matrix at every migration boundary. This verifier does not switch the active backend or automatically migrate a live broker. The selected runtime backend remains controlled by `HYRXMQ_STORAGE_MODE`.
