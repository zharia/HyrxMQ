> **HISTORICAL / NON-NORMATIVE.** This record belongs to an earlier persistence/storage engineering effort. HyrxMQ is now explicitly defined as an in-memory broker; persistence, durability, WALs, disk-backed state, restart recovery and backup/restore are outside product scope and are not current requirements or release gates. This record is retained for engineering provenance only and is subordinate to `docs/PROJECT_MANDATE.md`.

# ADR-0007: Segmented WAL and checkpoint compaction

- **Status:** Accepted
- **Date:** 2026-12-08
- **Scope:** File-backed WAL rotation, recovery ordering, and compaction

## Context

The current file-backed journal is one append-only file. Compaction rebuilds
that file in place by truncating it before writing the compacted state. This
reclaims tombstones during normal operation, but it has two structural
limitations:

1. a long-running broker accumulates an unbounded single-file WAL between
   compactions;
2. interruption during in-place compaction can destroy the only recoverable
   copy of the journal.

M1.1 needs rotation across multiple segments, recovery over at least three
segments, and compaction that can reclaim old segments without introducing a
new data-loss window.

## Decision

Use monotonically numbered WAL segments and a generation checkpoint at the base path, preserving
the current record framing and legacy single-file compatibility.

### Names and compatibility

Given configured base path `P`:

- existing `P` without a segment header is the legacy generation-0 base WAL;
- the base path `P` is also the committed checkpoint file after the first
  compaction;
- ordinary segments are
  `P.seg.<20-digit-generation>.<20-digit-index>`;
- uncommitted rotation/compaction output uses fixed temporary paths
  `P.rotate.tmp` and `P.compact.tmp`, neither of which is considered by
  recovery.

New segment files begin with a fixed 40-byte header:

- 8-byte magic: `HYRXWAL1`;
- u16 format version;
- u16 flags (checkpoint bit);
- u64 generation;
- u64 segment index;
- u64 creation time in Unix milliseconds;
- u32 CRC-32 over the preceding 36 header bytes.

The existing CRC-framed record stream follows the header unchanged. The
header allows recovery to validate filename metadata and retains creation time
across broker restarts. The legacy base file has no header and is read as
generation 0, index 0.

A checkpoint is atomically installed at `P` with generation incremented and
index zero. Segment filenames include the generation so stale files from a
previous generation cannot collide with new segments after an interrupted
cleanup.

### Recovery

The filesystem abstraction enumerates matching segment files and returns
them in lexical order (fixed-width generation and index make this numeric
order). Recovery:

1. reads `P`; a missing base with extant segment files is a fail-closed
   orphaned-segment condition, not an empty journal;
2. identifies the base generation from its validated header, or generation 0
   for a legacy base;
3. ignores segment files from older generations left by interrupted cleanup;
4. replays only segments in the base generation, requiring indices 1..N with
   no gaps;
5. permits a torn tail only in the final active segment, truncating it to the
   last complete CRC-valid record;
6. fails closed on a gap in the active generation or corruption in a closed
   segment.

The base file is always the generation's initial state: legacy WAL in
generation zero, or a complete checkpoint in later generations.

### Rotation

Rotation occurs only between records. It is triggered when the next record
would exceed the configured segment byte limit, or when the active segment
exceeds the configured maximum age and is non-empty. A single record larger
than the byte limit is allowed in an otherwise empty segment.

Defaults are 64 MiB per segment and one hour maximum age. The limits are
configurable at startup. Time-based rotation compares the persisted segment
creation timestamp with current Unix time and is evaluated on the next
append; an idle broker does not create empty segments merely because time
passes.

Before switching segments, sync the old active segment. Write and sync the new
segment header in a temporary file, atomically rename it to its final
generation/index name, and sync the parent directory before switching the
active writer. A failure after the rename but before the directory sync
poisons the writer: it must not continue appending to the previous segment
because the new segment may already be visible.

### Crash-safe checkpoint compaction

Compaction writes a full snapshot of current topology and live messages to
`P.compact.tmp` with generation+1, index zero, and the checkpoint flag. It
then:

1. syncs the temporary file;
2. closes the old active handle and atomically renames the temporary file over
   `P`;
3. syncs the parent directory, making the new checkpoint name durable;
4. removes old-generation segment files;
5. syncs the parent directory again.

Recovery always takes its generation from `P`. Thus, if the process dies
during old-segment deletion, the durable checkpoint remains authoritative and
old-generation segments are ignored. If the checkpoint rename was not made
durable, no old-generation segment has yet been removed, so the old WAL remains
recoverable. A temporary file is never considered committed state.

This requires the filesystem operations abstraction to support segment
enumeration, unlink, rename, and parent-directory sync. The generic
`FileStorage[Ops]` remains the test seam; `MessageJournal` stays bound to the
production implementation as decided in ADR-0006.

## Invariants

- A record belongs wholly to exactly one segment.
- Segment order is strictly increasing and is the journal replay order.
- The active segment is the greatest contiguous index in the base generation.
- A new segment is made discoverable and its parent directory synced before
  any record is appended to it.
- A checkpoint is synced and its directory entry made durable before any
  preceding segment is removed.
- Only the final active segment may have a recoverable torn tail.
- Recovery never silently skips a missing segment or corrupt closed segment.
- Existing record CRC, message sequence, tombstone, and recovery semantics are
  preserved.
- A failed rotation or compaction does not acknowledge a durable publish.

## Consequences

- The filesystem trait grows to include enumeration, rename, remove, and
  parent-directory sync operations; fake implementations must implement them.
- Recovery and compaction become more involved but have explicit crash states.
- Existing single-file WALs remain readable as generation 0 without migration.
- Compaction becomes replacement-based rather than destructive in-place
  truncation.
- Segment rotation bounds individual file size; total retained bytes are
  reclaimed by checkpoint compaction, not by rotation alone.
