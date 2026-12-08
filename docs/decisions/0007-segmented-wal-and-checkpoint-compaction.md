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

Use monotonically numbered WAL segments and checkpoint segments, preserving
the current record framing and legacy single-file compatibility.

### Names and compatibility

Given configured base path `P`:

- existing `P` is accepted as the legacy segment zero;
- ordinary segments are `P.<20-digit-index>.seg`;
- compacted checkpoint segments are `P.<20-digit-index>.chk`;
- temporary compaction output uses a distinct `.tmp` suffix and is ignored
  by recovery.

The index is monotonically increasing. New segment files begin with a fixed
32-byte header:

- 8-byte magic: `HYRXWAL1`;
- u16 format version;
- u16 flags (checkpoint bit);
- u64 segment index;
- u64 creation time in Unix milliseconds;
- u32 CRC-32 over the preceding 28 header bytes.

The existing CRC-framed record stream follows the header unchanged. The header
allows recovery to validate the filename metadata and lets time-based rotation
retain the segment's creation time across broker restarts. The legacy base
file has no header and remains readable as segment zero.

### Recovery

The filesystem abstraction enumerates matching segments and returns them in
numeric order. Recovery:

1. selects the newest committed checkpoint, if one exists;
2. ignores all segments older than that checkpoint;
3. replays the checkpoint and all subsequent ordinary segments in order;
4. permits a torn tail only in the final active segment, truncating it to the
   last complete CRC-valid record;
5. fails closed on a missing segment in the active post-checkpoint sequence,
   or corruption in a closed segment.

The legacy base file is treated as segment zero when no checkpoint supersedes
it. This permits upgrade without copying or renaming an existing WAL.

### Rotation

Rotation occurs only between records. It is triggered when the next record
would exceed the configured segment byte limit, or when the active segment
exceeds the configured maximum age and is non-empty. A single record larger
than the byte limit is allowed in an otherwise empty segment.

Defaults are 64 MiB per segment and one hour maximum age. The limits are
configurable at startup. Time-based rotation compares the persisted segment
creation timestamp with the current Unix time and is evaluated on the next
append; an idle broker does not create empty segments merely because time
passes.

Before switching segments, sync the old active segment. Create the new segment
and sync its parent directory before appending to it. A failure during the
transition fails the current durable publish; the writer must never continue
appending to an older segment after a newer segment may have become visible.

### Crash-safe compaction

Compaction writes a full snapshot of current topology and live messages to a
temporary file. It then:

1. syncs the temporary file;
2. atomically renames it to a new checkpoint-segment name;
3. syncs the parent directory, making the checkpoint name durable;
4. only then removes older segments;
5. syncs the parent directory again.

Recovery always starts from the newest checkpoint. Thus, if the process dies
during old-segment deletion, the durable checkpoint remains authoritative. If
the checkpoint was not made durable, old segments have not yet been removed.
A temporary file is never considered committed state.

This requires the filesystem operations abstraction to support segment
enumeration, unlink, rename, and parent-directory sync. The generic
`FileStorage[Ops]` remains the test seam; `MessageJournal` stays bound to the
production implementation as decided in ADR-0006.

## Invariants

- A record belongs wholly to exactly one segment.
- Segment order is strictly increasing and is the journal replay order.
- The active segment is the greatest committed segment index.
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
- Existing single-file WALs remain readable without migration.
- Compaction becomes replacement-based rather than destructive in-place
  truncation.
- Segment rotation bounds individual file size; total retained bytes are
  reclaimed by checkpoint compaction, not by rotation alone.
