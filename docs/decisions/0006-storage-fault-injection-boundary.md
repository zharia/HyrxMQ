> **HISTORICAL / NON-NORMATIVE.** This record belongs to an earlier persistence/storage engineering effort. HyrxMQ is now explicitly defined as an in-memory broker; persistence, durability, WALs, disk-backed state, restart recovery and backup/restore are outside product scope and are not current requirements or release gates. This record is retained for engineering provenance only and is subordinate to `docs/PROJECT_MANDATE.md`.

# ADR-0006: Storage fault injection boundary

- **Status:** Accepted
- **Date:** 2026-12-08
- **Scope:** WAL failure testing across FileStorage, MessageJournal, Router and
  the AMQP listener

## Context

`FileStorage[Ops]` is generic over `FileSystemOps`, and its unit tests use
`FailingOps` to exercise clean I/O failures and partial writes. The
Router-facing `MessageJournal`, however, intentionally owns a concrete
`FileStorage[SystemFileSystemOps]`. Making the journal and Router generic
over an injected filesystem would propagate a test-only type parameter through
the broker's runtime type graph, or require a type-erased operations vtable.

M1.3 requires confidence in two distinct things:

1. the generic `FileStorage` algorithm handles short writes and failed writes
   correctly;
2. the production `SystemFileSystemOps` implementation fails safely when the
   operating system refuses WAL access, and the failure is contained through
   the actual MessageJournal/Router/AMQP path.

These are now tested at their natural boundaries.

## Decision

Do not parameterize `MessageJournal` or `Router` solely to inject a fake
filesystem implementation.

Use a two-layer fault-injection strategy:

- **Generic algorithm tests:** `FileStorage[FailingOps]` unit tests cover
  clean I/O failure and partial-write/torn-tail behaviour.
- **Production integration tests:** Linux `LD_PRELOAD` syscall interposition
  injects EACCES through real file permissions and EROFS through the real
  `pwrite` call. These tests run the actual
  `SystemFileSystemOps → FileStorage → MessageJournal → Router → AMQP service`
  path and verify client-visible failure, unchanged WAL, and continued broker
  health.

The Router-facing generic fake-filesystem seam is therefore retired as an
acceptance requirement. Revisit only if a second production filesystem
provider is introduced or the runtime storage abstraction itself becomes
provider-generic.

## Consequences

- No type-erasure layer or test-only generic parameter is added to Router.
- The production syscall path receives end-to-end fault coverage.
- The integration fault harness is Linux-specific and remains in the Ubuntu
  development CI job.
- Generic partial-write semantics remain covered at the FileStorage unit
  boundary rather than being duplicated through Router.
