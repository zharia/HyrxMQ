# Hyrx Core formalisation

This directory contains the independent Lean 4 model for selected Hyrx Core
message, routing, and queue-delivery semantics.

## Modules

- `Hyrx/Core/Model.lean` — message values, queue state, enqueue/dequeue/ack.
- `Hyrx/Core/Routing.lean` — exchange matching relations, topic-pattern
  derivations, destination selection, and routed-envelope preservation.
- `Hyrx/Core/Delivery.lean` — rejection, requeue placement, and tag-counter
  properties.
- `Hyrx/Core/Policies.lean` — bounded queue admission, overflow policy, and TTL.
- `Hyrx/Core/Consumers.lean` — consumer demand and prefetch accounting.
- `Hyrx/Core/Persistence.lean` — durable-message journal lifecycle semantics.
- `Hyrx/Core/QueueLifecycle.lean` — purge, delete, drop-head, and priority-FIFO requeue.
- `Hyrx/Core/FlowControl.lean` — TCP byte-window state transitions.
- `Hyrx/Core/ResourceBounds.lean` — bounded pooled-buffer accounting.
- `Hyrx/Core/Topology.lean` — bounded exchange-graph traversal and destination-set semantics.
- `Hyrx.lean` — aggregate import module.

## Build

From this directory:

    lake update
    lake build

The compiler version is pinned in `lean-toolchain`. The project currently uses
Lean's standard library only and has no Mathlib dependency.

See `../docs/FORMALIZATION.md` for semantic scope, explicit exclusions,
known implementation gaps, proof-status vocabulary, and the refinement plan.

The theorems establish properties of the abstract Lean model. They do not yet
establish that the Mojo implementation refines that model. Persistence/journal
lifecycle semantics are part of the HyrxMQ broker's supported capability set,
but the formal model alone does not prove implementation correctness or a
particular durability guarantee. Backend-specific claims require executable
qualification. HyrxWASM embedded execution remains in-memory-only. See
`../docs/PROJECT_MANDATE.md` and the source component map.
