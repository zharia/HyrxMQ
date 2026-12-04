# Hyrx Core Formalisation

**Status:** Lean 4 model and CI build are in place. Theorems currently establish properties of the abstract model only; refinement of the Mojo implementation is not established.

## Purpose

Hyrx Core is the canonical semantic messaging substrate. Its correctness must not depend on execution topology, transport, protocol adapter, or broker assembly.

Lean is used to make selected semantic contracts machine-checkable and to expose underspecified behaviour before it becomes entangled with implementation and optimisation. It complements—rather than replaces—implementation tests, fuzzing, interoperability tests, benchmarks, and operational qualification.

## Project and build

The independent Lean 4 Lake project lives in `formalization/`. It uses Lean's standard library only; Mathlib is not currently required.

From the repository root:

    cd formalization
    lake update
    lake build

The compiler is pinned in `formalization/lean-toolchain`. CI builds the formalisation when its sources or this specification change.

## Architectural boundary

The formal model describes Hyrx Core semantics only.

- It MUST NOT require HyrxMQ as a prerequisite.
- AMQP frames and AMQP terminology MUST NOT become the canonical message model.
- Unix sockets, TCP, shared memory, WebAssembly, and other transports are boundary mappings, not semantic foundations.
- It MUST NOT depend on SCR, ORRERY, or application-specific domains.
- Protocol and transport adapters incur preservation/refinement obligations against the canonical Core model.

The abstract `MessageId` is `Nat`, not the implementation's finite-width identifier. This separates identity preservation from allocation, restart, concurrency, and wraparound policy.

## Current formalised surface

### Message and queue model — `Hyrx.Core.Model`

- Canonical message value: identity, payload bytes, routing key, and headers.
- Exact-key binding match and routed-message value.
- Queue state: FIFO ready sequence, unacknowledged tag/message pairs, and next-tag counter.
- Enqueue, dequeue, and acknowledgement transitions.

Theorems establish message preservation through the abstract route value, enqueue depth, FIFO dequeue, recording the dequeued message as unacknowledged, and the limited state effects of acknowledgement.

### Routing model — `Hyrx.Core.Routing`

- Abstract exchange kinds: direct, topic, fanout, and headers.
- Topic pattern segments: literal, one segment, and zero or more segments.
- A finite derivation relation for topic matching.
- Header conditions as exact string name/value pairs, with all/any modes.
- Destination-level `RoutesTo` relation: whether a destination is selected by at least one matching binding.
- Routed-envelope validity requires the complete canonical message value to be preserved.

The topic examples prove selected derivations, not a total executable topic-matching algorithm. The destination relation is set-like at the semantic level; it does not yet prove that the native router emits each destination exactly once.

### Rejection and requeue — `Hyrx.Core.Delivery`

- Rejection with discard or requeue.
- Explicit front/back requeue placement.
- A validity predicate, `CanReject`, requiring the tag/message pair to be present in the unacknowledged collection.
- Dequeue's use and increment of the abstract natural-number tag counter.

The requeue position is a parameter rather than a claim about the native implementation. The rejection transformer is total; callers must satisfy `CanReject` for a valid transition.

## Current theorem scope

The current Lean build checks the following kinds of properties:

- routing values preserve message identity and complete message value;
- direct binding matching is equivalent to routing-key equality;
- selected topic-pattern examples match their intended keys;
- rejection without requeue leaves the ready sequence unchanged;
- front/back requeue place the supplied message at the specified position;
- rejection leaves the next-tag counter unchanged;
- dequeue uses the current next-tag value and advances it by one.

These are proofs about definitions in the Lean model. They are not implementation proofs, and some are definitional preservation properties rather than deep algorithmic results.

## Known implementation refinement issue

The current implementation documentation in `docs/CORE_ENGINE.md` records a fan-out defect: the copy path drops message ID and headers. That behaviour violates the complete-message-preservation obligation represented by the formal routing model.

The implementation must be corrected and a refinement/conformance argument added before fan-out can be considered formally aligned. The model does not erase or excuse the known defect.

## Explicit exclusions and open obligations

The current formalisation does not establish:

- unique message IDs across process restart, wraparound, or concurrent writers;
- uniqueness of delivery tags in all reachable queue states;
- exactly-once delivery;
- global or distributed ordering;
- durability, crash recovery, or persistence correctness;
- bounded memory or resource consumption;
- concurrent mutation safety;
- executable routing-index correctness or exactly-one delivery per destination;
- AMQP header value typing/coercion;
- alternate exchanges or exchange-to-exchange graphs;
- exact native rejection/requeue ordering;
- multiple acknowledgement, consumer cancellation, prefetch, TTL, or dead-letter behaviour;
- cross-broker transactions, consensus, or distributed guarantees.

The current rejection function filters all unacknowledged entries with the supplied tag. Correct one-delivery semantics therefore depend on a tag-uniqueness invariant that has not yet been proved. Finite-width implementation wraparound must be modelled separately from the abstract Nat counter.

## Formalisation programme

Each phase requires explicit definitions, proof obligations, implementation correspondence, and regression tests.

### F0 — Foundational message and queue model

- Message value and identity.
- FIFO ready state and delivery-tag transitions.
- Basic preservation and transition theorems.

### F1 — Routing semantics

- Complete direct, topic, fanout, and headers matching.
- Executable topic matcher correctness against the inductive relation.
- Destination deduplication and deterministic output ordering.
- Alternate exchanges and exchange graphs where implemented.
- Fan-out metadata/payload preservation.
- Refinement of the Mojo routing algorithm to the abstract relation.

### F2 — Delivery and ownership

- Reachable-state queue invariants and unique delivery tags.
- Acknowledgement and rejection refinement.
- Native requeue ordering.
- Multiple-ack, cancellation, prefetch, and consumer lifecycle.

### F3 — Persistence and recovery

- Journal append/replay state machine.
- Write-ahead ordering, torn-tail and corrupt-record handling.
- Recovery equivalence and idempotence under stated storage assumptions.

### F4 — Resource and flow control

- Queue capacity and overflow policy.
- Per-consumer prefetch and backpressure.
- Explicit resource bounds and failure outcomes.

### F5 — Boundary refinement

- Abstraction functions between Lean state and Mojo Core state.
- Operation-by-operation state correspondence.
- Separate conformance obligations for AMQP, UDS, TCP, shared memory, and WASM.

### F6 — Concurrency and composition

- Explicit execution and ownership assumptions.
- Model concurrent transitions before making concurrent correctness claims.
- Prove composition properties only where the contract warrants them.

## Evidence vocabulary

- **MODELLED:** a Lean definition exists.
- **PROVED:** a theorem is checked by the pinned Lean toolchain.
- **REFINEMENT PROVED:** the stated implementation operation corresponds to the model under stated assumptions.
- **TESTED:** executable implementation tests pass.
- **QUALIFIED:** the release gate and evidence requirements are met.

A theorem marked PROVED MUST NOT be represented as an implementation proof unless its refinement obligation is also discharged.

## Change discipline

- Keep definitions small, total, and explicit.
- State assumptions in theorem signatures.
- Prefer counterexamples and narrowed claims over vacuous theorems.
- Do not introduce axioms, `sorry`, or untrusted proof shortcuts into accepted modules.
- Every semantic change must identify affected theorems and implementation tests.
- Keep the project independently buildable and in CI.
