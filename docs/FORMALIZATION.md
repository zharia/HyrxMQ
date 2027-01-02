# Hyrx Core Formalisation

**Status:** Lean 4 model and CI build are in place. Theorems currently establish properties of the abstract model only; refinement of the Mojo implementation is not established.

## Purpose

Hyrx Core is the canonical semantic messaging substrate. Its correctness must not depend on execution topology, transport, protocol adapter, or broker assembly.

Lean is used to make selected semantic contracts machine-checkable and to expose underspecified behaviour before it becomes entangled with implementation and optimisation. It complements implementation tests, fuzzing, interoperability tests, benchmarks, and operational qualification.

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

### Delivery and ownership — `Hyrx.Core.Delivery` and `Hyrx.Core.Invariants`

- Rejection with discard or requeue.
- Explicit front/back requeue placement.
- A validity predicate, `CanReject`, requiring the tag/message pair to be present in the unacknowledged collection.
- Partial protocol operations, `acknowledgeValid` and `rejectValid`: unknown acknowledgement tags and invalid rejection pairs yield `none`, not a state transition.
- Exact post-state membership characterisations: acknowledgement and rejection retain precisely the original unacknowledged entries whose tags differ from the target; all nonmatching entries are preserved.
- Under `QueueInvariant`, at most one outstanding entry carries a tag. Presence plus this uniqueness result establishes that valid acknowledgement/rejection targets exactly one outstanding delivery, with no collateral removal.
- Dequeue's use and increment of the abstract natural-number tag counter.
- `QueueInvariant`: outstanding delivery tags are unique and each is strictly below the next allocation counter.
- Enqueue preserves the invariant because it leaves outstanding deliveries and the allocation counter unchanged. Acknowledgement and rejection preserve it because they filter outstanding deliveries without altering the counter. Dequeue's abstract state update also preserves it: the allocated tag is fresh, and the counter advances beyond the newly outstanding tag.

The raw acknowledgement and rejection transformers remain total filters; the valid wrappers make the protocol operations partial. Under `QueueInvariant`, the tag filter removes exactly one matching outstanding delivery because the target tag is unique. The model does not yet prove correspondence with the Mojo implementation.

## Current theorem scope

The current Lean build checks properties including:

- routing values preserve message identity and complete message value;
- direct binding matching is equivalent to routing-key equality;
- selected topic-pattern examples match their intended keys;
- rejection without requeue leaves the ready sequence unchanged;
- front/back requeue place the supplied message at the specified position;
- rejection leaves the next-tag counter unchanged;
- dequeue uses the current next-tag value and advances it by one;
- acknowledgement and rejection preserve tag uniqueness and counter freshness, assuming the incoming state satisfies `QueueInvariant`;
- valid acknowledgement and rejection are partial operations: invalid/unknown targets produce no state transition;
- post-state membership characterisations prove that only the target tag is removed and every nonmatching outstanding entry survives;
- `QueueInvariant` proves that a present target tag identifies a unique outstanding delivery;
- an invariant-satisfying queue's next tag is absent from its outstanding tag set;
- appending a fresh delivery while incrementing the counter preserves `QueueInvariant`;
- enqueue preserves `QueueInvariant`.

These are proofs about definitions in the Lean model. They are not implementation proofs, and some are definitional preservation properties rather than deep algorithmic results.

## Known implementation refinement issue

The current implementation documentation in `docs/CORE_ENGINE.md` records a fan-out defect: the copy path drops message ID and headers. That behaviour violates the complete-message-preservation obligation represented by the formal routing model.

The implementation must be corrected and a refinement/conformance argument added before fan-out can be considered formally aligned. The model does not erase or excuse the known defect.

## Explicit exclusions and open obligations

The current formalisation does not establish:

- uniqueness of message IDs across process restart, wraparound, or concurrent writers;
- that every constructible queue state is reachable or invariant-satisfying;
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

Finite-width implementation wraparound must be modelled separately from the abstract Nat counter.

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
- Prove invariant preservation for enqueue and all delivery transitions.
- Valid acknowledgement and rejection as partial, single-delivery operations.
- Implementation refinement of acknowledgement/rejection.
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

### Queue policy — `Hyrx.Core.Policies`

- Explicit admission outcomes: reject, accept, and accept with drop-head.
- Capacity and configured maximum-length policy are represented separately.
- The model counts ready and unacknowledged messages for admission.
- TTL zero disables expiry; otherwise expiry occurs when elapsed monotonic age
  reaches the configured TTL.
- Expiry is monotone with respect to the observed clock, and requeue retains
  the original enqueue timestamp.

These definitions are semantic reference contracts. The native queue has
implementation-specific admission and victim-selection details; equivalence at
boundary cases (especially capacity versus max-length precedence and
unacknowledged messages) remains a refinement obligation.

### Consumer demand — `Hyrx.Core.Consumers`

- Prefetch zero means unlimited.
- Finite prefetch blocks delivery when active deliveries reach the limit.
- Delivery claim is partial and increments active count only when capacity is
  available.
- Resolution decrements active count with zero-clamping.
- The finite-prefetch bound is preserved by successful claim and resolution.

The model captures the current simple consumer counter. It does not yet model
consumer cancellation, channel/session scope, multiple consumers sharing one
queue, or reconciliation of orphaned unacknowledged deliveries.

### Persistence lifecycle — `Hyrx.Core.Persistence`

- Journal sequence is modelled as the durable message identity, distinct from
  transient delivery tags.
- ACK and REMOVE are terminal outcomes.
- REDELIVER increments a redelivery counter without resolving the message.
- Terminal message state is absorbing; a stale later tombstone cannot revive it.

This is a per-message lifecycle model, not a complete WAL parser/replay proof.
Record framing, CRC validation, sequence allocation, write-ahead ordering,
recovery materialisation, and filesystem durability remain separate obligations.

### Queue lifecycle — `Hyrx.Core.QueueLifecycle`

- Purge clears pending/ready messages while preserving unacknowledged deliveries
  and the delivery-tag counter.
- Delete is a separate terminal lifecycle operation that clears ready and
  unacknowledged state.
- Drop-head removes only the oldest ready message.
- The native reject operation is modelled as near-head priority requeue. The model
  proves single-message prepend and bulk-batch order preservation; implementation
  refinement is tracked by decision 0008 and the exact-head queue regression suite.

### Transport flow control — `Hyrx.Core.FlowControl`

- Send eligibility is determined by a positive send window.
- Sending subtracts bytes and marks the window blocked at zero or below.
- A positive remote window adjustment unblocks the sender.
- Receive-window accounting, grants, and reset are explicit transitions.

This models the TCP transport's byte-window mechanism, not a generic guarantee
that all transports share the same flow-control protocol.

### Resource bounds — `Hyrx.Core.ResourceBounds`

- Pooled buffer creation and in-use counts are bounded by the configured pool
  limit.
- Pool exhaustion yields a direct-allocation fallback and does not change
  messaging admission semantics.
- Releasing a direct buffer does not alter pooled accounting.

The abstraction does not yet model size classes, pooled byte-capacity bounds,
buffer origin tags, duplicate release, or Mojo destruction semantics.

### Exchange topology — `Hyrx.Core.Topology`

- Exchange-to-exchange and exchange-to-queue targets are distinct.
- Expansion state carries an explicit remaining-hop budget.
- A visited-exchange set prevents repeated traversal of a cycle.
- Queue destinations are represented as a set, so duplicate matching bindings
  cannot create duplicate semantic destinations.
- Entering an exchange marks it visited and consumes one hop; an exhausted
  budget or repeated exchange is rejected.

This is an abstract bounded traversal contract. It does not yet prove the
Mojo router's _expand_chain implementation, the exact hop-boundary convention,
alternate-exchange fallback, mandatory-return behaviour, or deterministic
destination ordering.

