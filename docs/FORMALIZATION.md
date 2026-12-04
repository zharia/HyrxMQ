# Hyrx Core Formalisation

**Status:** Initial message, routing, and rejection/requeue models committed; implementation refinement not yet established.

## Purpose

Hyrx Core is the canonical semantic messaging substrate. Its correctness must
not depend on execution topology, transport, protocol adapter, or broker
assembly. Lean makes selected semantic contracts machine-checkable and exposes
underspecified behaviour before it becomes entangled with implementation and
optimisation.

The formalisation is a companion specification for the native Mojo Core. It
does not replace implementation, executable tests, fuzzing, interoperability
tests, benchmarks, or operational qualification.

## Placement and toolchain

The project lives in the formalization/ directory as an independently
buildable Lean 4 Lake project. It intentionally starts with Lean's standard
library only; no Mathlib dependency is justified for the initial finite-state
and list-based semantics.

From the repository root:

    cd formalization
    lake update
    lake build

The pinned compiler is declared in formalization/lean-toolchain.

## Architectural boundary

The formal model describes Hyrx Core semantics only.

- It MUST NOT import or model HyrxMQ as a prerequisite.
- It MUST NOT make AMQP frames or AMQP terminology the canonical message model.
- It MUST NOT make Unix sockets, TCP, shared memory, WebAssembly, or any other
  transport part of the semantic definitions.
- It MUST NOT depend on SCR, ORRERY, simulations, or application-specific
  domains.
- Protocol and transport adapters are mappings to and from the canonical Core
  model, with preservation obligations at those boundaries.

The model is abstract by design. In particular, MessageId is represented as
Nat rather than UInt64; this separates the semantic requirement that an
identity be preserved from the implementation's finite-width allocation and
wraparound policy. The latter requires its own explicit model and proof
obligations before uniqueness can be claimed.

## Initial formalised surface

The formalisation currently defines:

1. Message value: identity, payload bytes, routing key, and headers.
2. Exact-key binding match: a deliberately narrow initial routing relation.
3. Routed message: destination plus the complete canonical message value.
4. Queue state: FIFO ready sequence, unacknowledged message/tag pairs, and
   the next delivery-tag counter.
5. Queue transitions: enqueue, dequeue, and acknowledgement.\n6. Abstract direct, topic, fanout, and headers binding-match relations.\n7. Topic-pattern derivations for literal, single-segment, and zero-or-more-segment matches.\n8. Destination-level route selection and routed-envelope preservation.\n9. Rejection transitions with explicit front/back requeue placement.

The initial proved properties are:

- every routed copy preserves the source message identity;
- every routed copy preserves the complete source message value;
- enqueue increases ready depth by exactly one;
- dequeue returns the head of the ready sequence;
- dequeue records that head message in the unacknowledged collection under
  the allocated tag;
- acknowledgement leaves ready messages and the next-tag counter unchanged;\n- a valid routed envelope preserves the complete canonical message and its ID;\n- direct binding matching is equivalent to routing-key equality;\n- topic-pattern examples establish single-segment, multi-segment, and zero-segment wildcard cases;\n- reject without requeue leaves ready messages unchanged;\n- requeue-at-front and requeue-at-back implement their explicitly selected positions;\n- rejection leaves the next delivery-tag counter unchanged;\n- dequeue uses and increments the abstract natural-number tag counter.

These are proofs about the Lean model. They are not yet proofs that the Mojo
implementation refines the model.

## Explicit exclusions and unresolved semantics

The first model deliberately does not claim:

- unique message IDs across process restart, wraparound, or concurrent writers;
- exactly-once delivery;
- global ordering across queues, consumers, transports, or processes;
- durable delivery or crash recovery;
- bounded memory or resource consumption;
- concurrent mutation safety;
- routing destination deduplication across multiple matching bindings;
- topic wildcards, fanout, headers matching, alternate exchanges, or exchange
  graphs;
- consumer prefetch, cancellation, rejection/requeue ordering, TTL, dead-letter
  routing, or persistence semantics;
- distributed ordering, consensus, or cross-broker transactions.

Where implementation behaviour is more specific than this model, documented
implementation semantics remain the source for the next modelling step; the
formalisation must not silently simplify away observable behaviour.

## Formalisation programme

Each layer requires an explicit semantic definition, proof obligations,
implementation correspondence, and regression tests.

### F0 — Foundational message and queue model

- Message value and identity.
- Binding match and routed-message construction.
- FIFO ready state and delivery-tag transitions.
- Basic preservation and transition theorems.

### F1 — Routing semantics

- Direct, topic, fanout, and headers exchange relations.
- Destination-set semantics and duplicate-binding elimination.
- Alternate-exchange and exchange-to-exchange behaviour where implemented.
- Determinism for fixed topology and input.
- Metadata and payload preservation through fan-out.

### F2 — Delivery and ownership

- Queue ownership across ready, in-flight, unacknowledged, rejected, and
  requeued states.
- Delivery-tag allocation and non-aliasing assumptions.
- Acknowledgement, rejection, multiple-ack, consumer cancellation, and
  requeue order.
- Prefetch and consumer lifecycle invariants.

### F3 — Persistence and recovery

- Journal append/replay state machine.
- Write-ahead ordering.
- Torn-tail and corrupt-record rejection.
- Recovery equivalence and idempotence under stated storage assumptions.

### F4 — Resource and flow-control semantics

- Queue capacity and overflow policy.
- Per-consumer prefetch and backpressure.
- Explicit resource bounds and failure outcomes.
- No hidden unbounded state in the abstract contract.

### F5 — Boundary refinement

- Relate Lean abstract state to Mojo Core state.
- Define abstraction functions and state correspondence.
- Prove each Mojo operation's permitted abstract transition, or identify
  required implementation changes.
- Treat AMQP, UDS, TCP, shared-memory and WASM boundaries as separate
  conformance/refinement obligations.

### F6 — Concurrency and composition

- State actual single-threaded and ownership assumptions precisely.
- Model future concurrent execution explicitly rather than importing
  sequential claims by analogy.
- Prove composition properties only where the composition contract warrants
  them; do not imply distributed guarantees from local proofs.

## Evidence vocabulary

Formalisation status is recorded separately from implementation and test status:

- **MODELLED:** a Lean definition exists.
- **PROVED:** a Lean theorem is checked by the pinned Lean toolchain.
- **REFINEMENT PROVED:** correspondence between the model and implementation
  has been established for the stated operation and assumptions.
- **TESTED:** executable implementation tests pass.
- **QUALIFIED:** the relevant release gate and evidence requirements are met.

A theorem marked PROVED must not be described as an implementation proof unless
its refinement obligation is also discharged.

## Change discipline

- Keep definitions small, total, and explicit.
- State assumptions in theorem signatures; do not bury them in prose.
- Prefer counterexamples and narrowed claims over vacuous theorems.
- Do not introduce axioms, sorry, or untrusted proof shortcuts into accepted
  formalisation modules.
- Every semantic change must identify affected theorems and implementation
  tests.
- Keep the Lean project independently buildable and include it in CI.
- Update this document when model scope, proof status, or assumptions change.
