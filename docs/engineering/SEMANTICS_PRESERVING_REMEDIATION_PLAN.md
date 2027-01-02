# Hyrx Core — Semantics-Preserving Defect Remediation Plan

**Status:** Proposed plan; no implementation change is implied.
**Scope:** Hyrx Core and defects at its adapter/product boundaries.

## Objective

Correct the defects and operational gaps recorded in the ownership/memory, routing and bounded-resource audits without accidentally changing canonical messaging semantics. Existing behaviour remains the compatibility baseline until a defect is confirmed and a reviewed decision authorises a change.

## Invariants

1. Core remains protocol- and broker-independent.
2. Messages own their payload and envelope; queued payload cannot be mutated through aliases.
3. Queue ownership persists through delivery until acknowledgement, rejection or an explicitly specified lifecycle operation.
4. Delivery tokens are claims, not transfer of queued message bytes.
5. Fan-out destinations remain independently owned and isolated.
6. Message identity, routing key and headers are preserved through routing.
7. Reject/requeue remains copy-free; ordering is not changed without a decision.
8. Adapters translate to Core semantics and do not redefine them.
9. Performance work must preserve lifetime, isolation, ordering, delivery and error guarantees.
10. Hyrx++ computational-object ownership and access remain separate from Core message ownership.

## Remediation classification

### Correctable without changing messaging semantics

| Finding | Work | Proof |
|---|---|---|
| Incomplete copy/allocation accounting | Instrument bytes/copies per message, allocations, pool reuse, queue-retained and unacked bytes, and fan-out amplification | Controlled workload reconciliation |
| Resource-governance gaps | Add configurable bounds for payload size, queue/exchange/binding/consumer counts, unacked deliveries and retained bytes | Boundary and recovery tests; policy opt-in until approved |
| Unregister cleanup | Verify and pin documented requeue of unacked deliveries; ensure no message is stranded | Unregister/redelivery tests with order and delivery-count assertions |
| BufferPool status | Document accurately: wired into Router, optional, disabled by default because measured throughput showed no benefit | Source/call-site and benchmark verification |
| Documentation drift | Mark dated state/gate reports historical; make MEMORY_MODEL the current ownership summary | Cross-document consistency review |
| Ownership ledger | Maintain a single trace of moves, copies, reads and reclamation | Audit against source and tests |

### Requires an explicit semantic decision

| Defect | Required treatment |
|---|---|
| D3: enqueue-at-capacity consumes/destroys caller message | Define ownership on failure. Preserve legacy wrapper or version the API; never silently change the consuming parameter contract |
| D4: unroutable publish destroys source and only reports routed=0 | Specify returned outcome, ownership and optional/mandatory return behaviour; map at adapter boundary |
| D5/D6: unknown tag returns empty snapshot and errors are inconsistent | Define error taxonomy; distinguish valid empty payload from missing delivery; migrate through compatibility wrappers |
| D7: queue deletion discards pending/unacked messages despite drain documentation | Define deletion modes and explicit drain result; specify adapter mapping |
| D8: consumer unregister may strand unacked messages | Verify current implementation; apply intended requeue policy with order and delivery-count tests |
| D9: reject requeues to tail rather than AMQP-compatible near-head | RESOLVED BY DECISION 0008: native Core uses a dedicated priority FIFO; exact-head tests and broker recovery qualification are mandatory before release |
| D10: headers exchange is a stub | Specify all/any, typing and absent-header behaviour before enabling |
| D11: durable flag is dead/discarded | Remove unsupported claim or define and implement a separate durability contract |
| Implicit resource-limit outcomes | Define reject/backpressure/block policy per limit; preserve existing defaults until approved |

## Sequence

### Stage 0 — Baseline
Inspect current main source, tests and call sites; classify each finding as confirmed, fixed, superseded or not reproduced. Dated audits are evidence, not assumed live truth. Capture tests for publish, route, enqueue, consume, read, ack, reject, unregister and delete.

**Exit:** reviewed baseline and no source/test/documentation disagreement.

### Stage 1 — Documentation and instrumentation
Reconcile BufferPool status and the copy ledger. Add metrics without changing return values, ownership or scheduling. Keep the pool off by default unless repeatable measurements justify enabling it.

**Exit:** metrics reconcile for single-destination, fan-out, read, ack and reject workloads.

### Stage 2 — Non-semantic hardening
Add resource accounting and configurable bounds; make limit events observable; verify cleanup and unregister behaviour. New producer-visible limit policies remain opt-in pending approval.

**Exit:** deterministic boundary/recovery tests and no accounting drift.

### Stage 3 — Semantic decisions
Resolve D3–D11 individually in reviewed decision records. Each must state current and intended behaviour, ownership on success/failure, ordering, errors, adapter mapping, compatibility and test vectors. Implement only after approval.

**Exit:** every changed observable behaviour has a decision, migration/compatibility statement and regression suite.

### Stage 4 — Performance
Optimise only measured costs. Any shared immutable backing or leased-read API must be additive and explicit; BufferSnapshot must remain an owned snapshot. Preserve destination isolation and queue ownership.

**Exit:** reproducible gain with invariant and failure tests passing.

## Copy and ownership baseline

- Single eligible destination: message may be moved without payload copy.
- Fan-out: one independently owned message per destination; copies are expected under this contract.
- Consumer read: owned BufferSnapshot while the queue retains its message.
- Ack: releases queue-owned message.
- Reject: moves the same queue-owned message back to pending; no payload copy.

A shared immutable payload or scoped-read facility may be evaluated separately with explicit lifetime, reclamation and concurrency guarantees. It is not required for Hyrx++ provider-level computational-data access.

## Acceptance gates

- Existing semantic tests pass, or a reviewed decision updates the contract.
- Tests cover success, failure, limits, concurrency and recovery.
- Message fate on every failure is documented.
- Empty payload is distinguishable from missing delivery.
- Fan-out metadata and isolation remain intact.
- Ordering/redelivery are pinned.
- Resource counters reconcile after ack, reject, delete and unregister.
- Benchmarks identify revision, environment and workload.
- README, state, memory model and gate reports agree.

## Hyrx++ boundary

Core messages remain owned messaging values. Hyrx++ adds a distinct computational-object model: identity, descriptors, access grants, provider resolution, leases, readiness, synchronisation and reclamation. Message acknowledgement does not release a computational object; a Core payload snapshot is not a computational-memory handle.

**Strategic rule:** harden Hyrx Core as a dependable messaging engine. Do not turn it into a GPU/shared-memory object runtime to pursue a universal zero-copy claim.
