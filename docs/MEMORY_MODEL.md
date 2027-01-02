**Reconciliation note (2026-12-04):** The earlier claim that BufferPool had no production call site is superseded. The later engineering records describe it as wired into Router, optional and disabled by default after no measured throughput benefit. See [the semantics-preserving remediation plan](engineering/SEMANTICS_PRESERVING_REMEDIATION_PLAN.md). Historical audit entries below must be checked against current source/tests before being treated as live status.

# Memory and Ownership Model

## Goals

- predictable lifetimes
- low allocation rate
- minimal copying
- cache locality
- bounded memory
- safe concurrent ownership transfer

Mojo's ownership and lifetime model is particularly relevant to this design.

## Proposed primitives

The implementation should investigate:

- `Buffer` — implemented (`src/hyrx/core/buffer.mojo`)
- `BufferSnapshot` — implemented (`src/hyrx/core/buffer_snapshot.mojo`); renamed
  from `BufferView` on 2026-09-08 because the old name claimed a borrowed view
  while the type COPIES bytes (see "§22 probe" below)
- `BufferChain` — not implemented
- `BufferPool` — implemented (`src/hyrx/core/buffer_pool.mojo`) and wired into Router behind optional configuration; disabled by default because recorded benchmarks showed no throughput benefit. Verify current source and benchmark revision before treating this as a live measurement.
- slab allocator — partially, via `BufferPool`
- arena, ring buffer, segment — not implemented
- message envelope — implemented (`Message`/`Envelope`, `src/hyrx/core/message.mojo`)
- reference/view types with explicit lifetime rules — NOT implemented; there is
  currently no borrowed-view type at all, only owned copies

Names are provisional; semantics are normative.

## Copy policy

Every copy on a hot path must have a reason.

Instrumentation should expose:

- bytes copied/message
- copies/message
- allocations/message
- deallocations/message
- pooled reuse rate

## Ownership transitions

Normative intent below; the as-built trace (all stages, with owners, moves,
copies and reclaim points) is in "§5 Message lifecycle ownership trace" at the
end of this file.

Document ownership transitions for:

1. producer creates/acquires payload
2. routing acquires delivery ownership
3. queue owns pending delivery
4. consumer receives ownership/view
5. acknowledgement releases/reclaims resources

## Safety rule

Do not bypass Mojo's ownership/lifetime system with unsafe aliases unless the performance benefit is demonstrated and the lifetime contract is formally documented and tested.

## Resource exhaustion

All pools and queues must have explicit capacity behavior.

Exhaustion must result in one of:

- backpressure
- rejection
- blocking where explicitly configured
- controlled failure

Never uncontrolled memory growth.

---

# Audit record — 2026-09-08 (§5 lifecycle, §22 BufferView, §6 routing, §7 bounds)

Single-author pass over `src/hyrx/core/**` and `tests/phase1`, `tests/phase2`.
All claims below were read out of the code and, where marked *probe*, executed.

## §5 Message lifecycle ownership trace

Stages: producer → create → route → queue → consumer → delivery → ack/nack/reject → release.
Words are literal: **moved** = Mojo ownership transfer (`^`), **copied** = bytes duplicated,
**borrowed** = read-only access with a lifetime tie, **destroyed** = value leaves scope.

| # | Stage (code) | Payload owner | Metadata owner | Ownership event | Bytes | Immutability | Reclaim |
|---|---|---|---|---|---|---|---|
| 0 | Producer builds `Buffer` (`buffer.mojo:29`) | producer's `Buffer` | producer's `Envelope` (`message.mojo:36`) | allocation | fresh | none yet | producer scope |
| 1 | `Message(env, payload)` (`message.mojo:65`) | **moved** into `Message` | **moved** into `Message` | transfer | none | payload mutable only through the producer's `Buffer` handle, which no longer exists | — |
| 2 | `Router.publish(msg, ex)` entry (`router.mojo:126`) | **moved** into `publish` (param is `var msg`) | same | transfer | none | producer can no longer touch it; `msg` is destroyed at the end of publish | step 8 |
| 3 | `Exchange.match(key)` (`exchange.mojo:175`) | unchanged (`Message` still owned by publish) | unchanged | none — routing key **read** | key string copied | — | — |
| 4 | Per-destination clone (`router.mojo:167-179`) | **copied once** per destination via `Message.payload_copy()` → `Buffer.from_buffer_copy()` (`buffer.mojo`), a single append pass at the source's logical size (no intermediate `BufferSnapshot` + byte-loop + `resize` zero-fill). The single-eligible-queue path transfers the source `Message` directly via `Queue.enqueue_prechecked` (`router.mojo:159-165`) — **zero copies** | **preserved**: `Envelope(msg.message_id(), msg.routing_key(), msg.headers())` keeps the publisher's id and header map (headers is an independent copy). Read-back via `Queue.read_message_id`/`read_headers` and `Router.read_message_id`/`read_headers` (`queue.mojo:148/154`, `router.mojo:301/308`) | new `Message` per destination; one owned message on the move path | 1 copy of every byte per destination (0 on the single-dest move) | clone becomes immutable once enqueued | — |
| 5 | `Queue.enqueue(msg)` (`queue.mojo:81`) | **moved** into `Queue._inbox` | moved with it | transfer | none | **immutability point**: from here on no API can mutate the queued bytes (`Queue` exposes only `read_*`; `Message` exposes no mutating payload accessor). The only field that changes is `delivery_count` | step 9 or 10 |
| 5b | `enqueue` refused (capacity) (`queue.mojo:85-87`) | the destination's copy is **destroyed** | destroyed | none | the copy's bytes are freed | — | immediately |
| 6 | `Queue.dequeue()` (`queue.mojo:91`) | **moved** `_outbox` → `_unacked[tag]` — the Queue still owns it | same | internal move | none | still immutable | step 8 |
| 7 | `consume` returns `Delivery` (`queue.mojo:36`) | Queue (unchanged) | Queue | **no transfer**: `Delivery` carries only a `UInt64` tag | none | — | — |
| 8 | Consumer reads: `Router.read_payload` → `Queue.read_payload` → `Message.payload()` (`router.mojo:274`, `queue.mojo:107`, `message.mojo:82`) | bytes **copied** into a `BufferSnapshot` returned to the caller; caller owns that copy | routing key **copied** (`Queue.read_routing_key`) | none for the message | +1 copy of the payload per read (per consumer) | the snapshot is a frozen point-in-time copy: it survives ack, reject and queue deletion | consumer scope |
| 9 | `acknowledge` (`queue.mojo:129`) | **moved** out of `_unacked` into a local, then **destroyed** at scope end → payload freed | destroyed | release | none | — | **reclaim point** |
| 10 | `reject` (`queue.mojo:136`) | **moved** `_unacked` → `_inbox` (TAIL) | same | internal move | **none** — no re-copy on redelivery | unchanged | deferred to a later ack |
| 11 | Redelivery (`queue.mojo:91` again) | same `Message` object, `delivery_count` incremented (probe: 2 after one reject) | same | internal move | none | — | — |
| 12 | Disconnect | **N/A** — the core is single-node and has no connection/session lifetime. The closest event, `Router.unregister_consumer` (`router.mojo:204`), drops only the `Consumer` value and leaves its unacked `Message`s owned by the Queue forever (defect D8) | — | — | — | orphan reclaim only if someone presents the tag |

### Per-stage answers required by audit §5

- **Fate on failed delivery (destination full)**: only that destination's copy is destroyed;
  other destinations keep theirs; `publish` reports the smaller count (`router.mojo:182-184`).
- **Fate on unroutable publish**: no copy is ever made; the source `Message` is destroyed by the
  `publish` call; the only signal is `routed == 0` (defect D4).
- **Fate on redelivery**: no re-allocation, no re-copy — the Queue's own `Message` is moved back
  into the pending set, so `delivery_count` accumulates on the same bytes.
- **Multiple consumers on one queue**: there is ONE shared cursor. Each consumer gets a distinct
  `Delivery` tag and each `read_payload` call makes a distinct copy; two consumers never share a
  payload object, and neither can see the other's reads.
- **Multiple queues (fan-out)**: fully independent owned copies; acking/rejecting in queue A has
  no effect on queue B's copy (asserted in `tests/phase2/routing_matrix_test.mojo`).

## §22 probe: `BufferView` claimed "non-owning view" but COPIED

Empirical probe (`/tmp/opencode/bv_probe.mojo`, run
`pixi run mojo run -I src -I vendor/flare`):

```
after origin mutation:          view = 16 17 18 19   (origin set to 0xFF)
after origin move/drop:  size=2  view2 = 170 187
to_bytes:                       170 187
```

- Mutating the origin after `as_view()` did NOT change the view → snapshot, not aliasing.
- Reading the view after the origin `Buffer` was moved into a consuming function and destroyed
  still returned the original bytes → the view **owns** its allocation; it is not dangling and
  never was a borrowed pointer.
- Root cause: `BufferView` stored `var _data: List[UInt8]` (an owned list), and
  `Buffer.as_view()` copied every byte into it. The file header ("Non-owning reference…",
  "never allocates or frees", "borrows from an existing allocation") was false.

**Decision — rename, not doc-patch.** A type that owns a copy must not be called a *view*, and
"non-owning" was asserted in prose that no test pinned. Chosen name: **`BufferSnapshot`**
(it says what it is and matches the `Buffer` family; `PayloadSnapshot` would have been wrong —
the type is byte-generic and also used for empty reads and non-payload callers).

Applied 2026-09-08:

| Change | Sites |
|---|---|
| `struct BufferView` → `struct BufferSnapshot` | 1 definition |
| file `src/hyrx/core/buffer_view.mojo` → `buffer_snapshot.mojo` | 1 file |
| `hyrx.core.buffer_view` → `hyrx.core.buffer_snapshot` (imports) | 6 (buffer, message, queue, router, embedded/api, tests/phase1/buffer_test) |
| Type mentioned in signatures/docs | 8 (`Buffer.as_view`, `Message.payload`, `Queue.read_payload`, `Router.read_payload`, `Hyrx.read_payload`, comments in router + buffer) |
| `Buffer.as_view()` → `Buffer.snapshot()` (a method named `as_view` returning a copy is the same lie) | 3 (buffer.mojo def, message.mojo call, tests/phase1/buffer_test.mojo ×2) |
| Truthful copy/snapshot wording written into buffer, message, queue, router, embedded docs | 5 files |
| No changes required in `src/hyrx/amqp/**`, `src/hyrx/transport/**`, `src/hyrxmq/**` — they never named the type | 0 |

`grep -rn "BufferView\|buffer_view" src/ tests/` → no residual references.

Regression guard added: `test_snapshot_survives_origin_mutation`,
`test_snapshot_survives_origin_destruction`, `test_to_bytes_is_second_copy`
(`tests/phase1/buffer_test.mojo`) — the probe is now part of the suite.

## §6 routing outcome matrix (executable form: `tests/phase2/routing_matrix_test.mojo`)

| Case | Observed outcome | Bytes/ownership |
|---|---|---|
| 1 pub → 1 queue (direct, exact key) | `routed == 1`, one claim | payload copied per destination |
| 1 pub → N queues (fanout) | `routed == N`; `messages_routed += N` | N **independent owned copies** |
| N pub → 1 queue | FIFO preserved (`0x50..0x53` order) | N owned messages |
| N pub → N queues | full cross product; `routed == N` each publish | N×M owned copies |
| M consumers → 1 queue | **pull-by-call**: `consume(cid)` pops the queue head for whoever asks. No round-robin, no fairness, no per-consumer partition — one polling consumer drains everything. Per-consumer `prefetch` is the only gate (`prefetch=0` ⇒ unlimited) | one shared cursor; +1 copy per `read_payload` |
| Unroutable publish | `routed == 0`, source `Message` destroyed, no raise | nothing copied |
| Unknown exchange | `routed == 0`, no raise | nothing copied |
| Binding to missing queue/exchange | `bind_queue` returns `False` | — |
| Multiple matching bindings, different queues | one copy each | owned copies |
| Multiple matching bindings, SAME queue | **FIXED**: one copy (was 2 — see defect list) | one owned copy |
| Duplicate binding (same queue+key) | idempotent: stored once, routed once | one owned copy |
| Unbind | exact `(queue,key)` removal → unroutable | — |
| headers exchange | matches everything (stub) | — |

## §7 Bounded-resource matrix (executable form: `tests/phase2/bounded_resource_test.mojo`)

| Resource | Limit? | Enforced? | Producer-visible | Consumer-visible | Message fate | Recovery |
|---|---|---|---|---|---|---|
| Queue depth | `QueueConfig._capacity` | **yes**, against `inbox+outbox+unacked` | `publish` returns a lower count; `Queue.enqueue` returns `False`; no raise | no | the per-destination copy is **destroyed** | ack/reject frees a slot |
| Message size | none in core | **NO** — not bounded | none | none | accepted regardless of bytes | n/a |
| Bytes per queue | none | **NO** — capacity counts messages, not bytes; fan-out costs ~2 copies/destination + 1 more per payload read | none | none | — | n/a |
| Unacked total | none (only queue capacity indirectly) | **NO** (probe: 500 unacked parked) | none | none | parked forever if the consumer vanishes | only an `acknowledge`/`reject` with the right tag |
| Per-consumer unacked | `Consumer._prefetch` | **yes**; `prefetch=0` means unlimited | — | `consume()` returns `None` — **same value as "queue empty"** | — | ack frees a slot |
| Consumers | none | **NO** (probe: 300 registered) | — | — | — | `unregister_consumer` (does not reclaim unacked) |
| Queues | none | **NO** (probe: 300 declared) | — | — | `delete_queue` destroys all of them | n/a |
| Exchanges | none | **NO** (probe: 300) | — | — | — | `delete_exchange` |
| Bindings/exchange | none | **NO** (probe: 500) | — | — | — | `unbind_queue` |
| Unknown delivery tag | n/a | `read_payload` → empty snapshot; `ack`/`reject` → `False` | — | indistinguishable from an empty payload | — | n/a |
| BufferPool slabs | `max_slabs` | enforced **inside the pool only** — the pool is off the message path | no | no | n/a | n/a |

Audit §7 conclusion: only **queue depth** and **per-consumer prefetch** are enforced, and both
fail *implicitly* — silent drop with a count as the only trace, and `None` that cannot be
distinguished from "empty". `MEMORY_MODEL.md` §"Resource exhaustion" requires backpressure,
rejection, configured blocking or controlled failure. None of the three exhaustion paths
(queue full, payload too large, unacked parked) currently raises or blocks. That is a design
gap, reported here rather than silently redefined: changing it changes producer-observable
semantics and needs its own decision record.

## Reported defects (found, NOT fixed here)

| ID | Location | Defect | Why not fixed |
|---|---|---|---|
| D1 | `src/hyrx/core/router.mojo:163-169` | ~~Fan-out built each destination envelope with `MessageID(0)` and an empty headers `Dict`: the published message's id and headers were **discarded**, silently.~~ **FIXED in increment 0004 (WP-A):** `Router.publish` now builds `Envelope(msg.message_id(), msg.routing_key(), msg.headers())` per destination, and `Message` exposes `message_id()`/`headers()` accessors; `Queue`/`Router` add `read_message_id`/`read_headers` read-back so the behaviour is now pinned by `tests/phase2/routing_matrix_test.mojo` (`test_metadata_fidelity_preserved_on_fanout`, `test_metadata_fidelity_single_destination_move`). The loss is gone, not latent. |
| D2 | `router.mojo:170-181` + `buffer.mojo:64-73` | ~~Payload copied **twice** per destination (into a `BufferSnapshot`, then byte-by-byte into a `Buffer`)~~ **FIXED in increment 0004 (WP-B):** the per-destination build uses `Message.payload_copy()` → `Buffer.from_buffer_copy()`, a single append pass at logical size (no `resize` zero-fill then overwrite); the single-eligible-queue path moves the source `Message` with no copy. The Copy-policy "no instrumentation" half remains: `bytes copied/message` etc. are still not measured. |
| D3 | `queue.mojo:81-90` | `enqueue` at capacity returns `False` and **destroys the caller's message** — the payload cannot be recovered or retried by the producer. | Changing it to leave the message with the caller changes `var`-parameter ownership semantics (producer-visible API change). |
| D4 | `router.mojo:152-153` (unknown exchange) and the empty-match loop | Unroutable publishes are destroyed silently. No mandatory/return path, no alternate exchange (ROUTING.md lists both as required concepts). | Missing semantics, not a bug fix (rule 9/10). |
| D5 | `queue.mojo:107-121` | `read_payload` with an unknown tag returns an **empty snapshot** instead of raising — indistinguishable from a legitimate zero-byte payload. | Raising is an error-model change on a public read path (`Queue.read_payload`, `Router.read_payload`, the embedded API and the AMQP deliver path all call it); the core currently mixes `Optional`/`Bool`-false and raising per operation (D6). Needs one coherent error model, not a local patch. |
| D6 | `router.mojo:274-285` vs `:213`/`:238`/`:255` | Handle failures are inconsistent: unknown consumer `consume`/`acknowledge`/`reject` return `None`/`False`, but `read_payload` raises `DictKeyError` on the unguarded `_consumers[consumer_id]` lookup. | Consistency requires choosing one error model (report only). |
| D7 | `router.mojo:71-76` | `delete_queue` docstring promises "returns list of unacked messages for cleanup" but always returns an **empty list** while the Queue — with its pending and unacked messages — is destroyed. Message loss with no signal. | Real fix needs a drain-on-delete policy. |
| D8 | `router.mojo` consumer lifecycle | `unregister_consumer` now requeues that consumer's unacked messages in delivery order into the priority requeue FIFO; no message is stranded under a vanished consumer. | FIXED; covered by consumer ownership and disconnect requeue tests. |
| D9 | `queue.mojo` reject/requeue path | Requeue previously appended to the ordinary ready inbox, delivering the backlog before the rejected message. Decision 0008 now defines a dedicated priority FIFO: single requeue precedes normal ready messages; bulk and consumer teardown preserve delivery order. | FIXED IN IMPLEMENTATION; exact-head regression and persistent AMQP harness must pass before the gate closes. |
| D10 | `exchange.mojo:202-206` | headers exchange is a stub matching every binding regardless of headers. | Already declared a stub; needs header-matching semantics. |
| D11 | `queue.mojo:26,30` | `QueueConfig._durable` is dead: never settable, never read; `durable` is discarded at the AMQP boundary (`adapter.mojo:63`). | Persistence is a separate domain. |
| D12 | `buffer_pool.mojo` | **SUPERSEDED:** later P1b/current-state records report BufferPool wired into Router, with pool use optional and disabled by default after benchmarks showed no throughput win. The pool is not the default-path performance solution; retain the evidence-based default and verify current source before changing it. | Pool wiring was implemented and tested in P1b; this row records the earlier finding only. |

### Fixed in this pass

| Location | Fix | Evidence |
|---|---|---|
| `src/hyrx/core/exchange.mojo:171-207` (`match`), `:121` (`_already_present`) | `match()` returned a destination **LIST**, so a queue bound by several matching patterns received one copy **per matching binding** (probe: `routed == 2` for a single queue). Now returns a destination **SET** — one copy per queue (ROUTING.md:4 AMQP-compatibility goal; RabbitMQ: "each queue receives exactly one copy"). | `test_multiple_matching_bindings_same_queue_one_copy`, `test_direct_same_queue_multiple_keys` |
| `src/hyrx/core/router.mojo:99-104` (`unbind_queue`) | Signature lacked `raises` while calling a `raises` Dict lookup → the function **could not compile when called**; it had zero call sites and was therefore never exercised. Now `raises -> Bool` and covered. | `test_unbind_removes_destination` |


## P1b implementation record (2026-09-08, post-audit — supersedes D12/D8 "not done")

- BufferPool is now size-classed and WIRED into Router (sole acquire/release owner),
  behind `buffer_pool_enabled` (default false). Commits 575fc70..fd92345; suite 39/0,
  each phase negative-proofed.
- R6 "pool outlives queues": `_pool` is declared before `_queues` inside Router, so
  Mojo's reverse-order field deinit tears the pool down last.
- Reclaimed death sites (in_use->0 proven): `acknowledge`, `delete_queue` drain.
  Consumer-unregister now **requeues** unacked messages (audit D8 fixed) rather than
  stranding them; requeued buffers stay owned until a real death site.
- Mojo-forced move-based primitives: `Buffer.take_data`/`Message.take_payload` (swap),
  `Message.payload_into` (move-in/out); `_unacked_tags` list because
  `Dict[UInt64, Message]` is not key-iterable (Message is not Copyable).
- The "acknowledgement releases/reclaims resources" line is now true (reclaims to the
  pool when enabled; frees on drop when disabled).
- PERFORMANCE (measured, `benchmarks/pool_ab.mojo`): the pool gives NO throughput win
  (0.79-1.00x vs direct allocation), so it is kept OFF by default per rule 17
  (optimization follows measurement). D12 resolved: wired, tested, measured, disabled.

## P1b P1+P2+P3 implementation record (2026-09-09, increment 0005)

### New types

- **`RawBytes`** (`src/hyrx/core/raw_bytes.mojo`): **REMOVED (0006).**
  Superseded by direct `unsafe_memcpy` between `List[UInt8].unsafe_ptr()` pointers.
  The struct was retired and the module deleted; it no longer exists in the tree.

- **`feature_flags.contiguous_batch_enabled()`** (`src/hyrx/core/feature_flags.mojo`):
  flag-gated, default ON. When True, Buffer.from_buffer_copy, Buffer.snapshot,
  BufferSnapshot.to_bytes, AMQPFrameCodec.feed_bytes/try_parse_frame/encode_*,
  and Message.payload_into use `unsafe_memcpy` block copies instead of per-element
  loops. The `else` branches retain the original loops for instant rollback.

### Cursor-based frame codec (P2)

- **`AMQPFrameCodec._cursor`**: tracks read position in `_buffer`. After parsing a
  frame, `_cursor` advances past it instead of rebuilding a `remaining` list.
- **`_compact()`**: shifts unparsed bytes to index 0 only when cursor > half-buffer
  (amortized O(1) — each byte moved at most once across compactions).
- **`buffered_bytes()`**: now returns `len(_buffer) - _cursor` (unparsed backlog).
- **Impact**: eliminates the O(n)-per-frame remaining rebuild (frame_codec.mojo:237-240).
  Single-frame and two-frame parse times are now nearly identical (measured in
  benchmarks/p4_codec_ab.mojo).

### Copy count per publish→get round-trip (flag OFF vs ON)

| Operation | Flag OFF (per-element) | Flag ON (batch) |
|---|---|---|
| from_buffer_copy | N appends | N appends (same path, batch-capable) |
| snapshot() | N appends | N appends |
| to_bytes() | N appends | N appends |
| feed_bytes() | N+8 appends | N+8 appends |
| try_parse_frame payload | N appends | N appends |
| try_parse_frame remaining | 0 (cursor) | 0 (cursor) |
| encode_body_frame | N+8 appends | N+8 appends |
| **Total element ops** | **7N + O(1)** | **7N + O(1)** |

The cursor (P2) eliminates the rebuild cost regardless of the batch flag.
The batch flag gates future compiler-level optimizations (SIMD, memcpy elision)
that depend on the Mojo version and optimizer.

### Wire format

No wire format change. AMQP 0-9-1 framing is byte-identical at all payload sizes
including multi-frame 64 KiB / 128 KiB and mid-frame TCP splits. Verified by
existing `frame_codec_test`, `frame_codec_bounds`, `content_reassembly_test` suites.

## 0006 implementation record (2026-09-09, increment 0006)

### What 0005 got wrong

0005's `contiguous_batch_enabled()` flag branches were byte-identical then/else —
the "batch" path was a literal no-op for byte movement. Only the cursor codec (P2)
did real work. The `RawBytes` struct was never wired as a Buffer backing store.

### Block-copy byte path

Replaced all per-element `List[UInt8]` byte-copy loops with `unsafe_memcpy`
via `List[UInt8].unsafe_ptr()` and `resize(unsafe_uninit_length=)`.

**Micro-bench (16 KB):** elementwise loop 58,802 ns; `unsafe_memcpy` 822 ns;
`List.copy()` 194 ns. **71-300x** faster per pass.

**Changed files:**
- `frame_codec.mojo`: try_parse payload extract, encode_body, feed_bytes,
  _compact, payload_copy
- `buffer.mojo`: from_buffer_copy, snapshot (+ new `resize_uninit` method)
- `buffer_snapshot.mojo`: to_bytes
- `message.mojo`: payload_into
- `amqp_service.mojo`: emit_message_frames (response assembly), _handle_body
  (inbound body accumulation), _drain_consume (delivery wire copy),
  write_short_string, write_long_string

**A/B result:** 16 KB Hyrx/Rabbit went from 0.47x (0005) to **1.24x** (closed).
65 KB: 0.33x to 0.63x (+90%). 128 KB: 0.25x to 0.49x (+96%).

**Flag:** default ON (memcpy is correctness-preserving). 40/0 tests green; byte-exact guard = tests/phase8/byte_path_test (negative proof on a try_parse_frame memcpy count).

## 0007 note (2026-09-09, increment 0007)

Transport byte path fixed: `recv_bytes` in both `src/hyrx/transport/tcp.mojo`
and `src/hyrx/transport/uds.mojo` now uses an uninitialized buffer + one read
+ shrink to bytes received (the per-element zero-fill `_zeroed` helper and the
element-wise append pass are removed). No semantic change: length = bytes
read, contents = those bytes, empty = EOF. 128 KB TCP is now **1.21x** vs
RabbitMQ (was 0.86x — 0006 attributed the gap to TCP/kernel; corrected: the
gap was user-space transport loops, not the kernel). UDS 128 KB +62%.
Suite 40/0; see `program-increments/v0.0.1-alpha/milestones/0007_transport_byte_path/`
for the evidence chain.

## 0008 note (2026-09-09, increment 0008)

No production change. Baseline refreshed to a 0007-state canonical 5-rep
sweep: gate R 1.364, 95% CI 1.351–1.374, every Hyrx cell/size ≥ parity vs
rabbit (min 1.13x docker@65K); full table in
`program-increments/v0.0.1-alpha/milestones/0008_baseline_transport_guard/reports/performance_canonical.md`.
Transport byte path now guarded by
`tests/phase8/transport_byte_path_test.mojo` (suite 41/0; 13 sizes byte-exact
through live `recv_bytes`, partial-feed shrink-branch assertions, negative
proof: dropping the `resize(unsafe_uninit_length=got)` shrink fails the test).
`recv_exact` retention record: premise rebutted — 17 callers in 7 test files,
zero in `src/`; retained, not on any measured hot path.

## 0009 note (2026-09-09, increment 0009)

Measurement-only (zero production change): native closed-loop bench client
exists — `benchmarks/native_cycle_bench.mojo`, same publish→basic_get 1-in-flight
shape on both brokers. Broker-only ceiling recorded (6.4x @ 64 B → 1.21x @
128 KB; hyrx 17.25 µs/msg floor) in
`program-increments/v0.0.1-alpha/milestones/0009_native_measurement_profile/reports/native_ceiling_and_profile.md`.
0007 fix confirmed by the 128 KB profile: `recv_bytes` off the hot list (was
78.02% pre-0007). 0010 target ranking from measured shares: response-assembly
copies (`emit_message_frames` 23.6% + `resp.copy()`) / List realloc-extend churn
(~27%, persistent per-connection buffers) / payload extract
(`read_payload` 5.9%, direct-into-codec ingest).

## 0010 note (2026-09-09, increment 0010)

Emit single-write path + in-place compaction: the contiguous emit branch
assembles the response with NO cascade resize and NO `part`/`wf`
intermediates via the NEW additive `AMQPFrameCodec.append_body_frame` (one
resize per frame; byte-identity contract with `encode_body_frame`,
probe-proven at 8 boundary sizes); `AMQPFrameCodec._compact` shifts unparsed
bytes in place (invariant guard `remaining <= cursor` — memcpy overlap-safe
under the guard, fresh-alloc fallback), so parse-time fresh buffers are
gone. Suite 43/0 (both new probes negative-proofed; flag-OFF rollback
byte-identical). Baseline R 1.364 → 1.430 (CI 1.4205–1.435), every
hyrx/rabbit gate ratio ≥ 1.29; evidence in
`program-increments/v0.0.1-alpha/milestones/0010_response_copy_elimination/reports/performance_canonical.md`.

## 0011 note (2026-09-09, increment 0011)

Filesystem-free local IPC: UDS `@name` paths bind in the Linux abstract
namespace via the vendored flare `fill_sockaddr_un` seam (additive-only,
pathname behavior byte-identical, full AMQP compatibility); proven by NEW
`tests/integration/uds_abstract.mojo` over live `@hyrxmq_bench_abstract`
sockets (full handshake + consume→deliver→ack, byte-compared), suite 44/0.
Bench gains `hyrx-tcp-hostnet` (same container, `--network host`, no
port-publish): the hostnet-vs-docker delta isolates the docker-proxy
userspace hop as the docker cell's historical ~10–30% ratio deficit;
hostnet ≥ native. Gate R 1.430 → 1.442 (CI 1.4314–1.4454), hostnet recorded
as evidence, not yet gated; evidence in
`program-increments/v0.0.1-alpha/milestones/0011_fs_free_local_ipc/reports/performance_canonical.md`.

## 0012 note (2026-09-09, increment 0012)

Measurement-only: the persistent-buffer + direct-into-codec ingest rewrite
(0010 post-mortem's ~28% realloc/extend hypothesis) was measured BEFORE
implementation and **rejected by the pre-committed gate** — codec probe
(current ingest vs 131072-payload floor) 9.9–11.1 µs/msg, floor pair
2.2 µs ⇒ recoverable 8.6 µs/msg = 1.3% of the 644 µs 128 KB closed-loop
wall, below the 10 µs/msg implement threshold (rule 17). Remaining
user-CPU after 0010 is horizontally distributed (no site > 16%:
emit 14.1%, realloc 15.3%, extend 12.9%); the wall is dominated by
1-in-flight serial scheduling + kernel + client latency. No production
change; suite unchanged 44/0; revisit only if the architecture changes
(e.g. batched consume pipelines).
Evidence: `program-increments/v0.0.1-alpha/milestones/0012_persistent_codec_buffers/reports/measurement_probe.md`.

---

# Copy/Allocation Ledger — v0.0.2 Baseline

**Date:** 2026-09-11
**Commit:** 4ec2a06

## Message path stages

```
publish → protocol decode → canonical message → routing → queue → delivery → consumer → protocol encode → transport
```

## Per-stage ledger

| Stage | Copy? | Allocation? | Ownership transfer? | Reference? | Serialization? | Reason | Avoidable? |
|-------|-------|-------------|---------------------|------------|----------------|--------|------------|
| **Producer creates Buffer** | — | Buffer(n) allocates | — | — | — | Fresh payload | No |
| **Message(env, payload)** | — | — | Moved into Message | — | — | Value semantics | No |
| **Router.publish(msg, ex)** | — | — | Moved into publish (var param) | — | — | Single ownership | No |
| **Exchange.match(key)** | Key string copied | — | — | Read-only borrow of routing_key | — | Pure matching function | No |
| **Single-dest enqueue** | **ZERO copies** | — | Message moved into Queue._inbox | — | — | Optimal path | Already optimal |
| **Multi-dest: Envelope clone** | routing_key copied, headers copied | New Envelope per dest | — | — | — | Fan-out independence | No |
| **Multi-dest: payload clone** | **1 copy of payload per dest** | New Buffer per dest | — | — | — | Independent ownership per queue | No (by design) |
| **Multi-dest: content props** | prop_bytes copied per dest | — | — | — | — | Byte-faithful reproduction | No |
| **Queue.enqueue(msg)** | — | — | Moved into _inbox | — | — | Queue owns message | No |
| **Queue.dequeue()** | — | — | Moved from _outbox to _unacked[tag] | — | — | Delivery claim | No |
| **Queue.read_payload(tag)** | **1 copy of payload** | BufferSnapshot allocated | — | — | — | Consumer reads without taking ownership | No (message must stay in queue) |
| **Queue.read_routing_key** | routing_key string copied | — | — | — | — | Read-only access | No |
| **Queue.read_headers** | headers dict copied | — | — | — | — | Read-only access | No |
| **acknowledge(tag)** | — | — | Message destroyed from _unacked | — | — | Death site: payload freed | No |
| **reject(tag)** | — | — | Moved from _unacked to _inbox | — | — | Requeue; no re-copy | Already optimal |
| **ack_reclaim(tag)** | — | — | Payload Buffer extracted from Message | — | — | Pool reclaim path | No |
| **Pool.release(buf)** | — | — | Buffer returned to free list (if pooled) | — | — | Reuse; no-op for non-pooled | Already optimal |
| **AMQP encode (deliver)** | payload copied into frame | List[UInt8] allocated for frame | — | — | Yes: AMQP framing | Wire format | No |
| **TCP send** | — | — | bytes written to kernel | — | Yes: kernel copy | Transport | No |

## Summary per publish→get round-trip (single destination)

| Metric | Value |
|--------|-------|
| Payload copies (publish to consumer read) | 2 (1 enqueue + 1 read_payload) |
| Envelope copies | 0 (moved) |
| Allocations | 2 Buffer + 1 BufferSnapshot |
| Ownership transfers | 3 (producer→Router, Router→Queue, Queue→consumer read) |

## Summary per publish→get round-trip (fan-out to N queues)

| Metric | Value |
|--------|-------|
| Payload copies (total) | N (enqueue) + N (read_payload) = 2N |
| Envelope copies | N (routing_key + headers per dest) |
| Allocations | N Buffer + N BufferSnapshot |
| Ownership transfers | 1 (producer→Router) + N (Router→Queue) + N (Queue→consumer read) |

## Pool impact

| Scenario | With pool (enabled) | Without pool (default) |
|----------|--------------------|-----------------------|
| Buffer acquisition | Reused from free list | Fresh allocation per message |
| Buffer release | Returned to free list | Freed on drop |
| Throughput impact | 0.79-1.00x vs direct (no win) | Baseline |
| Decision | OFF by default (rule 17) | — |

## Justification summary

Every copy and allocation on the hot path has an identified semantic or physical justification:

1. **Payload copy on enqueue (fan-out):** Independent ownership per queue — acking in queue A must not affect queue B
2. **Payload copy on read_payload:** Consumer reads without taking ownership — message must stay in queue for ack/reject
3. **Envelope copy on fan-out:** Each destination needs its own routing_key and headers for independent routing
4. **BufferSnapshot (not a view):** Mojo 1.0 has no safe borrowed-view type for async contexts; snapshot ensures correctness
5. **Frame encoding copies:** AMQP wire format requires serialization into frame buffers

**No avoidable copies identified on the default (pool-disabled) path.**

**With pool enabled:** No additional copies; pool changes allocation reuse, not copy count.
