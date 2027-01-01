# HyrxWASM Bounded Exhaustive State Model

**Status:** FSM-01, FSM-02, FSM-03 and FSM-03B passed; selected FSM-04 allocation-site sweeps passed.  
**Latest full-repository evidence:** CI [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) — all four jobs passed.  
**Implementation:** `src/hyrx_wasm/tests/wasm_smoke.mjs` (bounded state models and ABI export-surface check) and `src/hyrx_wasm/src/test_hyrx.c` (raw ABI allocation-failure injection).

## Model boundary

The first model deliberately uses a finite, small state space:

| Dimension | Bound |
|---|---|
| Queues | 1 |
| Queue capacity | 2 messages, counting ready and in-flight |
| Consumers | 1 |
| Consumer prefetch | 1 |
| Operations | Publish, consume/register, next/deliver, ACK, reject, unregister/cancel |
| Trace depth | 0 through 4 operations |
| Enumerated traces | 1 + 6 + 36 + 216 + 1,296 = **1,555** |

Each trace begins from a freshly initialised engine state. The WASM module instance is reused and the engine is shut down/reinitialised between traces. An independent JavaScript reference model is advanced in lockstep with the real WASM-backed engine.

## Invariants checked after every operation

1. **Queue occupancy:** ready depth equals the model's ready-message count; in-flight messages remain part of capacity accounting.
2. **Capacity:** a publish succeeds only when ready plus in-flight occupancy is below two. Rejected publishes leave the state unchanged.
3. **FIFO and identity:** each delivered payload and message ID matches the next message predicted by the reference model.
4. **Delivery count:** first delivery and redelivery counts match the model.
5. **Prefetch:** a second delivery request while one delivery is outstanding returns the prefetch-limit result and does not mutate state.
6. **Empty delivery:** requesting from an empty queue returns the no-message result.
7. **Settlement:** ACK removes the in-flight message and increments acknowledged accounting; reject returns it to the ready tail and increments rejected accounting.
8. **Cancellation:** unregistering a consumer requeues its outstanding delivery, removes the consumer and preserves message accounting.
9. **Accounting:** published, delivered, acknowledged, rejected, queue and consumer statistics match the reference model after each transition.
10. **Invalid settlement:** ACK/reject without an in-flight delivery fails without mutating the model state.

The model also verifies payload bytes, message IDs and delivery counts on every successful delivery.

## Passing evidence

Full-repository CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624) passed all three jobs. The HyrxWASM job passed the native suite, ASan/UBSan, six seeded fuzz campaigns, actual WASM/JS smoke, this 1,555-trace bounded model, maximum topology, exact 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery.

## Explicit limitations

This is bounded exhaustive testing, not a proof of correctness or an unbounded state-space exploration. It does not yet enumerate:

- More than two simultaneously registered consumers or prefetch values above one.
- More than two queues, multiple exchanges, multiple routing keys, topic/fanout combinations and multi-exchange topology transitions in one exhaustive state model. FSM-03 covers one queue; FSM-03B covers two queues on one direct exchange and one key.
- Identifier wrap/exhaustion and counter saturation inside these state traces. Separate native tests cover identifier/counter boundaries; selected raw ABI allocation-bearing operations now sweep each known allocation position, but not every internal allocation path or operation sequence.
- Concurrent operations. ABI 1.x remains single-threaded and per-instance.

Existing seeded fuzz campaigns independently exercise multi-queue routing and dynamic topology; they do not replace the missing exhaustive topology model.

## Next model increments

### FSM-02 — two-consumer delivery and cancellation

**Status: passed in full CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209).**

The implementation enumerates every action trace of depth zero through four over 11 operations: publish; register consumer 1/2; next for consumer 1/2; ACK for consumer 1/2; reject for consumer 1/2; and cancel consumer 1/2. This is 1 + 11 + 121 + 1,331 + 14,641 = **16,105 traces**. The engine is reset between traces; each consumer has prefetch one and the shared queue has capacity two.

The independent reference model checks shared capacity, FIFO delivery, message identity, delivery counts, prefetch, empty delivery, ACK/reject accounting, cancellation redelivery, consumer counts and queue depth after every action. It also attempts cross-consumer settlement using another consumer's delivery tag and requires `INVALID_DELIVERY` without mutation. The implementation is committed in `0cdb761bb67c566dbf3c074c4a9c10f1f55e428b`. Full CI run [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209) passed all four jobs, including the 16,105-trace two-consumer model.

### FSM-03 — bounded topology and routing

**Status: passed in full CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163).** The implementation enumerates 2,801 traces up to depth four over seven operations: declare queue, declare direct exchange, bind, unbind, publish, delete queue and delete exchange. The finite domain has one queue, one exchange, one routing key and capacity two. It checks duplicate/missing declarations, binding ownership, unroutable publish, capacity rejection, deletion cleanup, redeclaration, queue depth and statistics after every operation. This is the one-queue topology tranche. FSM-03B below adds exhaustive two-queue fan-out coverage; more than two queues, multiple exchanges, multiple keys and other exchange types remain covered by seeded fuzz rather than exhaustive topology enumeration.

### FSM-03B — two-queue fan-out topology

**Status: passed in full CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936).** Enumerates 16,105 traces up to depth four over 11 operations: bind/unbind each of two queues, publish to a shared direct exchange, delete/redeclare each queue, and delete/redeclare the exchange. Both queues have capacity two. The reference model checks per-queue depth, shared publication accounting, binding cleanup, route counts, unroutable and capacity errors, and atomic failure when either destination is full. This is two queues/one direct exchange/one routing key; larger topology and other exchange types remain unenumerated.

### FSM-04 — allocation-failure transitions

**Status: selected raw-ABI allocation-site sweeps passed; full state-sequence exploration remains open.** Native test allocator injection is now shared across the test and ABI translation units. Tests fail each of six engine-construction allocation positions through `hyrx_init`, each of four queue-construction positions, exchange creation, raw `hyrx_alloc`, and all six allocation positions in both metadata direct-queue and exchange-routed publishing. Every failure checks the raw error code, engine/topology preservation, queue depth and publication accounting; subsequent successful operations prove recovery. Full CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936) passed the native and sanitizer suites. Existing native tests separately cover fan-out clone rollback, identifier exhaustion and counter saturation. The remaining FSM-04 work is broader state-sequence coverage for allocation failure in every internal path; do not call this formal or exhaustive proof.

The state bound for each increment must be measured and reported before increasing trace depth. Do not silently replace exhaustive enumeration with random sampling.


## Browser runtime compatibility — implementation and evidence

A Playwright browser smoke harness exercises the ABI 1.2 message path in Chromium, Firefox and WebKit, including WebAssembly availability, BigInt message IDs, payload, delivery count, ACK and final queue/consumer statistics. The browser job passed as part of full CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936). Exact browser versions are pinned Playwright-managed CI builds, not a blanket statement about every deployed browser release.


## Latest full CI result

Full-repository CI [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) passed all four jobs: broker image, HyrxWASM native/WASM/fuzz/soak, Chromium/Firefox/WebKit browser compatibility, and Build/Router regression. The HyrxWASM job passed FSM-01 (1,555 traces), FSM-02 (16,105 traces), FSM-03 (2,801 traces), and FSM-03B (16,105 traces), plus the raw ABI allocation-failure tests and 35-export surface assertion. The browser job passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.


## FSM-03 passing evidence

Full-repository CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163) passed all four jobs, including FSM-01 (1,555 traces), FSM-02 (16,105 traces) and FSM-03 (2,801 traces). The same run passed native and sanitizer suites, six seeded fuzz campaigns (300,000 executions), actual WASM/JS smoke, browser compatibility, maximum topology, exact 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery. Fuzz corpus artifact: [18360108348](https://github.com/zharia/HyrxMQ/actions/runs/53038797163/artifacts/18360108348).


The same full CI run [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) passed ABI-05 raw pointer-position qualification in the actual-WASM smoke. The 35-export surface assertion, raw ABI allocation-site sweeps and all four bounded state models also remained green.


## FSM-03B — two-queue topology and routing — implemented; current CI qualification

The two-queue topology tranche is now implemented in the actual-WASM/JavaScript smoke suite. It enumerates all **16,105 traces** of depth zero through four over 11 actions: bind/unbind each of two queues, publish through a shared direct exchange, delete/redeclare each queue, and delete/redeclare the exchange. Each trace starts from a fresh engine with two capacity-two queues.

The independent model checks exact operation results and error classes for missing/duplicate resources, binding lifecycle, unroutable publication, destination-capacity rejection, deletion cleanup and redeclaration. After every transition it compares queue existence, sorted queue names, per-queue depth, exchange existence and published/delivered/acknowledged/rejected/consumer accounting. Publication to multiple destinations is checked for atomic capacity failure.

The implementation and a generated assertion tying the public header to all 35 raw WASM exports were committed in commit `f1eb05d54cabff774fb29f36e33651461ddaceff`. The native/WASM CI job for run [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583) completed successfully, including the HyrxWASM test suite, seeded fuzz campaigns, actual-WASM smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery. The overall repository run was still in progress at the time of this update; do not record this as a full-repository green run until the Router/build job completes.

This closes the two-queue topology tranche only. It does not exhaust three or more queues, multiple simultaneous exchanges, multiple keys or all exchange types. FSM-04 allocation-failure state-sequence exploration and the remaining ABI negative/lifecycle partitions remain open.


## Full-repository verification — CI run 53042317583

The complete run [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583) completed successfully on source commit `770263538d243a898519c70a67e1ef742834e134`; all four jobs passed: Build/Router regression, HyrxWASM native/module build, Chromium/Firefox/WebKit compatibility, and persistent broker image.

The actual-WASM smoke passed at 50,000 cycles (244.2 ms) and 250,000 cycles (1,190.5 ms), with linear memory stable at **1,900,544 bytes** after warm-up. Bounded-memory exhaustion/recovery passed with 14 allocations and 7 reuse operations at 15,990,784 bytes. The six seeded fuzz campaigns each completed their 50,000-run budget; corpora were retained in [artifact 18361832715](https://github.com/zharia/HyrxMQ/actions/runs/53042317583/artifacts/18361832715). Browser smoke passed on Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.

This verifies the current two-queue topology and browser/runtime test envelope. It does not close FSM-04's broader allocation-failure state-sequence exploration, the remaining per-export ABI partitions, or deployment-specific session/memory qualification.


## FSM-04 live-delivery allocation-failure sequence — direct and routed sweeps CI-qualified

The raw-ABI allocation-failure test now runs each of the six direct metadata-publication failure positions while a registered prefetch-one consumer owns an outstanding delivery. For every failure position, the test first publishes and delivers a baseline message, reads and verifies its payload, injects the allocation failure into a second publication, and then verifies that the original delivery remains readable and acknowledgeable. It checks the exact `ALLOCATION_FAILED` error before subsequent ABI calls, unchanged ready-queue depth, unchanged published/delivered/acknowledged counters across the failed operation, and the expected single acknowledgement after recovery. The consumer is unregistered after the six transitions.

Source commit: `a6f203186a03b762dae493b70016c206563852f8`. This is a deterministic six-position state-sequence test over a live in-flight delivery, not an exhaustive FSM enumeration of every allocation-bearing operation or arbitrary interleaving. The exchange-routed allocation sweep has now also been extended to run each of its six failure positions while a prefetch-one consumer owns an in-flight baseline delivered through the bound direct exchange. It checks the same payload/ownership/counter invariants and successful ACK as the direct-queue path. Source commit `6b8dd22431713862f93162e50365ec619d3f7d37`; full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) passed all four jobs.


## FSM-04 exchange-routed live-delivery extension — CI-qualified

The direct-queue live-delivery sweep is qualified by full-repository CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891), which passed all four jobs on the corrected test-harness source. A subsequent increment extends the same six allocation positions to `hyrx_publish_with_metadata` through a bound direct exchange. Each iteration publishes a routed baseline using the bound routing key, delivers it to a prefetch-one consumer, reads and verifies the payload, injects one allocation failure into the next routed publication, then checks exact `ALLOCATION_FAILED`, zero ready depth, preserved in-flight payload, unchanged publication/delivery/acknowledgement counters and successful ACK. Final source commit: `6b8dd22431713862f93162e50365ec619d3f7d37`. Full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) passed all four jobs.

The test is a deterministic allocation-site sweep with one queue, one direct exchange, one routing key and one consumer. It is not exhaustive over all operations, exchange types, queue fan-out topologies, consumer counts or arbitrary interleavings. Remaining FSM-04 work is to enumerate additional allocation-bearing transitions and define a tractable state bound before describing any broader sequence model as exhaustive.

## Latest full-repository verification

CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891) passed all four repository jobs on `3db1d0bf67dfee56b2966c15a4cd66bbd13ddce5`, including the corrected direct live-delivery failure sequence. The exchange-routed extension subsequently passed full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681).


## FSM-04 exchange-routed live-delivery sweep — full CI passed

The six-position allocation-failure sweep for `hyrx_publish_with_metadata` through a bound direct exchange is now qualified by full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681), which passed all four jobs on source commit `6b8dd22431713862f93162e50365ec619d3f7d37`. The test preserves a prefetch-one in-flight baseline delivery across every injected failure, verifies payload readability and unchanged ready depth/publication/delivery/acknowledgement counters, then successfully ACKs the baseline.

This completes the CI gate for the direct-queue and exchange-routed live-delivery sweeps. FSM-04 as a whole remains incomplete: other allocation-bearing transitions and bounded multi-operation failure sequences have not been exhaustively explored.

## ABI-08/09 source increment — CI qualified in full-repository run #531081

Commit `62e2383ed03c7dca251a010dea96e01f17b02795` adds repeated zero-size allocation checks and raw invalid-delivery sentinel/error checks across delivery accessors, including valid empty-payload/no-header delivery values. The new test code passed full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320). The existing FSM-01/02/03/03B bounds and trace counts are unchanged; no larger state space is claimed.


## Lifecycle-precedence correction — CI qualified

Source review found and corrected one inconsistency in `hyrx_consume_with_prefetch`: it checked prefetch validity before checking engine initialisation. It now follows lifecycle-first precedence. The raw smoke checks uninitialised calls with prefetch 0, 1 and 65,537. Implementation commit `6add07343791ebc116db470ba44fcb8852c4e46a`; test commit `1aa534af07c718ac6564b44c42ce92cef72b09f3`. Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs.


## Latest full-repository verification — CI #531081

Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs. The actual-WASM smoke passed with ABI-08 repeated zero-size allocation and invalid-delivery sentinel assertions, and ABI-09 lifecycle-first prefetch precedence assertions. The 250,000-cycle soak completed in 1,885.0 ms with 1,900,544 bytes stable post-warm-up linear memory; bounded exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. Browser smoke passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.

The current FSM-04 allocation-site coverage includes every allocation-bearing public operation found in the HyrxWASM implementation: engine replacement/construction, queue creation, exchange creation, raw allocator calls, and metadata direct/routed publication. The six-position direct and exchange-routed live-delivery sweeps both have full CI evidence. A bounded exhaustive interleaving model across all these operations is still not claimed; the remaining work is to decide whether a meaningful finite operation-sequence model adds evidence beyond these targeted site sweeps and existing fuzz/state models.


## ABI-10 boundary tranche — full CI passed

Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed the raw actual-WASM maximum prefetch, unknown nonzero consumer, UINT64_MAX message ID and 16/17-header boundary assertions. The 250,000-cycle soak completed in 1,282.8 ms with stable post-warm-up memory of 1,900,544 bytes; bounded exhaustion/recovery passed with 14 allocations and 7 reuse operations.
