# HyrxWASM Release Disposition

**Assessment date:** 1 January 2027  
**Component:** HyrxWASM ABI 1.2  
**Disposition:** component-level qualification is substantially evidenced within the stated test envelope; production deployment approval remains withheld pending explicit deployment requirements; the latest source CI is green.

## Decision summary

HyrxWASM has meaningful, repeatable evidence for its in-memory, single-threaded, per-instance messaging contract. The evidence includes native regression and sanitizers, seeded fuzzing, actual-WASM tests, bounded reference-model traces, allocation-failure injection, browser-engine smoke, maximum configured topology, exact 16 MiB payload round-trip, a 250,000-cycle soak and bounded-memory exhaustion/recovery.

This is **not** a production certification, formal proof, financial-workload approval or guarantee of defect absence. The component is not a persistent broker, distributed messaging service or shared-memory concurrent runtime.

## Verified evidence

| Area | Evidence | Qualification boundary |
|---|---|---|
| Full repository integration | [CI #475](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) passed all four jobs on source commit 6b8dd22431713862f93162e50365ec619d3f7d37 | Qualifies the exchange-routed live-delivery allocation-failure sweep; ABI-08/09 and ABI-10 subsequently passed full CI #531081 and #531091 respectively |
| Native and sanitizers | Native regression and ASan/UBSan in the HyrxWASM workflow | Finite test suites; not proof of all executions |
| Fuzzing | Six seeded campaigns, 50,000 executions each, with retained corpus artifacts | Seeded and bounded campaigns; not exhaustive |
| Delivery-state models | FSM-01: 1,555 traces; FSM-02: 16,105; FSM-03: 2,801; FSM-03B: 16,105 | Enumerated only within documented finite alphabets, topology and depth-four bounds |
| Allocation-failure handling | Six engine-construction positions, four queue-construction positions, exchange creation, raw allocation and six positions each for direct and exchange-routed metadata publish | Live-delivery direct and routed publish sweeps are CI-qualified; other allocation-bearing paths and arbitrary interleavings are not exhaustive |
| Raw ABI inventory | 35 header declarations are checked against the actual WASM export surface | Inventory guard does not imply complete per-export argument/error coverage |
| Browser engines | Chromium 161.0.8219.4, Firefox 162.0.1, WebKit 27.2 in pinned Playwright desktop builds | No minimum-version promise; no branded Safari/iOS/mobile guarantee |
| Resource limits | 256 queues, 256 total exchanges, 1,024 bindings, 1,024 consumers and exact 16 MiB payload round-trip | Tested implementation limits, not recommended operating targets |
| Soak and allocator | 250,000-cycle actual-WASM soak; bounded 16 MiB exhaustion/recovery | Cycle-count and CI-workload evidence, not a time-based session or process-memory guarantee |

## Current source verification gate

The subsequent source increment adds:
- 32 simultaneous zero-size allocations with uniqueness, alignment, guard-byte, reverse-free and reuse checks.
- Raw invalid-delivery sentinels and exact error checks for payload/header size/read and message identity/count.
- Valid empty-delivery raw ABI checks.
- A correction to hyrx_consume_with_prefetch so an uninitialised engine takes precedence over invalid prefetch values, consistent with the lifecycle-first ABI contract.

Source commits:
- ABI smoke extension: 62e2383ed03c7dca251a010dea96e01f17b02795
- Lifecycle precedence fix: 6add07343791ebc116db470ba44fcb8852c4e46a
- Lifecycle precedence tests: 1aa534af07c718ac6564b44c42ce92cef72b09f3

Full-repository CI [#53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs on main head `ae6ebe99c341822fa40d933dd459144f43607b27`. The new ABI-08 and ABI-09 assertions are qualified by this run. Earlier superseded runs #53107808521, #53107970915 and #53107975750 were cancelled and are not qualification passes.

## Release-blocking deployment decisions

These are not values the component can responsibly infer from its test results:

1. Minimum supported browser versions and support window.
2. Whether branded Safari, iOS Safari, mobile browsers or embedded WebViews are targets.
3. Maximum live instance/session duration.
4. Per-instance and process-wide memory budgets, including concurrency headroom.
5. Maximum concurrent WASM instances and expected queue, consumer, payload and header distributions.
6. Instance ownership and orderly shutdown policy across browser tabs, workers and application lifecycle.
7. Whether CSP, offline/service-worker, cross-origin asset delivery or CDN/cache behaviours are in scope.

After these choices are supplied, add time-based soak tests, target-profile workload distributions, concurrency tests within the supported single-threaded/per-instance model, and browser/device qualification for the selected matrix.

## Technical scope exclusions

ABI 1.x does not provide persistence, crash recovery after instance destruction, replication, cross-instance delivery, remote TCP/TLS/WebSocket/AMQP transport, shared-memory concurrency, thread safety or multi-tab coordination. The raw C/WASM ABI is trusted-host-only and requires valid in-bounds linear-memory pointers; the JavaScript facade is the supported application boundary.

Headers exchanges are deliberately rejected. Caller-supplied message IDs are opaque identifiers; the component does not enforce uniqueness, idempotency, deduplication or external transaction semantics.

## Final disposition

- **Component-level finite qualification:** substantially evidenced; the latest direct and exchange-routed live-delivery allocation-failure sequences passed full CI #475.
- **Latest ABI-08/ABI-09 increment:** passed full CI #53108101320; ABI-10 boundary increment passed full CI #53109131585.
- **Production deployment approval:** **not approved** until the target deployment envelope is explicitly selected and its additional qualification gates pass.
- **Financial workload suitability:** not certified; application-level controls, persistence/durability requirements, operational controls and independent assurance are outside this component qualification.

The outstanding items are deployment/product decisions requiring owner input, plus explicitly identified residual ABI edge partitions and the optional question of whether a bounded multi-operation FSM-04 model adds material evidence. No test-only change can legitimately choose the deployment envelope on the owner's behalf.


## Updated disposition after CI #531091

The ABI-08/09 and ABI-10 source increments are now fully green across all four repository jobs. Native regression and ASan/UBSan each report 15 passing tests. The 50,000-cycle smoke and 250,000-cycle soak both pass; the 250,000-cycle soak took 1,282.8 ms with 1,900,544 bytes stable post-warm-up linear memory. Bounded 16 MiB exhaustion/recovery passed with 14 allocations and 7 reuse operations at 15,990,784 bytes. Browser builds passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. The Router and persistent broker-image jobs passed.

The remaining component work is now deliberately narrower: close selected per-export ABI edge partitions where the contract warrants them, decide whether a bounded FSM-04 sequence model adds value beyond the complete public allocation-site sweeps, and retain the explicit two-queue exhaustive topology bound rather than expanding it without a concrete need. Production deployment approval remains withheld pending the application/browser/session/memory/concurrency inputs listed above.


## Invariant-to-evidence reconciliation

| Invariant / claim | Evidence location | Disposition |
|---|---|---|
| Failed allocation-bearing operations do not expose partial engine, topology or publication state | [Failure qualification](HYRXWASM_FAILURE_QUALIFICATION.md); native allocation injection; six-position engine/queue construction and direct/routed publish sweeps | Targeted allocation-site evidence passed CI; not a proof of arbitrary interleavings |
| A live in-flight delivery survives failed publication without losing payload or ownership | [Failure qualification](HYRXWASM_FAILURE_QUALIFICATION.md); direct queue CI #531008 and exchange-routed CI #531064 | Qualified for the tested one-queue, one-consumer, prefetch-one, six-allocation-position sequences |
| FIFO, prefetch, delivery ownership, settlement and cancellation preserve the specified state | [Bounded state model](HYRXWASM_EXHAUSTIVE_STATE_MODEL.md); FSM-01/02 and native consumer lifecycle tests | Qualified within the enumerated depth-four state spaces and seeded/native test envelopes |
| Queue/exchange binding, deletion, recreation, routing and fan-out capacity failure preserve topology/accounting invariants | [Bounded state model](HYRXWASM_EXHAUSTIVE_STATE_MODEL.md); FSM-03/03B and four-queue dynamic-topology fuzz | Qualified for the documented finite models and fuzz budgets; not exhaustive over maximum topology |
| Payload and metadata survive publish, delivery and readback; malformed metadata fails closed | [ABI matrix](HYRXWASM_ABI_QUALIFICATION_MATRIX.md), metadata fuzz, actual-WASM round-trip and malformed-input tests | Targeted and fuzz-qualified; caller-supplied IDs remain opaque and are not deduplicated |
| Output-buffer APIs do not partially write on insufficient capacity | [ABI matrix](HYRXWASM_ABI_QUALIFICATION_MATRIX.md), sentinel checks for payload, headers, queue and exchange listing buffers | Qualified for tested short/exact/null-buffer partitions |
| Raw ABI export inventory remains synchronized with the public header | Actual-WASM smoke asserts all 35 unique header declarations exist in the compiled export surface | Qualified by full CI; does not imply all argument combinations for every export are closed |
| Allocator alignment, guards, reuse, coalescing and bounded exhaustion recovery hold under the tested workload | Native sanitizers, actual-WASM allocator churn, ABI-07/08 and bounded 16 MiB exhaustion test | Qualified for tested allocation patterns; zero-size allocation under forced exhaustion remains open |
| Lifecycle-first error precedence holds for engine-bound operations | ABI-06 lifecycle assertions and ABI-09 prefetch precedence correction | Qualified for the tested lifecycle/argument partitions; residual matrix cells remain explicit |
| Browser WASM module loading and the message lifecycle work in the tested engines | [Browser compatibility](HYRXWASM_BROWSER_COMPATIBILITY.md), Chromium/Firefox/WebKit CI smoke | Qualified for pinned Playwright-managed desktop builds only |
| Memory and throughput observations represent a safe deployment budget | [Deployment envelope](HYRXWASM_DEPLOYMENT_ENVELOPE.md) | **Not established.** CI figures are workload-specific measurements, not process or session budgets |

This reconciliation intentionally separates demonstrated component invariants from deployment and application guarantees. The evidence supports the finite test envelope; it does not establish persistence, distributed correctness, thread safety, external transaction atomicity or financial application controls.

## FSM-04 scope decision

The HyrxWASM source allocation audit found the allocation-bearing public paths covered by the current deterministic injection suite: engine construction/replacement, queue creation, exchange creation, raw allocation, and message creation/cloning in direct and exchange-routed metadata publication. The direct and routed publication sweeps additionally preserve an in-flight delivery. Consumer registration, binding mutation, settlement and delivery inspection do not allocate in their current implementation.

A separate exhaustive operation-sequence model for allocation failure is therefore **not a release gate at this point**: it would duplicate the existing allocation-site sweeps and bounded delivery/topology models without a clear additional invariant or tractable state bound. Keep the existing explicit limitation: the current tests do not exhaust arbitrary interleavings or all possible allocation failures across all operations. Reopen this item if a new allocation-bearing path is introduced or a concrete failure-sequence invariant is identified.


## ABI-10 current source gate

The latest source increment adds raw exact-maximum prefetch (65,536), over-limit prefetch (65,537), unknown nonzero consumer/valid tag inspection, UINT64_MAX message identity, and maximum 16-header / rejected 17-header metadata cases. Source commits `6119f0c6aed71c28d25d5385492c56f2fd3dda12`, `60a9e18e04af63b65d6f1ec82764c6fb9766d2a5`, `8e77d7dcd0d4b5473620c57eedcb2a2dbde498aa`. Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs, qualifying ABI-10; ABI-08/09 remain qualified by CI #531081.


## ABI-10 release evidence

Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs on source commit `8e77d7dcd0d4b5473620c57eedcb2a2dbde498aa`. The raw actual-WASM smoke passed maximum prefetch 65,536, rejected 65,537, rejected an unknown nonzero consumer paired with a valid tag, round-tripped UINT64_MAX message identity, accepted 16 metadata headers and rejected 17 without partial publication. The 250,000-cycle soak passed in 1,282.8 ms with 1,900,544 bytes stable post-warm-up memory; bounded exhaustion/recovery passed with 14 allocations and 7 reuse operations.


## Final repository-head verification

After ABI-12 source qualification in CI [#531133](https://github.com/zharia/HyrxMQ/actions/runs/53113366185), the qualification matrix, failure record, deployment envelope, roadmap, project status metadata and HyrxWASM README were reconciled in documentation commit `c69ab1d6ba1d25241d1bc22a83c25272871f9c5c`. Full-repository CI [#531138](https://github.com/zharia/HyrxMQ/actions/runs/53113890729) then passed all four jobs on that documentation head. No source-code changes followed the ABI-12 source commit.


## ABI-11 — additional raw ABI boundary evidence

Full-repository CI [53111679232](https://github.com/zharia/HyrxMQ/actions/runs/53111679232) passed all four jobs on source commit b529a1a26827b9dd211248c5fc03e406fe40c129. The increment qualifies allocator invalid-free no-op behaviour, exact/oversized payload and header output buffers, empty payload/header reads, empty-topology listing contracts and destructive queue/exchange deletion semantics.

The native and ASan/UBSan suites each passed 15 tests. Six seeded fuzz campaigns passed. The 50,000-cycle actual-WASM smoke completed in 334.3 ms; the 250,000-cycle soak completed in 1,672.3 ms with stable post-warm-up linear memory of 1,900,544 bytes. Bounded 16 MiB exhaustion/recovery passed with 14 allocations, seven reuse allocations and 15,990,784 bytes final linear memory. Chromium, Firefox and WebKit browser compatibility, persistent broker image and Build/Router regression all passed.

The component disposition remains unchanged: these results strengthen the tested ABI contract but do not close all 35-export argument/error partitions or establish a production deployment envelope. Remaining practical gaps include zero-size allocation under forced exhaustion, identifier exhaustion, counter saturation, selected allocation-failure/error-precedence combinations and deployment-owner decisions for browser versions, session duration, per-instance memory, concurrency and worker/tab lifecycle.


## ABI-12 — bounded allocator exhaustion edge

Full-repository CI [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) passed all four jobs on source commit b26b7157fd9ca245b809746f06a0d55675db08f1. The bounded 16 MiB module was filled with 14 one-MiB allocations and 33,957 minimum-sized allocations. A subsequent zero-size allocation failed with ALLOCATION_FAILED; after releasing a block, zero-size allocation succeeded and the allocator recovered. Seven reuse allocations passed. The 250,000-cycle actual-WASM soak completed in 1,835.3 ms with stable post-warm-up linear memory of 1,900,544 bytes.

This closes the practical zero-size-allocation-at-exhaustion invariant. It does not establish behaviour at the full 32-bit address-space ceiling, identifier exhaustion or counter saturation, and it does not change the trusted-host-only raw pointer boundary or production deployment disposition.
