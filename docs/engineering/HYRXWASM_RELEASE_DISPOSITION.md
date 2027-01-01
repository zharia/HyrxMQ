# HyrxWASM Release Disposition

**Assessment date:** 1 January 2027  
**Component:** HyrxWASM ABI 1.2  
**Disposition:** component-level qualification is substantially evidenced within the stated test envelope; production deployment approval remains withheld pending explicit deployment requirements and the latest source CI result.

## Decision summary

HyrxWASM has meaningful, repeatable evidence for its in-memory, single-threaded, per-instance messaging contract. The evidence includes native regression and sanitizers, seeded fuzzing, actual-WASM tests, bounded reference-model traces, allocation-failure injection, browser-engine smoke, maximum configured topology, exact 16 MiB payload round-trip, a 250,000-cycle soak and bounded-memory exhaustion/recovery.

This is **not** a production certification, formal proof, financial-workload approval or guarantee of defect absence. The component is not a persistent broker, distributed messaging service or shared-memory concurrent runtime.

## Verified evidence

| Area | Evidence | Qualification boundary |
|---|---|---|
| Full repository integration | [CI #475](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) passed all four jobs on source commit 6b8dd22431713862f93162e50365ec619d3f7d37 | Qualifies the exchange-routed live-delivery allocation-failure sweep; later source commits require their own CI |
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

The current full-repository CI run is [#53107975750](https://github.com/zharia/HyrxMQ/actions/runs/53107975750), queued at the time of this assessment. Do not promote these new assertions to qualified until that run completes successfully. Earlier superseded runs #53107808521 and #53107970915 were cancelled and are not qualification passes.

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
- **Latest ABI-08/ABI-09 increment:** pending full CI #53107975750.
- **Production deployment approval:** **not approved** until the target deployment envelope is explicitly selected and its additional qualification gates pass.
- **Financial workload suitability:** not certified; application-level controls, persistence/durability requirements, operational controls and independent assurance are outside this component qualification.

The outstanding items are split between (a) a CI gate for the latest code increment and (b) deployment/product decisions requiring owner input. No test-only change can legitimately close the latter.
