# HyrxWASM Deployment Envelope

**Status:** technical limits documented; deployment-specific session and memory budgets remain undecided.  
**Current CI evidence:** source qualification run [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) and final documentation-head run [53113890729](https://github.com/zharia/HyrxMQ/actions/runs/53113890729) both passed all four jobs; browser engine results are in [HYRXWASM_BROWSER_COMPATIBILITY.md](HYRXWASM_BROWSER_COMPATIBILITY.md).

## Established component contract

HyrxWASM is an in-memory, single-threaded, per-instance message engine. The following are not part of ABI 1.x and must not be inferred from its reliability tests:

- Persistence or crash recovery after instance/process destruction.
- Replication, cross-instance delivery or shared state.
- Remote TCP, TLS, WebSocket or AMQP transport.
- Shared-memory concurrency, thread safety or multi-tab coordination.

The JavaScript facade is the supported application boundary. Raw C/WASM exports require trusted, valid, in-bounds linear-memory pointers.

## Measured and tested boundaries

| Dimension | Current evidence | Interpretation |
|---|---|---|
| Payload size | Exact 16 MiB payload round-trip passes | 16 MiB is the tested maximum payload boundary, not a recommended steady-state payload size |
| Queue topology | 256 queues and 256 total exchanges pass | The unnamed default exchange occupies one of the 256 exchange slots |
| Bindings | 1,024 bindings on one exchange pass | Fixed engine boundary exercised |
| Consumers | 1,024 consumers pass | Fixed engine boundary exercised; this does not establish 1,024 consumers as a recommended deployment target |
| Queue capacity | Capacity-one and capacity-two cases, including exhaustion, pass | Queue capacity is per queue and should be chosen from the application's back-pressure policy |
| Soak | 250,000-cycle actual-WASM/JS soak passes | A finite cycle-count test, not a time-based session guarantee |
| Memory recovery | Bounded 16 MiB exhaustion/recovery passes | Recovery after allocation pressure is tested within the same live instance; it does not imply recovery after instance destruction |
| Browser | Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2 pass | Headless Linux, Playwright-managed desktop builds only |

The latest recorded 250,000-cycle soak completed in 1,773.0 ms with a stable reported linear-memory metric of 1,900,544 bytes after warm-up. The bounded-memory exhaustion/recovery test passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. These figures describe the CI workload and allocator instrumentation; they are not a universal per-instance memory guarantee.

## Deployment decisions still required

A defensible deployment envelope needs application-level limits that the component cannot infer:

| Decision | Why it matters | Current status |
|---|---|---|
| Maximum live instance/session duration | Determines whether cycle-count soak is sufficient and whether a time-based soak is needed | Open |
| Per-instance memory budget | Determines allowed queue capacity, payload mix, header size and recovery headroom | Open |
| Maximum concurrent instances | Each engine is isolated; total process/tab memory scales with instance count | Open |
| Consumer and queue targets | Engine maxima are not necessarily sensible operational targets | Open |
| Browser minimum-version policy | Current tests cover pinned latest Playwright engines only | Open |
| Worker/tab ownership model | Defines who owns an instance and when it is shut down | Open |

Do not invent these values or derive them from the 16 MiB payload limit. In particular, the reported stable-memory metric is workload-specific and cannot be used as the process memory budget.

## Proposed qualification gates once deployment targets are set

1. Parameterise the soak by both operation count and wall-clock duration.
2. Run the selected maximum session duration with the target message-size distribution, queue capacity, consumer count and header distribution.
3. Record allocator high-water mark, WASM linear-memory pages, allocation failures, recovery count and per-operation latency percentiles.
4. Repeat the soak at the maximum supported number of concurrent instances.
5. Exercise orderly shutdown and reinitialisation at session boundaries; do not claim state recovery across shutdown.
6. Run the same profile on every browser/runtime version included in the support policy.

## Explicit current disposition

The component-level finite limits and current desktop browser compatibility are tested. A production deployment envelope is **not yet signed off** because the maximum session duration, memory budget, instance count and minimum browser versions have not been supplied or selected. This is a product/runtime decision, not a missing engine guarantee that can be responsibly guessed.


The latest full-repository CI run [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) passed the broker image, HyrxWASM, browser compatibility and Build/Router jobs. The HyrxWASM job includes FSM-01 (1,555), FSM-02 (16,105), FSM-03 (2,801) and FSM-03B (16,105) traces, plus raw ABI allocation-failure sweeps and the 35-export surface assertion. The 250,000-cycle soak completed in 1,219.1 ms with 1,900,544 bytes stable post-warm-up linear memory; bounded exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. The browser job passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.


The latest run [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) also passed ABI-05 raw pointer-position tests, including NULL argument positions for bind/unbind and metadata publishing, invalid consumer identities, and NULL output buffers for valid deliveries. The tests verify state preservation and exact error codes.


The latest full-repository verification [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) passed all four jobs on source commit `6b8dd22431713862f93162e50365ec619d3f7d37`, including the exchange-routed live-delivery allocation-failure sequence. A subsequent raw ABI smoke increment (`62e2383ed03c7dca251a010dea96e01f17b02795`) adds repeated zero-size allocator and invalid-delivery accessor checks; it is awaiting CI and does not alter the established deployment envelope.


Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs, including the latest ABI-08/09 source increment. The 250,000-cycle soak completed in 1,885.0 ms with stable post-warm-up linear memory of 1,900,544 bytes; bounded-memory exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. These remain CI workload measurements, not deployment budgets or time-based session guarantees.


Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs including the ABI-10 raw ABI boundary tranche. The 250,000-cycle soak passed in 1,282.8 ms with 1,900,544 bytes stable post-warm-up memory; bounded exhaustion/recovery passed with 14 allocations and 7 reuse operations at 15,990,784 bytes. These are CI workload measurements, not deployment memory/session budgets.


## Latest ABI-11 qualification evidence — 1 January 2027

Full-repository CI [53111679232](https://github.com/zharia/HyrxMQ/actions/runs/53111679232) passed all four jobs on source commit b529a1a26827b9dd211248c5fc03e406fe40c129. The actual-WASM smoke now covers guarded invalid frees, exact/oversized payload and header buffers, empty reads, empty-topology listings and destructive queue-deletion semantics. The 250,000-cycle soak completed in 1,672.3 ms with stable post-warm-up linear memory of 1,900,544 bytes; bounded 16 MiB exhaustion/recovery passed with 14 allocations and seven reuse operations at 15,990,784 bytes. These are CI workload measurements, not deployment memory/session budgets.


## ABI-12 allocator exhaustion result — 1 January 2027

Full-repository CI [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) passed all four jobs. The bounded 16 MiB module now fills its remaining heap with 33,957 minimum-sized allocations after the 14 one-MiB allocations, verifies zero-size allocation fails with ALLOCATION_FAILED, then frees one block and verifies zero-size allocation succeeds. Seven reuse allocations pass; final memory reaches 16,777,216 bytes during exhaustion. The 250,000-cycle soak completed in 1,835.3 ms with stable post-warm-up memory of 1,900,544 bytes. These remain CI workload measurements, not deployment memory/session budgets.
