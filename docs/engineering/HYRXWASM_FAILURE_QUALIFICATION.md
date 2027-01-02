# HyrxWASM Failure Qualification Record

**Repository:** `zharia/HyrxMQ`  
**Component:** `src/hyrx_wasm`  
**Status date:** 1 January 2027  
**Latest passing qualification source commit:** `b26b7157fd9ca245b809746f06a0d55675db08f1` (ABI-12).  
**Latest source qualification CI:** [run 53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) — all four jobs passed. The final documentation reconciliation was verified by [run 53113890729](https://github.com/zharia/HyrxMQ/actions/runs/53113890729), all four jobs passed.

## ABI inventory

**Latest source qualification CI:** [#531133](https://github.com/zharia/HyrxMQ/actions/runs/53113366185), all four jobs passed. This run includes ABI-12 zero-size allocation failure and recovery at true bounded-memory exhaustion, ABI-11 allocator invalid-free guards, exact/oversized payload and header buffers, empty-topology listings, destructive queue/exchange deletion semantics, ABI-10 maximum prefetch and UINT64_MAX identity, native/sanitizer/fuzz tests, actual-WASM soak/exhaustion and Chromium/Firefox/WebKit compatibility.

**Current remaining work:** finish only the residual per-export argument/error/lifecycle partitions explicitly listed in the ABI matrix; select the deployment browser/device/session/memory/concurrency envelope; and reopen broader allocation-failure interleaving only if a new allocation-bearing path or concrete invariant justifies it. The direct and exchange-routed six-position live-delivery allocation sweeps are qualified. The invariant-to-evidence review and component release disposition are recorded in [HYRXWASM_RELEASE_DISPOSITION.md](HYRXWASM_RELEASE_DISPOSITION.md).

The public header contains 35 exported function declarations. The export-by-export argument, return/error, evidence and remaining-test inventory is maintained in [HYRXWASM_ABI_QUALIFICATION_MATRIX.md](HYRXWASM_ABI_QUALIFICATION_MATRIX.md). The matrix is a plan/evidence index; entries marked targeted or partial must not be read as exhaustive qualification.

## Purpose and qualification boundary

This record distinguishes executed tests from untested or unsupported scenarios. A failure test is accepted only when it verifies the returned status **and** the relevant state/accounting invariants afterwards.

HyrxWASM is an in-memory, single-instance, single-threaded WASM engine. The raw C ABI is a trusted-host interface; the JavaScript facade is the supported application boundary. It is not an AMQP network client. Persistence, replication, cross-instance messaging, shared-memory concurrency and recovery after instance destruction are not promised by this component.

## Previous passing baseline evidence

The full CI run passed:

- Native regression suite.
- AddressSanitizer and UndefinedBehaviorSanitizer suite.
- Six seeded coverage-guided campaigns, 50,000 executions each (300,000 total): topic matcher, engine state, independent single-queue FIFO model, independent multi-queue routing model, independent dynamic topology/routing model and raw ABI metadata.
- Raw WASM build and JavaScript syntax validation on Node.js 22.24.0.
- Actual WASM/JavaScript smoke, including the new raw ABI boundary assertions below.
- 250,000-cycle actual-WASM soak with message/accounting invariants and stable linear memory after allocator warm-up.
- Bounded 16 MiB WASM memory exhaustion and recovery.
- Production broker image and Build/Router regression jobs.

Fuzz corpora: [artifact 18355937492](https://github.com/zharia/HyrxMQ/actions/runs/53029285010/artifacts/18355937492), retained for 30 days.

## Newly tested raw ABI failure cases

| Case | Expected result | State-integrity assertion |
|---|---|---|
| Reinitialise with queue capacity 65,537 | Reject with `INVALID_ARGUMENT` | Existing engine and existing queue remain available |
| Metadata blob missing its final value NUL | Reject with `INVALID_ARGUMENT` | Destination queue depth remains zero |
| Null payload pointer with non-zero payload length | Reject with `INVALID_ARGUMENT` | Destination queue depth remains zero |
| Payload output buffer too small | Return zero with `BUFFER_TOO_SMALL` | Delivery remains readable through a correctly sized retry |
| Header output buffer too small | Return required byte count with `BUFFER_TOO_SMALL` | Metadata remains readable and unchanged |
| ACK after successful ACK | Reject with `INVALID_DELIVERY` | No second settlement is applied |
| Reject after successful ACK | Reject with `INVALID_DELIVERY` | No requeue occurs |
| Unregister the same consumer twice | Second call returns `NOT_FOUND` | Consumer accounting remains consistent |
| Null statistics output pointers | Reject with `INVALID_ARGUMENT` | No memory write is attempted |
| Queue-list size query / short-buffer path | Return required size with `BUFFER_TOO_SMALL` | Correctly sized retry returns the list |

The first run exposed two test-fixture issues: a raw string helper initially emitted the two characters backslash and zero rather than a NUL byte, and the soak's final queue count did not include the new test queue. Both were corrected. The final CI run above passed the complete suite.

## Existing tested coverage

| Area | Evidence |
|---|---|
| Allocator misuse | Invalid, duplicate, interior and out-of-range frees; fragmentation, coalescing, reuse, guard bytes and overlap checks |
| Allocation failure | Construction and publication allocation injection; rollback and subsequent successful operations |
| Metadata | Malformed UTF-8, truncated encodings, duplicate/empty/oversized headers, blob limits and exact accepted-input round trips |
| Routing/topology | Direct, topic and fanout; bind/unbind; deletion/recreation; deduplicated destinations; atomic capacity failure |
| Delivery | FIFO, ownership, prefetch, ACK, reject/requeue, redelivery, cancellation and queue accounting |
| Lifecycle | Failed fetch, malformed module, injected instantiate failure, failed replacement, repeated shutdown/reinitialisation and recovery |
| Runtime memory | 50,000-cycle smoke, 250,000-cycle soak, stable post-warm-up linear memory, bounded 16 MiB exhaustion/recovery |

## Outstanding work and explicit exclusions

| Area | Status | Required next evidence |
|---|---|---|
| Exhaustive ABI matrix | Partial | Enumerate every exported function and its valid/invalid argument classes, return sentinel, error code and state invariants. Current tests are targeted, not exhaustive. |
| Small-state exhaustive model | Outstanding | Enumerate bounded delivery, settlement, cancellation, deletion and recreation states; compare against independent models. |
| Maximum topology | Outstanding | Test 256 queues, 256 exchanges and 1,024 consumers, including the first rejected over-limit operation and unchanged state. The current dynamic topology model has four queues. |
| Maximum payload | Partial | Wrapper accepts 16 MiB and rejects 16 MiB + 1; the exact 16 MiB payload has not yet been round-tripped end to end. |
| Browser compatibility | Outstanding | Current actual-WASM evidence is Node.js 22.24.0. Qualify the supported Chromium, Firefox and WebKit versions before claiming cross-browser compatibility. |
| Host/browser termination | Contract boundary | Instance destruction loses in-memory state. Test application recreation semantics separately; no message recovery after tab/process death is promised. |
| Long-duration soak | Conditional | Multi-hour/multi-day soak and free-list telemetry depend on an agreed session lifetime and memory budget. Current 250,000-cycle soak is not a multi-day soak. |
| Host interruption/re-entrancy | Unsupported/not applicable | Current API has no asynchronous callback surface; calls are synchronous and non-overlapping. Revisit only if the host contract changes. |
| Concurrency | Unsupported | Shared-memory WASM, overlapping calls and cross-instance synchronisation are outside ABI 1.x. |
| Transport/application integration | Separate layer | HyrxWASM is not an AMQP/WebSocket/TCP client. Test the eventual client and application integration separately. External ledger transaction atomicity and business idempotency belong to the application. |

## Release gates

1. Complete the per-export ABI matrix and small-state exhaustive model.
2. Exercise exact maximum payload and maximum topology limits.
3. Select and run the supported browser/runtime matrix.
4. Define deployment session lifetime and memory budget; run the corresponding extended soak.
5. Reconcile every public invariant with test evidence and record exclusions.
6. Review application-level idempotency, transaction boundaries and operational controls before any financial-message deployment decision.

**Current disposition (1 January 2027):** the latest component qualification tranche passes full CI #531091. The documented finite failure and state-model evidence is green; residual per-export ABI partitions and deployment-owner decisions remain open. Do not claim exhaustive coverage, formal verification, crash-free operation, financial-sector certification or production financial-message readiness.


## Maximum-capacity and maximum-payload tranche — implemented, awaiting CI

The next test batch now exercises the configured maxima in the actual WASM/JavaScript runtime:

- Exactly 256 queues are declared; the 257th is rejected with `CAPACITY_EXCEEDED`, and the final accepted queue remains present.
- Exactly 256 exchanges are declared (including the four built-in exchanges); the 257th is rejected with `CAPACITY_EXCEEDED`, and the final accepted exchange remains present.
- Exactly 1,024 bindings are added to one exchange; the next distinct binding is rejected with `CAPACITY_EXCEEDED`. A message using the last accepted binding is then published to verify routing remains intact.
- Exactly 1,024 consumers are registered; the next registration is rejected with `CAPACITY_EXCEEDED`. Queue, exchange and consumer counts are checked after rejection.
- An exact 16 MiB payload is published, delivered, read back and compared byte-for-byte before acknowledgement. This closes the prior gap between wrapper acceptance and actual maximum-size message round-trip.

These checks are committed but are not counted as passed until the corresponding full CI run completes successfully. If the runtime or memory budget makes the exact maximum payload infeasible, the failure must be diagnosed and the supported envelope explicitly revised rather than weakening the assertion silently.


The first CI execution of this tranche reached the actual-WASM smoke and found an assertion error in the test's expected exchange-list length: the ABI's exchange listing intentionally omits the unnamed default exchange. The engine had correctly rejected the 257th total exchange; the test expected 256 visible names rather than 255. The assertion now accounts for the unnamed default while still checking the over-limit error and final named exchange. This was a test expectation correction, not an engine change. The corrected test is pending its next CI execution. The subsequent run 53031405412 found the remaining exchange-count assertion still expected 256 visible names. `listExchanges()` omits the unnamed default exchange, so the expected visible count is 255 while the engine's total exchange capacity remains 256. This second test-fixture assertion is corrected in the next commit; maximum-capacity and maximum-payload results remain unqualified until CI passes.


The corrected run 53031405412 exposed a second occurrence of the same fixture assumption in the consolidated capacity-count assertion: `listExchanges()` returns 255 named entries when the 256-slot total includes the unnamed default exchange. The engine's capacity enforcement remains correct; the smoke assertion is corrected to 255. The actual-WASM smoke therefore still has not passed this tranche, and the exact-limit payload and remaining soak/memory steps were skipped by CI.


## Latest work update — ABI inventory and maximum-boundary correction

The maximum-boundary test correction is committed at `367ee498328dce4e49edd742897432a6240ceb6e`. It changes the visible exchange-list expectation from 256 to 255 because the unnamed default exchange occupies one of the 256 engine slots but is not listed. The exact 16 MiB payload round-trip remains part of the same test tranche. CI run [53031779127](https://github.com/zharia/HyrxMQ/actions/runs/53031779127) is the current validation run; until it completes successfully, neither maximum topology nor the exact maximum payload is counted as passed.

The 35-export ABI matrix is now present. Its next implementation work is divided into ABI-01 through ABI-04 batches. It deliberately marks direct raw ABI coverage as partial where tests currently exercise only the JS facade or a related wrapper path. Small-state exhaustive state exploration, browser compatibility and deployment-duration soak remain outstanding. Browser versions, session lifetime and memory budget are explicit decisions to obtain rather than assumptions to invent.


## Maximum-boundary tranche — passed

Full-repository CI [53032013895](https://github.com/zharia/HyrxMQ/actions/runs/53032013895) passed all three jobs, including the corrected HyrxWASM qualification job. The actual-WASM smoke passed all 50,000 cycles in 329.5 ms; the 250,000-cycle soak passed in 1,531.8 ms. Both reported stable linear memory of 1,638,400 bytes after warm-up. The bounded 16 MiB module exhaustion/recovery test passed after 14 allocations with 7 reuse operations and reached 15,990,784 bytes. The exact maximum-topology checks and exact 16 MiB message round-trip also passed.

Fuzz corpus artifact: [18356468338](https://github.com/zharia/HyrxMQ/actions/runs/53032013895/artifacts/18356468338) (30-day retention). The HyrxWASM job used Ubuntu Clang 21.1.8 and Node.js 22.24.0. The production broker image and Build/Router regression jobs also passed in the same run.

This closes the maximum-topology and maximum-payload test gap. It does not close the per-export ABI matrix, bounded exhaustive state model, browser compatibility matrix or deployment-duration envelope. The ABI matrix remains the source of truth for per-export coverage and is intentionally explicit about partial evidence.


## ABI batch result — 31 December 2026

ABI-01 through ABI-04 now have direct raw-export tests in the actual-WASM smoke suite and passed [full CI run 53035648013](https://github.com/zharia/HyrxMQ/actions/runs/53035648013). The tests cover scalar/error/topology paths, both publish families and metadata, consumer/delivery/settlement paths, and stats/list output-buffer contracts. They include state-preservation checks, exact/short output buffers and a high-bit unsigned message ID regression.

The new tests exposed and fixed a JS facade defect: WebAssembly `i64` results arrive as signed JavaScript BigInts even for C `uint64_t`; the facade now restores the unsigned bit pattern, while `readMetadata().messageId` retains the documented BigInt type. The raw `uint32_t` invalid-delivery sentinel `UINT32_MAX` appears as `-1` in JavaScript because WebAssembly `i32` results are signed. The ABI matrix documents both representation rules.

This batch improves direct coverage but does not complete exhaustive argument/error qualification for all 35 exports. Remaining work: per-export allocation-failure and lifecycle-precedence tests; bounded exhaustive delivery/settlement/cancellation/topology model; browser compatibility; a deployment/session memory envelope; and final invariant-to-evidence review.

Run 53035648013 also passed all six seeded fuzz campaigns (300,000 executions), native and sanitizer suites, 50,000-cycle smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery. Memory remained stable at 1,900,544 bytes after warm-up; exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. Fuzz artifact: [18359081271](https://github.com/zharia/HyrxMQ/actions/runs/53035648013/artifacts/18359081271).


## Bounded exhaustive model — first tranche passed

The first bounded delivery-state model passed as part of full CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624). It exhaustively enumerates 1,555 action traces up to depth four for one queue (capacity two), one prefetch-one consumer and six operations: publish, register, next, ACK, reject and cancel. An independent model checks payload/message identity, FIFO order, redelivery count, queue depth, capacity, settlement, cancellation and accounting after every transition.

The model's scope and explicit limitations are recorded in [HYRXWASM_EXHAUSTIVE_STATE_MODEL.md](HYRXWASM_EXHAUSTIVE_STATE_MODEL.md). This is bounded exhaustive evidence, not a proof. Two-consumer exploration, bounded topology exploration and deterministic allocation-failure transitions remain open (FSM-02 through FSM-04).


## Browser compatibility and deployment envelope update

The new browser job passed on Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2 (Playwright 1.66.1) in [run 53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607). The HyrxWASM job and browser job passed; the build-image job passed; the separate Router regression job was cancelled during cleanup. Therefore this run is **not** recorded as full-repository green. The last complete three-job pass is [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624).

Browser qualification currently covers pinned Playwright-managed desktop engines only. Minimum supported versions, branded Safari/Chrome/Edge, mobile browsers and deployment-specific CSP/worker behavior remain open. The deployment envelope now explicitly records the required external decisions: maximum session duration, per-instance memory budget, concurrent instance count, queue/consumer targets, browser minimum-version policy and worker/tab ownership. See [HYRXWASM_BROWSER_COMPATIBILITY.md](HYRXWASM_BROWSER_COMPATIBILITY.md) and [HYRXWASM_DEPLOYMENT_ENVELOPE.md](HYRXWASM_DEPLOYMENT_ENVELOPE.md).


## FSM-02 two-consumer model — awaiting CI

A second bounded exhaustive model has been implemented in `wasm_smoke.mjs`: 16,105 traces up to depth four over 11 operations, two consumers, prefetch one each and shared queue capacity two. It checks capacity, FIFO, delivery identity/count, accounting, cancellation redelivery and cross-consumer ACK/reject ownership. Candidate commit `0cdb761bb67c566dbf3c074c4a9c10f1f55e428b`; CI run [53037985759](https://github.com/zharia/HyrxMQ/actions/runs/53037985759) is pending. The FSM-01 single-consumer model remains the latest passing exhaustive-model evidence until this run passes.

The Chromium/Firefox/WebKit compatibility job passed in run [53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607). That workflow was cancelled in its unrelated repository-regression job after the browser job completed; the current CI run is repeating it alongside FSM-02.


## FSM-02 and browser matrix — passed

Full-repository CI [53038129209](https://github.com/zharia/HyrxMQ/actions/runs/53038129209) passed all four jobs. In addition to the prior 1,555-trace single-consumer model, the HyrxWASM job passed FSM-02: 16,105 traces up to depth four for two consumers, prefetch one each, shared queue capacity two, per-consumer delivery/settlement/cancellation and cross-consumer ownership rejection. The same run passed the Playwright-managed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2 browser matrix.

The HyrxWASM job also passed six seeded fuzz campaigns (300,000 executions), native and sanitizer suites, actual WASM/JS smoke, maximum topology, exact 16 MiB payload, 250,000-cycle soak (1,773.0 ms; stable reported memory 1,900,544 bytes) and bounded-memory exhaustion/recovery (15,990,784 bytes; 14 allocations, 7 reuse operations). Corpus artifact: [18358953408](https://github.com/zharia/HyrxMQ/actions/runs/53038129209/artifacts/18358953408).

Remaining qualification work is FSM-03 bounded topology exploration, FSM-04 deterministic allocation-failure state exploration, residual per-export error/argument partitions, minimum-browser-version selection and deployment-specific session/memory decisions.


## FSM-03 bounded topology model — passed

Full-repository CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163) passed the third bounded state model: 2,801 traces up to depth four across queue declaration, direct exchange declaration, bind, unbind, publish, queue deletion and exchange deletion. The model checks duplicate/missing operations, unroutable results, queue capacity, binding cleanup on deletion/redeclaration, queue depth and accounting. The finite model is one queue, one exchange and one routing key; existing seeded fuzz campaigns continue to cover multi-queue and dynamic topology.

FSM-01, FSM-02 and FSM-03 now pass. FSM-04 deterministic allocation-failure state exploration remains outstanding, alongside residual per-export negative/error partitions, browser minimum-version selection and deployment-specific session/memory decisions. CI run 53038797163 passed all four jobs; fuzz corpus artifact [18360108348](https://github.com/zharia/HyrxMQ/actions/runs/53038797163/artifacts/18360108348).


## Current qualification disposition — 31 December 2026

Full CI [53040123936](https://github.com/zharia/HyrxMQ/actions/runs/53040123936) passed all four jobs. The HyrxWASM job passed the 15-test native suite and its ASan/UBSan counterpart, six seeded fuzz campaigns (300,000 executions), actual-WASM smoke, maximum topology and exact 16 MiB payload, FSM-01 (1,555 traces), FSM-02 (16,105 traces), FSM-03 (2,801 traces), FSM-03B (16,105 traces), raw ABI allocation-site failure sweeps, the 35-export surface check, 250,000-cycle soak and bounded-memory exhaustion/recovery. The browser job passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.

The 250,000-cycle soak completed in 1,219.1 ms with stable post-warm-up linear memory of 1,900,544 bytes. Bounded-memory exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. Fuzz corpus artifact: [18359968800](https://github.com/zharia/HyrxMQ/actions/runs/53040123936/artifacts/18359968800).

The raw ABI allocation-failure batch sweeps engine replacement (six allocation positions), queue creation (four), exchange creation, `hyrx_alloc`, and all six allocations in direct-queue and exchange-routed metadata publication. Failed operations preserve the live engine, topology, queue depth and published accounting; successful retries pass. This is deterministic allocation-site coverage, not a formal proof or exhaustive exploration of every internal operation sequence.

Remaining work is narrower but material: residual per-export NULL/missing/lifecycle-precedence/error-code partitions; more than two queues, multiple exchanges and routing-key/exchange-type combinations in exhaustive topology exploration; broader allocation-failure state sequences; minimum browser-version and target-device policy; and deployment-specific session duration, memory, concurrency and worker/tab ownership decisions. The component remains in-memory and single-threaded; no persistence, replication or post-destruction recovery is promised.


## ABI-05 raw pointer-position qualification — passed

The actual-WASM smoke in full CI [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) now exercises NULL at every string-pointer position for bind/unbind, NULL delete and lookup names, NULL queue in prefetch registration, invalid zero consumer identities for unregister/ACK/reject, NULL route/payload/destination/header pointers in both metadata publish exports, and NULL payload/header output buffers with valid deliveries. Each failure asserts the exact raw error code; publish failures also assert unchanged queue depth. The raw ABI test cases execute sequentially so that the error register is checked before subsequent inspection calls can overwrite it.

The ABI matrix remains the authoritative per-export inventory. These cases narrow, but do not eliminate, the outstanding lifecycle, missing-entity and error-precedence partitions.


## Latest qualification continuation — two-queue topology and lifecycle precedence

The two-queue topology model now enumerates **16,105 depth-four traces** across binding/unbinding, shared-exchange publication, queue deletion/redeclaration and exchange deletion/redeclaration. Its independent oracle checks per-queue depth and resource state, publication accounting, exact error outcomes and atomic failure when a destination is full. The same test change adds a header-to-WASM export inventory assertion for all 35 public raw ABI functions. Source commit: `f1eb05d54cabff774fb29f36e33651461ddaceff`.

The next commit, `770263538d243a898519c70a67e1ef742834e134`, adds raw ABI lifecycle-precedence qualification. In CI run [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583), the HyrxWASM native/WASM job and browser compatibility job completed successfully; the broker-image job also completed successfully. The Build/Router job was still running at the time of this update, so the run is **not yet recorded as full-repository green**.

The native/WASM job also passed the seeded topic, engine-state, single-queue, multi-queue, dynamic-topology and metadata campaigns; the actual-WASM smoke; the 250,000-cycle soak; and bounded-memory exhaustion/recovery. This evidence extends the previous ABI-05 and allocation-site sweeps but does not close every remaining per-export negative argument, lifecycle precedence or allocation-failure state sequence.

### Remaining HyrxWASM qualification

1. Complete the current full-repository CI run and record its final conclusion.
2. Reconcile every remaining row in the 35-export ABI matrix; preserve exact error-register and no-mutation assertions.
3. Extend exhaustive topology beyond two queues and one exchange only where the bounded state space can be enumerated deterministically and reported honestly.
4. Extend FSM-04 from selected allocation-site sweeps to bounded operation-sequence exploration across allocation-bearing transitions.
5. Define the browser deployment envelope (minimum supported engine versions, target devices, session lifetime, memory ceiling, instance concurrency and worker/tab lifecycle) before prescribing longer-duration soak tests.
6. Complete the invariant-to-evidence review and explicit release disposition. A green test suite is not, by itself, production or financial-workload certification.


## Full-repository qualification result — 31 December 2026

CI run [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583) completed with **all four jobs passing** on commit `770263538d243a898519c70a67e1ef742834e134`: Build/Router regression, HyrxWASM native/module build, Chromium/Firefox/WebKit compatibility and persistent broker image.

The HyrxWASM job passed native regression and ASan/UBSan, six seeded fuzz campaigns at 50,000 executions each, actual-WASM/JS smoke, the 250,000-cycle soak and bounded-memory exhaustion/recovery. The soak completed in 1,190.5 ms with 1,900,544 bytes of stable post-warm-up linear memory. Exhaustion/recovery passed with 14 allocations and 7 reuse operations at 15,990,784 bytes. Fuzz corpora are retained in [artifact 18361832715](https://github.com/zharia/HyrxMQ/actions/runs/53042317583/artifacts/18361832715).

The browser job passed the pinned Playwright-managed desktop builds: Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. This is not a minimum-version guarantee, nor proof of branded Safari/iOS, mobile browser, CSP/offline or worker-lifecycle compatibility.

### Remaining work after this pass

- Finish the residual per-export argument/error/lifecycle matrix; the 35-export inventory is guarded, but untested cells remain explicitly open.
- Extend FSM-04 from selected deterministic allocation-site sweeps to bounded allocation-failure operation sequences and verify state/accounting invariants after each transition.
- Consider exhaustive topology beyond two queues/one direct exchange only with an explicit tractable state bound; the existing six seeded campaigns already provide broader randomised topology coverage but are not exhaustive.
- Define the deployment envelope (supported browser versions/devices, session lifetime, memory ceiling, instance concurrency and worker/tab lifecycle) before setting longer soak duration.
- Complete the invariant-to-evidence review and release disposition. Do not infer production or financial-workload suitability from this CI result.

No persistence, replication, remote transport, concurrent/shared-memory calls or cross-instance delivery is introduced by this qualification.


## ABI-07 — zero-size allocator contract added

The raw actual-WASM smoke now verifies the allocator's defined zero-size behaviour: `hyrx_alloc(0)` returns a non-NULL freeable pointer, and the host can read/write the allocator's one-byte normalised region. This test is committed in `fc6b7faa28abb655464e79a3b4c5bb9107035212`. Full-repository CI [53043104449](https://github.com/zharia/HyrxMQ/actions/runs/53043104449) passed all four jobs, qualifying this single zero-size success case. Repeated zero-size allocations and zero-size requests under exhaustion remain unqualified.

The preceding ABI matrix was also reconciled against executable coverage: six independent NULL statistics-output cases and queue/exchange listing size-query, short-buffer sentinel and exact-size terminator checks are present in the actual-WASM smoke. This corrects stale residual descriptions; it does not expand the tested contract beyond those cases.


## FSM-04 direct live-delivery preservation — historical implementation entry (qualified by CI #531008)

Commit `a6f203186a03b762dae493b70016c206563852f8` strengthens the direct metadata-publish allocation sweep. Each of the six injected allocation failures now occurs while a prefetch-one consumer owns a previously delivered baseline message. The test proves the failed publish leaves that delivery's payload and ownership intact, does not change publication/delivery/acknowledgement accounting, and permits a subsequent successful ACK. It also verifies the raw allocation error before later calls can overwrite the error register. This adds state-preservation evidence around a live in-flight message; it does not yet exhaust allocation failures across all operations, all consumer counts, or all interleavings. Full-repository CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891) passed all four jobs against the corrected test source. The exchange-routed in-flight sequence is now added separately; its CI qualification is pending.


## Qualification harness correction and raw error-clear idempotence — historical entry (superseded by CI #531008 and #531081)

The first run for the live-delivery FSM-04 change, [CI #470](https://github.com/zharia/HyrxMQ/actions/runs/53100445314), failed in the native allocation test at the publication-counter assertion. The assertion's expected value was then changed to snapshot the committed baseline publication counter directly after each baseline publish, so the injected operation is compared against observed pre-failure state rather than a locally derived value. This correction is commit `3b67fd5bf216d64cade54f8f2333385f10d184bf`; CI #471 is running. Run #470 was cancelled during the subsequent workflow replacement and is not a qualification pass.

A further raw actual-WASM smoke assertion now repeats `hyrx_clear_error` while the register is already clear and verifies that the register remains `NONE`. This is commit `9bc56ceb61a45b03fb51339fcf46c2056bb1ca89`; the corresponding full CI run #472 is queued. The ABI matrix rows for ABI version, raw error-code observation and error-clear idempotence have been reconciled with the existing executable assertions.


## FSM-04 test-harness correction — 1 January 2027

CI run [53100560522](https://github.com/zharia/HyrxMQ/actions/runs/53100560522) exposed a test-harness defect in the new live-delivery sequence: the test called the raw `hyrx_stats` export with selected NULL output pointers and then interpreted the untouched local variables as counter snapshots. The ABI contract intentionally rejects the call when any output pointer is NULL; it does not provide partial-output semantics. This was a test defect, not evidence that acknowledgement accounting in the engine was broken.

The test now supplies all six non-NULL output pointers for every counter snapshot, preserving the documented raw ABI contract. Correction commit: `3db1d0bf67dfee56b2966c15a4cd66bbd13ddce5`. The corrected source passed all four jobs in full-repository CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891). The earlier run's native failure was a harness defect; it is not counted as a pass.


## FSM-04 exchange-routed live-delivery preservation — historical implementation entry (qualified by CI #531064)

Commit `22e533c40ad55eca7cb288baeeae03f4ee833d69` extends the six-position allocation-failure sweep for `hyrx_publish_with_metadata`. Each injected failure now occurs while a prefetch-one consumer owns a routed baseline delivery. The test verifies the baseline is delivered and readable, then checks that the failed routed publish returns the exact `ALLOCATION_FAILED` error, leaves ready depth at zero, preserves the in-flight payload, and leaves published/delivered/acknowledged counters unchanged. The original delivery is then ACKed and the acknowledgement counter is checked. The baseline uses the exchange's bound routing key. The source commit was followed by a correction to use that same bound key explicitly; final source commit: `6b8dd22431713862f93162e50365ec619d3f7d37`. Full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) passed all four jobs and qualifies this sweep.

This closes the previously identified gap between direct-queue and exchange-routed live-delivery failure sweeps, once CI passes. It remains a deterministic six-allocation-position test, not exhaustive exploration of every allocation-bearing operation, topology, consumer count or interleaving.

## Current verification — 1 January 2027

Full-repository CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891) passed all four jobs on corrected source commit `3db1d0bf67dfee56b2966c15a4cd66bbd13ddce5`: native/WASM, Chromium/Firefox/WebKit, Build/Router regression and persistent broker image. This qualifies the direct live-delivery FSM-04 test and its all-six-output-pointer stats snapshots. It does not yet qualify the subsequent exchange-routed live-delivery test.


## Full-repository verification — CI #475

Full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681) completed successfully on source commit `6b8dd22431713862f93162e50365ec619d3f7d37`. All four jobs passed: HyrxWASM native/module build, Chromium/Firefox/WebKit compatibility, Build/Router regression and persistent broker image. This qualifies the exchange-routed FSM-04 six-position allocation-failure sweep with a live in-flight delivery. The direct-queue counterpart remains qualified by full CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891).

## ABI-08 — CI qualified in full-repository run #531081

Commit `62e2383ed03c7dca251a010dea96e01f17b02795` adds repeated zero-size allocation/uniqueness/guard/reuse checks and raw invalid-delivery sentinel/error assertions for all delivery inspection accessors, plus valid empty-delivery raw size and metadata checks. Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs and qualifies these assertions.

## Remaining qualification work

- ABI-11 closes the practical allocator invalid-free no-op, exact/oversized payload and header output, empty-topology listing, and destructive queue/exchange deletion partitions. Continue only the residual per-export argument, lifecycle-precedence and allocation-failure cells listed in the 35-export matrix; do not infer full ABI closure.
- All allocation-bearing public operations identified in the HyrxWASM source now have targeted allocation-site coverage. Decide whether an additional bounded multi-operation FSM-04 model adds material evidence; do not describe the existing deterministic sweeps as exhaustive interleaving proof.
- Expand topology only where the finite state space and trace bound can be stated and exhaustively enumerated.
- Select deployment browser versions, device targets, session duration, per-instance memory budget, concurrency and worker/tab lifecycle before asserting a production deployment envelope.
- The invariant-to-evidence review and component release disposition are recorded in HYRXWASM_RELEASE_DISPOSITION.md. Production deployment approval remains gated on deployment-owner inputs; component qualification does not certify a production or financial workload.


## ABI-09 — lifecycle-first prefetch validation correction — CI qualified

A source review identified an error-precedence inconsistency in `hyrx_consume_with_prefetch`: unlike the other engine-bound exports, it validated prefetch before checking engine initialisation. The implementation now returns `NOT_INITIALIZED` first. Raw actual-WASM assertions cover invalid and valid prefetch values against a shut-down engine. Source commits: implementation `6add07343791ebc116db470ba44fcb8852c4e46a`; test `1aa534af07c718ac6564b44c42ce92cef72b09f3`. Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs, qualifying the correction.


## Full-repository verification — CI #531081

Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs on main head `ae6ebe99c341822fa40d933dd459144f43607b27`. The HyrxWASM job passed 15 native regression tests and 15 ASan/UBSan tests, six seeded fuzz campaigns, the actual-WASM smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery. The new ABI-08 repeated zero-size allocator and invalid-delivery sentinel checks passed; ABI-09 lifecycle-first prefetch error precedence passed. Browser compatibility passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. The persistent broker image and Build/Router regression jobs also passed.

The 250,000-cycle soak completed in 1,885.0 ms with stable post-warm-up linear memory of 1,900,544 bytes. Bounded exhaustion/recovery passed with 14 allocations and 7 reuse operations at 15,990,784 bytes.

The prior queued run [53107975750](https://github.com/zharia/HyrxMQ/actions/runs/53107975750) was superseded and cancelled when a later push triggered CI #531081; it is not a qualification pass. CI #531081 is the authoritative full-repository result for ABI-08/09.


## ABI-10 — maximum boundary qualification increment — CI qualified

The latest raw actual-WASM smoke tranche adds maximum prefetch acceptance/rejection, unknown nonzero consumer ownership checks, UINT64_MAX message ID round-trip, and the 16/17 metadata-header count boundary with atomic failure. Source commits: `6119f0c6aed71c28d25d5385492c56f2fd3dda12`, `60a9e18e04af63b65d6f1ec82764c6fb9766d2a5`, `8e77d7dcd0d4b5473620c57eedcb2a2dbde498aa`. Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs, qualifying these boundary assertions.


## ABI-10 full-repository verification

Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs. ABI-10 maximum prefetch, invalid nonzero consumer, UINT64_MAX message ID and 16/17-header boundary assertions passed in the actual-WASM smoke. The 250,000-cycle soak passed in 1,282.8 ms with 1,900,544 bytes stable post-warm-up memory; bounded exhaustion/recovery passed with 14 allocations and 7 reuse operations. This closes the new ABI-10 gate; the residual matrix cells remain explicit.


## ABI-11 — raw allocator, output-buffer and deletion semantics — 1 January 2027

The actual-WASM smoke adds guarded invalid-free no-op checks, exact and oversized payload/header read buffers, empty payload/header NULL-buffer success, empty queue and built-in exchange listing contracts, and explicit destructive queue deletion semantics. Queue deletion returns the number of ready plus in-flight messages discarded, removes its consumers and bindings, and invalidates outstanding tags; recreation does not resurrect bindings. Exchange deletion removes the exchange while leaving its queue intact.

Full-repository CI [53111176136](https://github.com/zharia/HyrxMQ/actions/runs/53111176136) passed the buffer/allocator tranche across all four jobs. The deletion-semantics extension then passed full-repository CI [53111679232](https://github.com/zharia/HyrxMQ/actions/runs/53111679232), all four jobs. Native and ASan/UBSan suites each passed 15 tests; six seeded fuzz campaigns passed; browser compatibility passed Chromium, Firefox and WebKit; persistent broker image and Build/Router regression passed. The 250,000-cycle soak completed in 1,672.3 ms with 1,900,544 bytes stable post-warm-up linear memory; bounded 16 MiB exhaustion/recovery passed with 14 allocations, seven reuse allocations and 15,990,784 bytes final linear memory.

Residual ABI work remains explicit: the 32-bit linear-memory address-space ceiling beyond the bounded 16 MiB module; identifier exhaustion and counter saturation; remaining per-export allocation-failure and error-precedence combinations; and arbitrary invalid non-NULL host pointers outside the trusted-host contract.


## ABI-12 — zero-size allocation under bounded heap exhaustion — 1 January 2027

The bounded 16 MiB WASM exhaustion harness now fills the heap completely: after 14 one-MiB allocations it makes 33,957 additional minimum-sized allocations, then verifies that a zero-size allocation fails with ALLOCATION_FAILED. Releasing one block permits zero-size allocation again; subsequent reuse and engine operations confirm recovery. This closes the practical zero-size-at-exhaustion cell. Full-repository CI [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) passed all four jobs. The 250,000-cycle soak completed in 1,835.3 ms with 1,900,544 bytes stable post-warm-up memory; bounded exhaustion finished at 16,777,216 bytes with seven reuse allocations.

Still not proven: behaviour at the full 32-bit linear-memory address-space ceiling, consumer/delivery identifier exhaustion, 64-bit statistic saturation, selected allocation-failure/error-precedence combinations and hostile arbitrary non-NULL pointers. These are recorded as bounded or unreachable cases, not silently marked complete.


## ABI 1.3 content-property envelope tranche — 1 January 2027

The public raw ABI has advanced from 1.2/35 exports to 1.3/39 exports. Four additive exports provide exchange and direct-queue publish with opaque AMQP Basic content-header bytes, plus delivery content-property size/read. The message owns a copy of the bytes; fanout/queue cloning preserves them; the JS facade encodes/decodes Basic properties and typed headers.

Actual-WASM smoke now covers byte-exact content-property delivery, Basic property decoding, NULL and undersized output buffers with no partial write, invalid delivery sentinels, the 1 MiB property limit and rejection atomicity. Native C tests cover message clone preservation and direct/routed publish allocation-failure rollback with content-property buffers.

Full CI is pending for this source head. ABI rows 36–42 in the [42-export matrix](HYRXWASM_ABI_QUALIFICATION_MATRIX.md) are implemented but not yet promoted to CI-qualified. Remaining semantic gaps include full AMQP method equivalence, declaration flags/arguments, no-local and byte-based QoS, embedded transactions, full error choreography, and live custom Hyrx AMQP 0-9-1 WebSocket binding broker/browser interoperability.


## ABI 1.4 queue purge tranche — 1 January 2027

The public ABI now reports version 1.4 and contains 40 exports. `hyrx_purge_queue` removes ready messages from both queue-ready stores while leaving in-flight deliveries untouched. The embedded facade exposes the AMQP queue.purge operation. Native queue/engine tests and actual-WASM smoke cover purge counts, zero ready depth, missing queue and uninitialised-engine behaviour. CI qualification remains pending.


## ABI 1.5 — discard settlement tranche

The public ABI was version 1.5 with 41 exports at the discard tranche; ABI 1.6 now has 42 exports. The new hyrx_discard export removes an in-flight delivery without requeueing and releases consumer outstanding/prefetch accounting. HyrxEngine.discard exposes the primitive to the embedded facade; basic.reject and basic.nack now support both requeue=true and requeue=false. Actual-WASM smoke tests cover discard, queue-depth removal and repeated-settlement rejection. Full CI for the accumulated ABI 1.5 and AMQP client changes remains pending.


## ABI 1.6 — atomic multi-queue routing

ABI 1.6 adds `hyrx_publish_to_queues_with_envelope`. The engine resolves and deduplicates all destination queues, preflights queue capacity, clones the full message envelope for every destination, and only then mutates queue state. The embedded headers exchange uses this primitive, preventing partial delivery when a later matching queue is missing, full or cannot allocate. Native, raw-ABI and actual-WASM smoke tests cover successful routing and rollback. Full CI and exhaustive allocation/duplicate-destination qualification remain pending.



## Final full-CI qualification — ABI 1.6 and AMQP profile

Fast CI #1166 passed all four jobs on `febb2e31c661cba3d488f11070cb18e7ece8ae23`. The native/module job passed native regression, ASan/UBSan, six seeded fuzz campaigns, canonical semantic tests, actual-WASM API smoke, 250,000-cycle soak and bounded 16 MiB memory exhaustion/recovery. The package dry-run/content check and browser compatibility job passed. This supersedes earlier pending-CI statements for the accumulated ABI 1.6 and HyrxWASM AMQP changes.

This full-CI result does not remove the documented finite-model boundaries, trusted-host raw-pointer boundary or separate production deployment approval requirements.


## ABI 1.7 — borrowed payload view and ownership optimisation

ABI 1.7 adds `hyrx_payload_ptr(consumer_id, delivery_tag, out_size)`, returning a borrowed read-only payload pointer and byte length in one lookup. The supported JS wrapper makes an owned byte copy before settlement. Its borrowed-pointer lifetime ends on delivery settlement, queue deletion or shutdown. The message-clone path reference-counts immutable payload and content-property buffers; the pool drops a reference rather than recycling live storage. Exact-head CI must cover native, ASan/UBSan, fuzz, actual-WASM, Chromium/Firefox/WebKit browser checks and performance/soak evidence before this tranche is marked fully qualified.
