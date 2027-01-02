# HyrxWASM Raw ABI Qualification Matrix

**ABI:** 1.7 (`HYRX_WASM_ABI_VERSION = 0x00010007`)  
**Source of truth:** `src/hyrx_wasm/src/hyrx_wasm.h` and `src/hyrx_wasm/src/hyrx_wasm.c`  
**Inventory:** 43 public function declarations. `hyrx_alloc` is included despite its pointer return type.  
**Status:** inventory complete; execution coverage is targeted/partial by row. ABI-12 zero-size allocation failure/recovery at full bounded-memory exhaustion passed full CI [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185), following ABI-11 raw allocator, output-buffer, empty-topology and deletion qualification. The final documentation reconciliation was verified by CI [53113890729](https://github.com/zharia/HyrxMQ/actions/runs/53113890729), all four jobs passed. A row marked *targeted* means the listed path has evidence, not that the function's complete argument/error matrix has passed.

## Return and error conventions

- Integer and unsigned-integer functions generally use zero as failure/no-result, with `hyrx_last_error()` distinguishing the condition. Exceptions are explicitly listed below.
- `hyrx_delete_queue` and `hyrx_delete_exchange` return `-1` on failure.
- `hyrx_payload_size`, `hyrx_delivery_headers_size` and `hyrx_delivery_content_properties_size` use `UINT32_MAX` for invalid delivery at the C ABI. In JavaScript, WebAssembly exposes these `uint32_t` results as signed `i32`, so the sentinel is observed as `-1`.
- `hyrx_read_delivery_headers` returns `UINT32_MAX` for invalid delivery and the required byte count when capacity is insufficient. The invalid sentinel is observed as `-1` by JavaScript.
- `hyrx_stats` and `hyrx_free`/`hyrx_shutdown` are void; their effects and error register must be checked separately.
- Raw pointer arguments require valid in-bounds WASM linear-memory addresses. This matrix does not imply hostile-pointer safety.
- WebAssembly exposes `i64` results to JavaScript as signed `BigInt` bit patterns. The JS facade now restores unsigned values with `BigInt.asUintN(64, ...)`; `readMetadata().messageId` deliberately remains a `BigInt` for every value, including zero and values above `INT64_MAX`.

## Export-by-export matrix

| # | Export | Argument classes / boundary cases to qualify | Return and error contract | Current evidence | Remaining qualification |
|---:|---|---|---|---|---|
| 1 | `hyrx_abi_version` | No arguments; ABI constant | Exact ABI version | **Targeted:** raw actual-WASM export assertion checks ABI 1.7 | None for the constant/version value; keep the assertion tied to the export inventory |
| 2 | `hyrx_last_error` | No arguments; after success and each failure class | Current numeric error register | **Targeted:** raw actual-WASM assertions check exact codes for INVALID_ARGUMENT, ALREADY_EXISTS, NOT_FOUND, UNSUPPORTED, LIMIT_EXCEEDED, PREFETCH_LIMIT and INVALID_DELIVERY, plus NONE after success/clear | Raw numeric-code checks for every remaining distinct error and precedence pair |
| 3 | `hyrx_clear_error` | No arguments; clear nonzero and already-clear states | Void; next read is NONE | **Targeted:** raw actual-WASM clear/read after initial NONE and INVALID_ARGUMENT; repeated clear while already clear verifies idempotence | None for basic clear/idempotence; error-register interaction after every distinct failure remains part of row 2 |
| 4 | `hyrx_alloc` | Zero, ordinary, alignment, overflow, exhaustion, reuse | Pointer or NULL; allocation failure status | **ABI-12 (CI #531133):** normal and repeated zero-size allocations; exact full 16 MiB bounded-heap exhaustion using 14 one-MiB plus 33,957 minimum-sized allocations; zero-size allocation returns ALLOCATION_FAILED at exhaustion and succeeds after release; allocator reuse and engine recovery pass | 32-bit address-space ceiling beyond the bounded 16 MiB exhaustion module is not exercised |
| 5 | `hyrx_free` | NULL, valid, duplicate, interior, outside-heap pointer | Void; invalid frees are silently ignored by the WASM allocator; no error-register update is defined | **ABI-11 (CI #531116):** NULL, duplicate, interior and outside-heap invalid frees preserve a live 64-byte guard; valid free followed by duplicate free leaves the allocator usable | Arbitrary invalid non-NULL pointers remain outside the trusted-host contract |
| 6 | `hyrx_init` | Zero/max/over-max capacity; repeated init; allocation failure | 1 or 0 with INVALID_ARGUMENT/ALLOCATION_FAILED | **Targeted:** invalid replacement preserves live engine; raw ABI injection fails all six engine-construction allocation positions and verifies prior engine remains usable; ABI-11 verifies hyrx_init(0) succeeds | Exact maximum accepted capacity and remaining allocation-failure/lifecycle combinations |
| 7 | `hyrx_shutdown` | Initialized, uninitialized, repeated | Void; engine absent afterwards | **Targeted:** repeated shutdown/reinitialisation; raw post-shutdown matrix verifies engine-bound exports return NOT_INITIALIZED before argument validation, while allocator remains usable | None for the tested lifecycle sequence; concurrent calls remain unsupported |
| 8 | `hyrx_declare_exchange` | NULL/name; supported types 0–2; unsupported headers type 3; invalid type; duplicate; capacity | 1 or 0; INVALID_ARGUMENT, UNSUPPORTED, ALREADY_EXISTS, CAPACITY_EXCEEDED, ALLOCATION_FAILED | **Targeted:** duplicate, unsupported headers, invalid type, capacity and raw injected allocation failure | Complete direct raw NULL/type/lifecycle partitions and error precedence |
| 9 | `hyrx_declare_queue` | NULL/name; duplicate; capacity; allocation failure | 1 or 0; INVALID_ARGUMENT, ALREADY_EXISTS, CAPACITY_EXCEEDED, ALLOCATION_FAILED | **Targeted:** duplicate, maximum count, overflow and raw injected failure at all four queue-construction allocation positions with state preservation | Direct raw NULL/lifecycle partitions and combined failure precedence |
| 10 | `hyrx_bind_queue` | NULL in each string; missing queue/exchange; duplicate; binding limit; allocation failure | 1 or 0; INVALID_ARGUMENT, NOT_FOUND, ALREADY_EXISTS, CAPACITY_EXCEEDED | **Targeted:** topology model, duplicate semantics, binding capacity and raw NULL in each of the three string-pointer positions | Missing-entity ABI partitions and injected allocation failure |
| 11 | `hyrx_unbind_queue` | NULL in each string; missing exchange/queue/binding; repeated unbind | 1 or 0; INVALID_ARGUMENT/NOT_FOUND | **Targeted:** topology models, duplicate/missing semantics and raw NULL in each of the three string-pointer positions | Direct missing-entity/lifecycle return/error partitions |
| 12 | `hyrx_delete_queue` | NULL/name; missing; queue with ready and in-flight messages; bound queue; repeated delete | Message count or -1; INVALID_ARGUMENT/NOT_FOUND | **ABI-11 (CI #531116):** deletion returns the count of ready plus in-flight messages discarded, removes attached consumers and bindings, and invalidates outstanding delivery tags; queue recreation does not restore bindings | Destructive semantics are now explicit; arbitrary invalid pointers remain outside the trusted-host contract |
| 13 | `hyrx_delete_exchange` | NULL/name; missing; bound exchange; repeated delete | 0 or -1; INVALID_ARGUMENT/NOT_FOUND | **ABI-11 (CI #531116):** missing exchange returns NOT_FOUND; deleting a bound exchange removes it while leaving its queue intact; subsequent lookup confirms absence | None for the tested delete/recreate/binding sequence; arbitrary invalid pointers remain outside the trusted-host contract |
| 14 | `hyrx_has_queue` | NULL; existing/missing; before init/after shutdown | 1/0; errors distinguish invalid/uninitialised from absent | **Targeted:** existing and missing via facade | Raw NULL and lifecycle matrix |
| 15 | `hyrx_has_exchange` | NULL; existing/missing; before init/after shutdown | 1/0; errors distinguish invalid/uninitialised from absent | **Targeted:** exchange listing, routing and raw NULL argument | Direct raw positive/negative/lifecycle checks |
| 16 | `hyrx_publish` | NULL route/payload/exchange; empty/maximum/over-limit payload; missing exchange; unroutable; full destination; allocation failure | Routed destination count or 0; INVALID_ARGUMENT, LIMIT_EXCEEDED, NOT_FOUND, UNROUTABLE, CAPACITY_EXCEEDED, ALLOCATION_FAILED | **Targeted:** routed metadata publish and raw injected failure at all six message/clone allocation positions; state and accounting remain unchanged | Complete direct-export NULL/limit/error-precedence matrix |
| 17 | `hyrx_publish_to_queue` | NULL route/payload/queue; empty/maximum/over-limit payload; missing/full queue; allocation failure | 1 or 0; INVALID_ARGUMENT, LIMIT_EXCEEDED, NOT_FOUND, CAPACITY_EXCEEDED, ALLOCATION_FAILED | **Targeted:** direct publish and queue capacity paths; raw metadata variant fails all six allocation positions without state mutation | Complete direct raw NULL/limit/lifecycle matrix |
| 18 | `hyrx_publish_with_metadata` | All publish cases plus malformed/truncated/duplicate/empty/oversized/non-UTF-8 headers and uint64 message ID | Routed count or 0; publish errors plus INVALID_ARGUMENT for malformed metadata | **Targeted (CI #531064):** malformed metadata rollback and round-trip; all six raw allocation positions; live routed-delivery payload/ownership/accounting preservation and successful ACK | Remaining malformed-header corpus partitions and NULL/limit precedence |
| 19 | `hyrx_publish_to_queue_with_metadata` | All direct-publish cases plus metadata blob edge cases | 1 or 0; same metadata/direct-publish errors | **Targeted:** malformed metadata, NULL non-empty payload and all six raw allocation positions; direct-publish failures preserve an existing in-flight delivery, payload, ownership and accounting, followed by successful ACK; ABI-10 raw UINT64_MAX message ID and 16-header accepted/17-header atomic rejection cases passed full CI #531091 | Broader header corpus and NULL/limit/lifecycle partitions |
| 20 | `hyrx_consume` | NULL/missing queue; consumer capacity; identifier exhaustion; allocation failure | uint64 ID or 0; INVALID_ARGUMENT, NOT_FOUND, CAPACITY_EXCEEDED, IDENTIFIER_EXHAUSTED, ALLOCATION_FAILED | **Targeted:** 1,024-consumer boundary, queue-missing and raw NULL/prefetch NULL path | Identifier exhaustion and allocation failure |
| 21 | `hyrx_consume_with_prefetch` | NULL/missing queue; prefetch 0, 1, max, max+1; consumer limit | uint64 ID or 0; INVALID_ARGUMENT/LIMIT_EXCEEDED plus consume errors | **Targeted:** facade prefetch 1, 0 and 65,537; raw uninitialised-engine precedence tested with prefetch 0, 1 and 65,537; ABI-10 raw maximum 65,536 acceptance/unregister and 65,537 rejection passed full CI #531091 | Broader consumer-capacity and lifecycle combinations |
| 22 | `hyrx_next_message` | Unknown consumer; empty queue; prefetch reached; delivery-tag exhaustion | Tag or 0; NOT_FOUND, NO_MESSAGE, PREFETCH_LIMIT, IDENTIFIER_EXHAUSTED | **Targeted:** empty, FIFO, prefetch and delivery flow | Raw invalid consumer and identifier-exhaustion boundary |
| 23 | `hyrx_payload_size` | Valid empty/nonempty delivery; invalid consumer/tag; uninitialised | Length or UINT32_MAX; INVALID_DELIVERY/NOT_INITIALIZED | **Targeted:** raw non-empty and empty delivery sizes; invalid tag returns UINT32_MAX (JS `-1`) with exact INVALID_DELIVERY code; ABI-10 unknown nonzero consumer paired with a valid tag passed full CI #531091 | Broader lifecycle combinations |
| 24 | `hyrx_payload_ptr` | Consumer ID, delivery tag and writable four-byte `out_size` pointer; valid/empty delivery, invalid consumer/tag, NULL output, uninitialised | Borrowed read-only payload pointer or 0; writes payload length to `out_size`; INVALID_ARGUMENT, INVALID_DELIVERY or NOT_INITIALIZED | **ABI-1.7 implementation:** actual-WASM smoke checks pointer+length in one lookup, byte-exact pointer contents, invalid tag/consumer sentinels and NULL output rejection; JavaScript facade makes one owned copy before settlement | Complete lifecycle/error-precedence partitions and direct borrowed-pointer lifetime check across queue deletion/shutdown |
| 25 | `hyrx_read_payload` | Valid empty/nonempty; NULL output; short/exact/oversized buffer; invalid delivery | Bytes written or 0; INVALID_ARGUMENT, BUFFER_TOO_SMALL, INVALID_DELIVERY | **ABI-11 (CI #531116):** valid empty read with NULL/zero buffer; short-buffer no-write; exact and oversized buffers write only the payload length; invalid delivery returns the documented sentinel/error | Remaining lifecycle/error-precedence combinations only |
| 26 | `hyrx_delivery_message_id` | Valid zero/nonzero uint64; invalid delivery; uninitialised | uint64 ID or 0; INVALID_DELIVERY/NOT_INITIALIZED | **Targeted:** raw valid zero message ID on an empty-payload delivery, nonzero ID and invalid-tag zero sentinel with exact INVALID_DELIVERY code; ABI-10 UINT64_MAX round-trip through the raw publish export and JS facade passed full CI #531091 | Broader lifecycle combinations |
| 27 | `hyrx_delivery_count` | First delivery, repeated reject/redelivery, saturation, invalid delivery | Count or 0; INVALID_DELIVERY/NOT_INITIALIZED | **Targeted (CI #531081):** raw first-delivery count, redelivery count 2 and invalid-tag zero sentinel with exact INVALID_DELIVERY code | Saturation boundary and broader lifecycle combinations |
| 28 | `hyrx_delivery_headers_size` | No headers, max headers, valid delivery, invalid delivery | Encoded byte length or UINT32_MAX | **Targeted:** raw non-empty header size, valid zero-header size and invalid-tag UINT32_MAX sentinel with exact INVALID_DELIVERY code; ABI-10 16-header maximum and atomic 17-header rejection passed full CI #531091 | Broader lifecycle combinations |
| 29 | `hyrx_read_delivery_headers` | NULL output; zero/nonzero headers; short/exact/oversized capacity; invalid delivery | Bytes written, required size, or UINT32_MAX; BUFFER_TOO_SMALL/INVALID_DELIVERY | **ABI-11 (CI #531116):** empty-header NULL/zero-buffer success; short-buffer no-write; exact and oversized buffers write only the required bytes; invalid delivery returns UINT32_MAX/INVALID_DELIVERY | Remaining lifecycle/error-precedence combinations only |
| 30 | `hyrx_acknowledge` | Valid, repeated, wrong consumer, unknown consumer/tag, uninitialised | 1 or 0; INVALID_DELIVERY/NOT_INITIALIZED | **Targeted:** valid, repeated, wrong-owner and zero/unknown consumer settlement | Unknown nonzero tag and full lifecycle error precedence |
| 31 | `hyrx_reject` | Valid, repeated, wrong owner, unknown consumer/tag, uninitialised | 1 or 0; INVALID_DELIVERY/NOT_INITIALIZED | **Targeted:** requeue/redelivery, reject-after-ACK and zero/unknown consumer settlement | Unknown nonzero tag and full lifecycle error precedence |
| 32 | `hyrx_unregister_consumer` | Valid, repeated, unknown ID, outstanding deliveries, uninitialised | 1 or 0; NOT_FOUND/NOT_INITIALIZED | **Targeted:** cancellation, outstanding requeue, repeated unregister and zero/unknown consumer | Exact stats/queue invariants across all lifecycle states |
| 33 | `hyrx_stats` | Each output pointer NULL; all valid; uninitialised; counter saturation | Void; writes six fields or zeroes on uninitialised engine; INVALID_ARGUMENT/NOT_INITIALIZED | **Targeted:** each of six output pointers independently NULL with sentinel/no-write assertions; valid raw values match facade stats; uninitialised outputs are zeroed | Counter saturation through raw ABI and broader lifecycle precedence; arbitrary invalid non-NULL pointers remain outside the trusted-host contract |
| 34 | `hyrx_get_queue_depth` | NULL; existing/missing queue; before init/after shutdown | Depth or 0; INVALID_ARGUMENT/NOT_FOUND/NOT_INITIALIZED | **Targeted:** depth checks after malformed publish/capacity route and raw NULL argument | Direct missing/lifecycle assertions |
| 35 | `hyrx_list_queues` | NULL/short/exact/oversized output; empty and maximum topology; uninitialised | Required bytes on short buffer; bytes written on success | **ABI-11 (CI #531116):** empty queue list returns a one-byte NUL contract; oversized buffer leaves trailing sentinel bytes unchanged; existing short/exact and maximum-topology cases remain green | None for tested empty/short/exact/oversized contracts; lifecycle matrix remains shared |
| 36 | `hyrx_list_exchanges` | NULL/short/exact/oversized output; built-ins/default exchange; maximum topology; uninitialised | Required bytes on short buffer; bytes written on success | **ABI-11 (CI #531116):** no user-declared exchanges retains the built-in/unnamed default entries; oversized buffer leaves trailing sentinel bytes unchanged; existing short/exact and maximum-topology cases remain green | None for tested empty-user-topology/short/exact/oversized contracts; lifecycle matrix remains shared |
| 37 | `hyrx_publish_with_envelope` | Exchange publish arguments plus opaque AMQP content-property bytes and length; NULL/length, 1 MiB limit, payload/metadata failures | Routed count or 0; same publish errors plus INVALID_ARGUMENT/LIMIT_EXCEEDED | **Implemented:** content-property bytes are copied into the message envelope before routing and survive queue cloning; actual-WASM smoke and C tests now cover byte-exact delivery readback | Await ABI-13 full CI; full malformed pointer/limit/allocation-failure matrix |
| 38 | `hyrx_publish_to_queue_with_envelope` | Direct queue publish arguments plus opaque AMQP content-property bytes and length; NULL/length, 1 MiB limit | 1 or 0; same direct-publish errors plus INVALID_ARGUMENT/LIMIT_EXCEEDED | **Implemented:** byte-exact content-property envelope stored and read back through actual WASM; C tests cover message clone preservation | Await ABI-13 full CI; full malformed pointer/limit/allocation-failure matrix |
| 39 | `hyrx_delivery_content_properties_size` | Valid/empty delivery; invalid consumer/tag; uninitialised | Byte length or UINT32_MAX; INVALID_DELIVERY/NOT_INITIALIZED | **Implemented:** exact size and invalid-delivery/lifecycle assertions added to actual-WASM smoke | Await ABI-13 full CI; empty-property and all lifecycle combinations |
| 40 | `hyrx_read_delivery_content_properties` | NULL output; empty/nonempty properties; short/exact/oversized capacity; invalid delivery | Bytes written or 0; INVALID_ARGUMENT, BUFFER_TOO_SMALL, INVALID_DELIVERY | **Implemented:** byte-exact content-property readback added to actual-WASM smoke and C tests | Await ABI-13 full CI; short/exact/oversized no-partial-write partitions |
| 41 | `hyrx_purge_queue` | Existing queue name; ready and in-flight messages; missing queue; uninitialised engine | Number of ready messages purged or UINT32_MAX; NOT_FOUND/NOT_INITIALIZED | **Implemented:** purge destroys ready inbox/outbox messages but leaves in-flight deliveries intact; native queue/engine tests and actual-WASM smoke cover counts, invalid lifecycle and in-flight preservation | Await full CI; mixed inbox/outbox partition coverage remains |
| 42 | `hyrx_discard` | Valid in-flight delivery; repeated/unknown tag; wrong consumer; uninitialised engine | 1 or 0; INVALID_DELIVERY/NOT_INITIALIZED | **Implemented:** native queue/engine and actual-WASM smoke cover discard-without-requeue, queue-depth removal, outstanding-count release and invalid repeat | Await full CI; wrong-owner and raw lifecycle precedence partitions |
| 43 | `hyrx_publish_to_queues_with_envelope` | Routing key, payload, pointer-array of 1–256 queue names, message ID, headers and content properties; duplicate/missing/full queue, invalid pointers/lengths and allocation failures | Unique routed count or 0; INVALID_ARGUMENT, NOT_FOUND, CAPACITY_EXCEEDED, LIMIT_EXCEEDED or ALLOCATION_FAILED | **Implemented:** engine preflights all unique destinations and clones complete message envelopes before queue mutation; native capacity/allocation rollback, raw ABI and actual-WASM smoke cover no-partial-route behaviour | Await ABI-16 full CI; exhaustive pointer-array, duplicate-name and clone-allocation partitions |

## Qualification method

For every export, the executable test must:
1. Invoke it with a valid baseline input and verify its successful return and output.
2. Partition invalid inputs by argument position and boundary class; do not collapse distinct pointer/length pairs into one generic malformed case.
3. Assert the exact last-error numeric value, not merely a truthy/falsy result.
4. Snapshot all affected observable state before the call and prove failure did not mutate it.
5. For output-buffer APIs, prefill memory with a sentinel and prove short-buffer failures write nothing.
6. Exercise lifecycle boundaries (before init, after shutdown, repeated shutdown) where meaningful.
7. Keep pointer validity separate from pointer-value validity: arbitrary out-of-bounds pointers are outside the trusted-host contract and must not be presented as safely parsed input.

## Remaining qualification batches

1. **ABI-13/14 — additive exports:** qualify ABI 1.5 discard and ABI 1.6 atomic multi-queue publish against all valid, invalid, capacity, wrong-owner, duplicate and allocation-failure partitions.
2. **Cross-export invariants:** prove message metadata/content-property ownership survives every route/clone/delivery path, and failure never mutates any destination or consumer accounting.
3. **Boundary and lifecycle completion:** finish the raw pointer/length, zero-size, UINT64, maximum topology, shutdown/reinitialisation and error-precedence partitions not yet covered by rows 1–42.
4. **AMQP protocol conformance:** keep the 53-method/122-field normative traceability and broker differential suites separate from raw ABI qualification; passing this matrix alone does not complete PI-HW-AMQP-001.

The 35-export and ABI-11/12 CI links below are historical evidence for those earlier revisions. ABI 1.6 rows 36–42 require their own CI evidence; ABI 1.7 adds the borrowed payload-pointer export at row 24 and increases the inventory to 43.

## Passed maximum-boundary tranche

Full CI run [53032013895](https://github.com/zharia/HyrxMQ/actions/runs/53032013895) passed the 256-queue, 256-total-exchange, 1,024-binding, 1,024-consumer and exact 16 MiB payload round-trip assertions. The 256 exchange slots include the unnamed default exchange. The raw ABI list contains that empty-name entry; the JavaScript facade filters it, which is why the public JS list contains 255 named exchanges.


## ABI-01 through ABI-04 implementation status — passed

The first direct raw-ABI implementation batches are now exercised by the actual-WASM smoke suite and passed full CI run [53035648013](https://github.com/zharia/HyrxMQ/actions/runs/53035648013):

- **ABI-01 — scalar/status and topology:** ABI version, raw error register/clear, invalid and duplicate declarations, existence lookups, binding/unbinding, missing entities and deletion. This is targeted coverage; lifecycle precedence and allocator-failure injection remain open.
- **ABI-02 — publish:** direct exchange and direct-queue publish, metadata variants, message ID/header round-trip, malformed pointer/length combinations, state-preservation checks and over-limit payload rejection. A high-bit `uint64_t` message ID (`0xfedcba9876543210`) is round-tripped through the JS facade.
- **ABI-03 — delivery:** invalid consumer registration, prefetch boundary rejection, unknown consumer, prefetch exhaustion, no-message result, payload and header sizes, exact and undersized reads, sentinel-based no-partial-write checks, settlement and unregister paths.
- **ABI-04 — accounting/listing:** all six stats output pointers are independently tested as NULL; valid raw stats match facade stats. Queue and exchange listings are tested with size query, short-buffer no-write and exact-size buffers, including the raw empty-name default exchange entry.

This does **not** close every row's full argument/error partition. The outstanding column in this matrix remains authoritative. In particular, allocation-failure injection per export, exhaustive output-pointer permutations beyond the six stats pointers, raw invalid-delivery permutations and lifecycle precedence still need explicit tests.

## Latest passing evidence

Full-repository CI [53035648013](https://github.com/zharia/HyrxMQ/actions/runs/53035648013) passed all three jobs. HyrxWASM native and sanitizer suites, six seeded fuzz campaigns (300,000 total executions), actual WASM/JS smoke, maximum topology, exact 16 MiB payload round-trip, 250,000-cycle soak and bounded-memory exhaustion/recovery all passed. The 50,000-cycle smoke completed in 400.1 ms; the 250,000-cycle soak completed in 1,747.1 ms. Linear memory remained stable at 1,900,544 bytes after warm-up. Bounded exhaustion/recovery passed after 14 allocations with 7 reuse operations at 15,990,784 bytes. Corpus artifact: [18359081271](https://github.com/zharia/HyrxMQ/actions/runs/53035648013/artifacts/18359081271).


## Bounded exhaustive state model

The first bounded delivery-state model is now implemented and passed in full CI [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624). It enumerates 1,555 traces (all six-operation-alphabet sequences of lengths zero through four) for one queue of capacity two, one prefetch-one consumer and publish/consume/next/ACK/reject/cancel operations. After every transition it compares queue depth, message identity, payload, delivery count, accounting counters, consumer state, capacity rejection, prefetch and settlement outcomes against an independent reference model. See [HYRXWASM_EXHAUSTIVE_STATE_MODEL.md](HYRXWASM_EXHAUSTIVE_STATE_MODEL.md).

This closes only the first bounded delivery-state tranche. FSM-02 (two consumers), FSM-03 (bounded routing topology) and FSM-04 (allocation-failure transitions) remain open. The per-export matrix still has residual negative-argument, lifecycle-precedence and allocation-failure partitions.


## Browser and deployment envelope

The first browser qualification passed on the Playwright 1.66.1 managed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2 builds in browser job [53037491607](https://github.com/zharia/HyrxMQ/actions/runs/53037491607). It exercises actual browser WASM loading, metadata/high-bit uint64, payload/header round-trip, ACK and stats. The run's HyrxWASM and browser jobs passed; its unrelated Router job was cancelled during cleanup, so it is not a full-repository green run. The last complete all-jobs pass remains [53036653624](https://github.com/zharia/HyrxMQ/actions/runs/53036653624).

Browser support is currently qualified only for these pinned Playwright-managed desktop engines. Minimum versions, branded Safari/Chrome/Edge, mobile browsers, CSP/offline and worker lifecycle remain open. Deployment-specific session duration, per-instance memory budget, concurrent instance count and queue/consumer targets are not inferred from CI measurements. See [HYRXWASM_BROWSER_COMPATIBILITY.md](HYRXWASM_BROWSER_COMPATIBILITY.md) and [HYRXWASM_DEPLOYMENT_ENVELOPE.md](HYRXWASM_DEPLOYMENT_ENVELOPE.md).


## State-model evidence update

FSM-01, FSM-02 and FSM-03 all pass in full CI [53038797163](https://github.com/zharia/HyrxMQ/actions/runs/53038797163): 1,555 single-consumer traces, 16,105 two-consumer traces and 2,801 bounded queue/exchange topology traces. FSM-04 allocation-failure state exploration remains outstanding. See [HYRXWASM_EXHAUSTIVE_STATE_MODEL.md](HYRXWASM_EXHAUSTIVE_STATE_MODEL.md).


## Latest passing evidence — full CI 53040123936

All four repository jobs passed. The HyrxWASM job passed 15 native tests and 15 ASan/UBSan tests; six seeded fuzz campaigns (300,000 executions); actual WASM/JS smoke; FSM-01 (1,555 traces), FSM-02 (16,105), FSM-03 (2,801) and FSM-03B (16,105); exact maximum topology and 16 MiB payload; raw ABI allocation-failure sweeps; and a generated assertion that all 35 header-declared public functions are present in the WASM export surface.

The 250,000-cycle soak completed in 1,219.1 ms with stable post-warm-up linear memory of 1,900,544 bytes. Bounded exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. Corpus artifact: [18359968800](https://github.com/zharia/HyrxMQ/actions/runs/53040123936/artifacts/18359968800).

The allocation-failure test hook is shared across the native test and ABI translation units. It enumerates all six `hyrx_init` engine-construction allocation positions, all four queue-construction positions, exchange creation, raw `hyrx_alloc`, and all six allocation positions for both metadata direct-queue and exchange-routed publishing. The test asserts exact `ALLOCATION_FAILED`, unchanged live-engine/topology/queue/accounting state, and successful retry. This does not close all residual per-export NULL/missing/lifecycle/error-precedence partitions; the matrix rows above remain authoritative.


## ABI-05 raw pointer-position and invalid-identity batch — passed

Full-repository CI [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414) passed direct raw-WASM checks for NULL in each of the three string-pointer positions of bind and unbind; NULL queue/exchange names for deletion; NULL exchange lookup and queue-depth names; NULL queue in prefetch consumer registration; zero/unknown consumer IDs for unregister, ACK and reject; NULL routing key, payload, destination name and non-empty header-blob pointer for both metadata publish families; NULL payload output with a valid non-empty delivery; and NULL header output with a valid non-empty header set. Rejected publish cases verify the destination queue depth is unchanged. The test evaluates each failing call sequentially and reads the error register before any later API call can overwrite it.

This is targeted argument-position coverage, not a claim that every export's complete NULL/missing/lifecycle/error-precedence matrix is closed. Remaining rows above still identify their residual partitions.


## ABI-06 — lifecycle precedence and export inventory guard — current CI

The actual-WASM smoke now asserts that the 35 public function declarations in `hyrx_wasm.h` are unique and that every declaration exists in the compiled WASM export surface. This makes an added or removed public export visible to the qualification suite rather than allowing the matrix to drift silently. The assertion was introduced with the two-queue topology tranche in commit `f1eb05d54cabff774fb29f36e33651461ddaceff`.

A subsequent test tranche, commit `770263538d243a898519c70a67e1ef742834e134`, adds direct raw-ABI lifecycle/error-precedence checks. The associated HyrxWASM native and browser jobs completed successfully in CI run [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583); the complete repository run was still in progress when this entry was written. Therefore this entry records component-job evidence, not a full-repository pass.

The 35-export inventory guard is not itself proof that each export's complete argument partition is tested. The per-row outstanding column above remains authoritative. Residual work includes remaining NULL/missing/limit combinations, lifecycle precedence for exports not covered by ABI-06, exact output-buffer sentinel checks, and state-preservation assertions for every failure class. Arbitrary out-of-bounds host pointers remain outside the trusted-host raw ABI contract.


## ABI-06 — full-repository verification passed

Full-repository CI [53042317583](https://github.com/zharia/HyrxMQ/actions/runs/53042317583) passed all four jobs on commit `770263538d243a898519c70a67e1ef742834e134`. The actual-WASM smoke passed, the public-header/export inventory assertion remained green, and the new lifecycle/error-precedence tranche passed in the HyrxWASM job. The browser matrix passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.

The 250,000-cycle actual-WASM soak completed in 1,190.5 ms with stable post-warm-up linear memory of 1,900,544 bytes. Bounded exhaustion/recovery passed at 15,990,784 bytes after 14 allocations and 7 reuse operations. The six seeded fuzz campaigns completed 50,000 executions each; retained corpus artifact: [18361832715](https://github.com/zharia/HyrxMQ/actions/runs/53042317583/artifacts/18361832715).

The matrix remains intentionally conservative: this full CI pass closes only the tested cases. Residual cells in the 35-export table are not implicitly promoted to complete by the run.


## ABI-07 — zero-size allocator contract

The actual-WASM smoke now calls the exported `hyrx_alloc(0)`, requires a non-NULL pointer, writes and reads one byte, and frees the pointer. This matches the freestanding allocator's deliberate normalisation of a zero-byte request to one aligned byte, avoiding host dependence on implementation-defined C `malloc(0)` behaviour. The test was committed as `fc6b7faa28abb655464e79a3b4c5bb9107035212`; full-repository CI [53043104449](https://github.com/zharia/HyrxMQ/actions/runs/53043104449) passed all four jobs. This closes only the single zero-size success case. Repeated zero-size allocations and reuse are now qualified by full CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320); zero-size requests under forced exhaustion remain unqualified.


## FSM-04 live-delivery ABI qualification update — 1 January 2027

Full-repository CI [53100806891](https://github.com/zharia/HyrxMQ/actions/runs/53100806891) passed all four jobs on corrected direct-publish live-delivery test source. The direct metadata queue-publish row (19) is therefore CI-qualified for the six injected allocation positions with a prefetch-one in-flight delivery, including payload readability, unchanged counters and subsequent ACK. The exchange-routed counterpart is now implemented in commit `6b8dd22431713862f93162e50365ec619d3f7d37`; it exercises the same six allocation positions while preserving a routed in-flight baseline. The exchange-routed tranche passed full CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681).


## ABI-08 — zero-size allocation and delivery-accessor sentinels — CI qualified

Source commit `62e2383ed03c7dca251a010dea96e01f17b02795` extends the actual-WASM smoke with 32 simultaneously live `hyrx_alloc(0)` requests. It asserts non-NULL aligned and pairwise-distinct pointers, independent one-byte guard values, reverse-order release and successful subsequent zero-size allocation. Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs, qualifying repeated zero-size allocation and reuse. Zero-size requests under forced exhaustion remain untested.

The same source tranche exercises invalid delivery tag zero for `hyrx_payload_size`, `hyrx_read_payload`, `hyrx_delivery_message_id`, `hyrx_delivery_count`, `hyrx_delivery_headers_size` and `hyrx_read_delivery_headers`, asserting each function's documented sentinel and exact `INVALID_DELIVERY` error code. A valid empty-payload/no-header delivery is checked through raw exports for zero payload size, zero message ID, delivery count one and zero header size. Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs, qualifying this correction and its regression assertions.


## ABI-09 — lifecycle-first prefetch error precedence — CI qualified

Review found that `hyrx_consume_with_prefetch` validated the prefetch value before checking whether the engine was initialised. This contradicted the lifecycle-first precedence already asserted for the other engine-bound exports: an uninitialised engine combined with prefetch zero or an over-limit value returned an argument/limit error rather than `NOT_INITIALIZED`. The export now checks `g_engine` first. Raw actual-WASM smoke assertions cover uninitialised calls with prefetch 0, 1 and 65,537. Implementation commit `6add07343791ebc116db470ba44fcb8852c4e46a`; test commit `1aa534af07c718ac6564b44c42ce92cef72b09f3`. Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs, qualifying the implementation and regression assertions.


## ABI-08 and ABI-09 — full-repository verification passed

Full-repository CI [53108101320](https://github.com/zharia/HyrxMQ/actions/runs/53108101320) passed all four jobs on main head `ae6ebe99c341822fa40d933dd459144f43607b27`, including the ABI-08 repeated zero-size allocator and invalid-delivery sentinel tests and ABI-09 lifecycle-first prefetch correction. The native/WASM job passed 15 native tests and 15 sanitizer tests; the actual-WASM smoke passed at 50,000 cycles and 250,000 cycles; bounded-memory exhaustion/recovery passed with 14 allocations and 7 reuse operations. Browser smoke passed Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2.


## ABI-10 — maximum prefetch, header-count and uint64 boundaries — CI qualified

Source commits `6119f0c6aed71c28d25d5385492c56f2fd3dda12`, `60a9e18e04af63b65d6f1ec82764c6fb9766d2a5` and `8e77d7dcd0d4b5473620c57eedcb2a2dbde498aa` extend the actual-WASM smoke with: raw prefetch 65,536 accepted and unregistered, 65,537 rejected; invalid delivery inspection using an unknown nonzero consumer ID with a valid delivery tag; raw UINT64_MAX message ID round-trip; acceptance of the maximum 16 metadata headers; and rejection of header 17 with exact INVALID_ARGUMENT and unchanged queue depth. Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs, qualifying the complete ABI-10 tranche.


## ABI-10 verification — full CI passed

Full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585) passed all four jobs on source commit `8e77d7dcd0d4b5473620c57eedcb2a2dbde498aa`. The raw actual-WASM smoke qualified exact maximum prefetch, unknown nonzero consumer rejection for a valid tag, UINT64_MAX message identity, acceptance of 16 headers and atomic rejection of header 17. The 250,000-cycle soak passed in 1,282.8 ms with 1,900,544 bytes stable post-warm-up linear memory; bounded exhaustion/recovery passed with 14 allocations and 7 reuse operations at 15,990,784 bytes.


## ABI-11 — allocator no-op, output-buffer bounds and queue-deletion semantics — CI qualified

The actual-WASM smoke now qualifies the remaining practical boundaries identified in the raw ABI matrix:

- Invalid hyrx_free calls using NULL, an interior pointer, an outside-heap pointer and a duplicate free leave a live 64-byte allocation intact; a subsequent valid allocation/free succeeds.
- hyrx_read_payload is tested with a valid empty delivery and NULL/zero output, an undersized sentinel buffer, exact capacity and oversized capacity. Successful reads write exactly the payload length and preserve trailing guard bytes.
- hyrx_read_delivery_headers is tested with an empty header set and NULL/zero output, an undersized sentinel buffer, exact capacity and oversized capacity. Successful reads write exactly the encoded header length and preserve trailing guard bytes.
- Empty queue listing returns the one-byte NUL contract. A fresh engine with no user-declared exchanges retains the built-in exchange entries, including the unnamed default exchange. Oversized listing buffers retain their trailing sentinels.
- hyrx_init(0) is accepted and the new queue/exchange listing checks exercise the resulting fresh engine.
- Queue deletion is now specified as destructive: its return value counts ready and in-flight messages discarded; attached consumers and exchange bindings are removed; outstanding delivery tags become invalid; queue recreation does not restore the old binding. The exchange survives queue deletion and can be rebound explicitly. Deleting a bound exchange removes the exchange without deleting its queue.

Source/test commit: b529a1a26827b9dd211248c5fc03e406fe40c129; preceding buffer/allocator tranche: e0a9ae03e045263f1a38f61df8292cc49a63bb53.

Full-repository CI [53111679232](https://github.com/zharia/HyrxMQ/actions/runs/53111679232) passed all four jobs on the ABI-11 source head. The native and ASan/UBSan suites each passed 15 tests; all six seeded fuzz campaigns passed; the actual-WASM smoke passed at 50,000 and 250,000 cycles; Chromium, Firefox and WebKit compatibility passed; the persistent broker image and Build/Router regression passed. The 250,000-cycle soak completed in 1,672.3 ms with 1,900,544 bytes stable post-warm-up linear memory. Bounded 16 MiB exhaustion/recovery passed with 14 allocations, seven reuse allocations and 15,990,784 bytes final linear memory.

The ABI matrix remains intentionally partial where limits are impractical or require a separate contract decision: zero-size allocation under forced exhaustion, identifier exhaustion, delivery-count/statistics saturation, some per-export allocation-failure and error-precedence combinations, and arbitrary invalid non-NULL host pointers. This increment does not imply exhaustive qualification of all 35 exports.


## ABI-12 — zero-size allocation at true bounded-memory exhaustion — CI qualified

The bounded 16 MiB WASM exhaustion test now fills the remaining linear memory after the 14 one-MiB allocations with 33,957 additional minimum-sized allocations. It then requires hyrx_alloc(0) to return NULL and the error register to report ALLOCATION_FAILED. After releasing one one-MiB block, hyrx_alloc(0) must succeed; subsequent reuse, release of the remaining blocks and an engine operation prove allocator and engine recovery.

Source/test commit: b26b7157fd9ca245b809746f06a0d55675db08f1. Full-repository CI [53113366185](https://github.com/zharia/HyrxMQ/actions/runs/53113366185) passed all four jobs. The exhaustion result was allocations=14, tail_allocations=33957, zero_size_exhaustion=PASS, reused=7, memory_bytes=16777216. The 250,000-cycle soak completed in 1,835.3 ms with 1,900,544 bytes stable post-warm-up memory. Native and sanitizer suites, six fuzz campaigns, browser compatibility, persistent broker image and Build/Router regression all passed.

The 16 MiB bounded exhaustion case is now qualified. The 32-bit linear-memory address-space ceiling itself remains outside the bounded CI test envelope; identifier exhaustion and counter saturation also remain impractical to reach through ordinary public operations.


## ABI-13 — content-property envelope preservation

ABI 1.3 adds four exports without removing the 1.2 metadata APIs. The new publish variants accept an opaque AMQP Basic content-header byte block, capped at 1 MiB. The message object owns a copy; message cloning copies it; delivery exposes a size/read pair. The JavaScript facade passes the Basic content-header codec output through the new ABI and reconstructs properties from the delivered bytes.

The 39-export inventory assertion now derives its count from `hyrx_wasm.h`. Actual-WASM smoke and native C tests cover round-trip, body-size/property decoding, clone ownership, invalid delivery and pointer/length rejection. Full CI evidence is pending; rows 36–39 remain **implemented, not yet CI-qualified**.


## ABI-14 — ready-message queue purge

ABI 1.4 adds `hyrx_purge_queue`. It removes ready messages from both queue-ready stores and reports the number removed; in-flight deliveries are not purged. The embedded facade exposes this as `purgeQueue` / AMQP `queue.purge`. The export inventory is now 40 functions. Native queue/engine tests and actual-WASM smoke cover basic purge counts, empty depth and missing/uninitialised error paths. A live in-flight preservation partition remains to be added; CI qualification is pending.


## ABI-15 — delivery discard for AMQP reject/requeue=false

ABI 1.5 adds the additive export `hyrx_discard(consumer_id, delivery_tag)`. Unlike the existing `hyrx_reject` requeue operation, discard destroys the unacknowledged message, removes it from the queue's in-flight store, decrements the owning consumer's outstanding count and increments the rejected counter. This implements the AMQP profile's valid discard outcome when Basic.Reject or RabbitMQ Basic.Nack has `requeue=false` and no dead-letter exchange is configured.

The JavaScript engine facade exposes `discard`; the embedded AMQP facade now maps Basic.Reject and Basic.Nack to requeue or discard according to the boolean flag. Native queue/engine tests, raw C ABI tests, embedded semantic tests and actual-WASM smoke cover the new path. CI qualification is pending.


## ABI-16 — atomic multi-queue publish

ABI 1.6 adds hyrx_publish_to_queues_with_envelope, an additive export that atomically routes one complete Hyrx message envelope to an explicit destination set. The engine resolves and preflights every unique queue, verifies capacity, clones the complete message (payload, metadata and Basic content properties) for every destination, and only then mutates queue state. A missing/full destination or clone-allocation failure leaves every destination unchanged.

HyrxEngine exposes publishToQueues; the embedded headers exchange now uses this native batch primitive instead of sequential per-queue publish calls. This removes the previous partial-delivery risk when a headers binding matches multiple queues. Native engine tests cover full-queue rollback and each clone-allocation boundary; raw ABI tests cover missing-destination preflight; actual-WASM smoke verifies successful two-queue routing and no partial route on failure. Full CI qualification is pending.



## Final ABI 1.6 CI disposition

The accumulated ABI 1.6 source and HyrxWASM AMQP profile passed final fast CI [#1166](https://github.com/zharia/HyrxMQ/actions/runs/53235128979) on `febb2e31c661cba3d488f11070cb18e7ece8ae23`. Native regression, ASan/UBSan, six fuzz campaigns, canonical semantic tests, actual-WASM API smoke, 250,000-cycle soak and bounded-memory exhaustion/recovery passed. The final result supersedes earlier statements that ABI 1.6 full CI qualification remained pending.

The finite qualification limits and explicit untested edge partitions in this matrix remain in force; a green CI run is evidence for the declared test envelope, not proof of all possible executions.


## ABI 1.7 — borrowed payload view and shared immutable message buffers

ABI 1.7 adds the 43rd public export, `hyrx_payload_ptr(consumer_id, delivery_tag, out_size)`. It resolves the in-flight delivery once and returns a borrowed pointer plus its length. A valid empty payload is distinct from an invalid delivery: the output size is set to zero and the pointer remains a valid buffer address. A NULL `out_size` is rejected before delivery lookup. The pointer is read-only and remains valid only until delivery settlement, queue deletion or engine shutdown; the supported JavaScript wrapper copies the bytes into an independent `Uint8Array` before the caller can acknowledge.

The message-clone path keeps independent envelopes while reference-counting and sharing immutable payload/content-property buffers. Pool release drops its own reference rather than clearing or recycling storage still owned by a message. Native regression coverage checks clone retention after original-owner destruction and pool release under shared ownership. ABI 1.7 is implemented; it must not be treated as fully qualified until exact-head native, sanitizer, fuzz, actual-WASM, browser and performance runs pass.

 
## Engine data-structure changes included with ABI 1.7

The ABI surface remains additive at 43 exports; the following are internal implementation changes rather than new ABI exports. Queue, exchange and consumer lookups now use bounded hash indexes. Per-queue outstanding deliveries use a hash index keyed by delivery tag; ordinary settlement swap-removes the physical record, while a separate tag-linked chain preserves logical delivery order for requeue/cancellation. The reference-model campaigns compare records by delivery tag and verify head, tail and both neighbour links. These internal invariants must pass exact-head native, sanitizer and fuzz qualification alongside ABI 1.7 export/ownership checks.
