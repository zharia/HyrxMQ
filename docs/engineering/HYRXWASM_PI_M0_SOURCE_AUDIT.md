# PI-HW-AMQP-001 — M0 Source and Normative Baseline Audit

**Status:** Historical M0 source snapshot (1 January 2027); superseded by the current normative baseline, method/field traceability, product profile and PI execution log.  
**Audit basis:** repository default branch at audit time; source inspected directly.  
**Programme:** [PI-HW-AMQP-001](../../program-increments/hyrxwasm-amqp/PROGRAM_INCREMENT.md)

## 1. Executive result

The original PI baseline overstated some missing implementation and understated reusable repository work. This audit distinguishes the HyrxWASM embedded engine from the native Hyrx broker AMQP path.

| Finding | Evidence | Disposition |
|---|---|---|
| Raw WASM ABI is version 1.2 with 35 declared exports | `src/hyrx_wasm/src/hyrx_wasm.h`; export-surface assertion in `src/hyrx_wasm/tests/wasm_smoke.mjs` | Existing ABI; additive versioned evolution required |
| WASM exchange enum includes headers | `src/hyrx_wasm/src/exchange.h` | Internal enum exists |
| Headers matching is not implemented in the WASM exchange matcher | `hyrx_exchange_match` explicitly returns false for `HYRX_EXCHANGE_HEADERS` because binding arguments are absent | Genuine embedded gap |
| WASM public declaration rejects headers exchange | `hyrx_declare_exchange` accepts only types through `HYRX_EXCHANGE_TOPIC` | Public API gap |
| WASM binding representation contains only queue and routing key | `hyrx_binding_t` in `exchange.h`; `hyrx_bind_queue` has no argument-table parameter | Requires additive binding-arguments API and representation |
| JS exchange API exposes only direct/fanout/topic | `src/hyrx_wasm/js/hyrx.js` | Facade gap |
| WASM message metadata is caller ID plus bounded UTF-8 string headers | `hyrx_publish_with_metadata`, metadata blob parser and JS `_encodeMetadata` | Does not meet AMQP typed field-value/property model |
| Native AMQP field table is only partial | `src/hyrx/amqp/field_table.mojo` currently exposes string, integer and bool constructors/serialization paths in inspected source | Cannot treat it as a complete AMQP field-table implementation |
| Native broker has byte-faithful content-property support in its adapter | `src/hyrx/amqp/adapter.mojo` `publish_with_props` carries property flags and raw property bytes | Reusable semantic/representation precedent; not a WASM feature |
| Native adapter maps headers exchange and binding arguments | `src/hyrx/amqp/adapter.mojo`, `HeaderArgs`, `publish_with_headers` | Reusable semantic precedent; must not be confused with WASM support |
| Go benchmark client has TCP and custom Hyrx AMQP 0-9-1 WebSocket binding WebSocket transport | `benchmarks/interfaces/go/transport.go`; requests `/ws`, offers `hyrx-amqp091` subprotocol, adapts WS messages to a byte stream | Protocol/transport precedent only; not browser JS/WASM client |
| Current WIT is a proposal, not the raw WASM ABI | `src/hyrx_wasm/wit/world.wit` | Do not claim Component Model implementation |

## 2. ABI and execution boundary

The operative public C ABI is `src/hyrx_wasm/src/hyrx_wasm.h`, currently version `0x00010002`. It exports engine lifecycle, exchange/queue topology, publish, consumer registration, delivery, payload/metadata reads, acknowledgement/rejection, consumer unregister, statistics and queue/exchange listing.

The raw ABI operates on a single engine instance per WASM module instance. The JavaScript facade instantiates the module and invokes exports directly. It has no logical AMQP connection/channel abstraction, no channel-local delivery-tag namespace, no AMQP method/error state machine and no protocol session.

The current JS facade exposes a convenience messaging API, not a complete AMQP method facade. ABI 1.x must remain compatible; any richer API requires an additive ABI revision and facade migration tests.

## 3. Reusable native implementation

The repository contains native AMQP code which can inform the semantic design:

- `src/hyrx/amqp/adapter.mojo` maps AMQP exchange types including headers to Hyrx core exchange types and accepts `HeaderArgs` on queue binding.
- `src/hyrx/core/exchange.mojo` is the canonical Hyrx routing implementation and has header matching semantics.
- `src/hyrx/core/message.mojo` / `src/hyrx/core/queue.mojo` carry message and delivery state.
- The AMQP adapter has a `publish_with_props` path that carries property flags and raw property bytes. The ordinary `publish` path is explicitly documented as not carrying content properties.
- `src/hyrx/amqp/field_table.mojo` is not yet a full AMQP field-value algebra; its inspected implementation covers a limited set of types. It must be extended and tested before it can be used as a complete source of truth.
- `benchmarks/interfaces/go/transport.go` demonstrates a transport-independent AMQP client over TCP and custom Hyrx AMQP 0-9-1 WebSocket binding WebSocket. The WebSocket dialer offers the `hyrx-amqp091` subprotocol and uses `/ws`; its transport reassembles WebSocket payloads into a byte stream.

Reuse must occur through explicit contracts and portable semantic code, not by importing broker-only Mojo code into the freestanding C/WASM target.

## 4. M0 architecture decisions

### ADR-HW-001 — Embedded semantics are a first-class API

**Decision:** HyrxWASM must expose AMQP-compatible observable semantics in-process. It is not required to perform wire handshakes, encode AMQP frames or open sockets in embedded mode. It must model the logical scope that affects observable semantics: connections/contexts, channels, delivery tags, QoS, transactions/confirms and failure scope.

**Rationale:** protocol transport and messaging semantics are distinct. An embedded API can implement semantic operations without a network stack.

### ADR-HW-002 — One canonical Hyrx semantic authority

**Decision:** use the canonical Hyrx engine as the authority for routing, queue state, message envelope and consumer delivery. The AMQP semantic layer performs protocol-to-core mapping and maintains only protocol-scoped state that has no equivalent in the core. The WASM implementation must not become a divergent second interpretation.

**Implementation consequence:** first determine which canonical core structures and operations can be compiled into freestanding WASM. Where direct reuse is impossible, port the contract and keep independent conformance models shared across native and WASM implementations.

### ADR-HW-003 — WebSocket is an AMQP wire client transport, not a second local engine

**Decision:** the WSS milestone is a browser-compatible AMQP 0-9-1 client connection to an AMQP endpoint. The existing broker-side WSS endpoint and Go custom Hyrx AMQP 0-9-1 WebSocket binding client are precedents. Embedded mode remains offline-capable and does not proxy through WSS.

**Transport profile:** custom Hyrx AMQP 0-9-1 WebSocket binding, `hyrx-amqp091` subprotocol and repository endpoint path `/ws`, subject to confirmation against the actual deployed server and independent client interoperability. A byte-stream adapter must not assume one WebSocket message equals one AMQP frame.

### ADR-HW-004 — Volatile semantics for durability flags

**Decision:** HyrxWASM remains volatile. If AMQP declaration flags are exposed, their accepted values and equivalence checks must be represented, but no durability flag may imply persistence or recovery after instance destruction. The API must clearly identify this semantic limitation rather than silently claiming broker durability.

## 5. Critical implementation blockers identified

1. No complete AMQP field-value algebra for the embedded API.
2. No complete content-property model in WASM.
3. No header-exchange binding arguments or matching in WASM.
4. No declaration equivalence/passive declaration model.
5. No logical channel/context layer.
6. No channel-scoped delivery tags, full QoS scope, get/recover or complete settlement.
7. No mandatory return event contract, confirms or transactions.
8. No AMQP-specific structured error taxonomy/failure scope.
9. No normative requirement-to-test traceability matrix.
10. No browser JS AMQP-over-WebSocket client or end-to-end browser WSS qualification.

## 6. Verification and limitations

This audit is a source inspection, not an execution test. No new code tests are claimed by this document. The existing HyrxWASM native, WASM, fuzz, model and browser qualification suites remain useful baseline evidence for the operations they actually exercise. They do not prove the semantic gaps listed above.

The next implementation work must create a normative matrix whose rows cite exact AMQP specification class/method/field requirements, then build independent test oracles. Broker differential tests are corroboration, not the sole normative oracle.


## ABI 1.3 implementation delta — 1 January 2027

The source audit above records the earlier ABI 1.2/35-export state. The current raw ABI is 1.3/39 exports. It adds opaque Basic content-header bytes to the message object, preserves them through queue cloning, and exposes delivery size/read accessors. The JavaScript facade now encodes and decodes AMQP Basic properties and typed field-table headers through that ABI. The 39-export qualification matrix is authoritative for current ABI status; the original M0 findings on headers exchanges, binding arguments, channel-scoped delivery tags and full protocol/session semantics remain valid.
