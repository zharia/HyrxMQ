# Hyrx / HyrxMQ Project Mandate

## Purpose

Hyrx is an independent, general-purpose messaging substrate. HyrxMQ is the independently deployable broker product built on Hyrx.

This repository is the canonical home for both the Hyrx technology and the HyrxMQ product.

## Strategic intent

Develop Hyrx as reusable messaging infrastructure that applications can embed or access through local and network transports, independently of any broker, protocol, simulation, or application framework.

Develop HyrxMQ as a complete AMQP 0-9-1 broker built on Hyrx, providing security, management, observability, deployment, lifecycle facilities, and selectable persistence. Persistence can be explicitly disabled for volatile operation.

## Product boundaries

- **Hyrx:** canonical messaging semantics, message model, routing, queues, consumers, delivery, acknowledgement, backpressure, ownership, lifecycle, and instrumentation.
- **Hyrx Embedded:** direct in-process API; must not require a broker or network.
- **Hyrx Transport:** local and network transport implementations, including Unix-domain sockets and TCP.
- **Hyrx AMQP:** protocol adapter translating AMQP operations to canonical Hyrx operations.
- **HyrxMQ:** standalone complete broker product and operational assembly; persistence is supported through selectable memory, native file and Rust WAL backends, and can be explicitly disabled.
- **HyrxMQ Web:** management interface.
- **Hyrx WASM:** browser/WebAssembly implementation and bindings, subject to semantic conformance with the canonical Hyrx contract.

## Normative product scope

HyrxMQ is a **complete message broker**. Its runtime persistence policy is explicit and configurable: `disabled` (the default), `memory`, `file`, or `rust-wal`. Operators may disable persistence deliberately when volatile operation is required; that choice does not remove persistence from the broker's supported capabilities. File and Rust WAL modes require an explicit storage path. The selected mode is resolved at startup and reported in structured startup logs and configuration validation output.

HyrxWASM's embedded execution environment is a separate product surface and remains **in-memory-only**. Its embedded API does not acquire broker persistence semantics merely because it shares this repository with HyrxMQ. The HyrxWASM WSS client is a remote client transport, not a second broker.

This scope declaration is normative for requirements, milestones, tests, deployment profiles, release gates and documentation. Persistence implementation, failure handling, recovery and durability claims must be supported by executable evidence; the presence of code alone is not proof of a guarantee. The broker's `disabled` mode must remain a first-class, tested operating mode.

Qualification covers broker correctness in every supported persistence mode, recovery and failure containment where applicable, plus the separate HyrxWASM embedded in-memory contract, protocol/security behaviour, supported transports, interoperability, performance and operational behaviour.

## Architectural invariants

1. Hyrx Core MUST NOT depend on HyrxMQ.
2. Hyrx Core MUST NOT depend on SCR, ORRERY, simulations, game engines, or application-specific ontologies.
3. AMQP MUST remain an adapter boundary, not Hyrx's canonical internal message representation.
4. Embedded Hyrx MUST work without network availability.
5. Transport choice MUST NOT redefine messaging semantics.
6. HyrxMQ MUST be usable as a standalone broker on an unrelated GNU/Linux host.
7. Protocol and transport claims MUST be supported by repeatable interoperability and conformance evidence.
8. Distributed clustering and consensus remain deferred until justified by a separately approved programme.

## Governance

This repository is the independent project authority for Hyrx and HyrxMQ. SCR and other projects are consumers and integration targets, not parent authorities.

Normative behaviour is defined by the architecture, specifications, invariants, accepted architecture decision records, and qualification evidence maintained here.

## Licensing

The existing Apache-2.0 licensing baseline is retained. Any future dual licensing or commercial licensing arrangement requires a separate ownership, contributor-rights, dependency, and legal review. Third-party notices and submodule licences must be preserved.

## Change discipline

- Preserve the distinction between implemented, tested, demonstrated, and production-qualified.
- Do not promote an unverified capability claim.
- Record material architectural choices as ADRs.
- Keep changes scoped and independently verifiable.
- Preserve reproducible benchmarks and raw evidence.
- Treat compatibility as a tested contract, not an assumption.
