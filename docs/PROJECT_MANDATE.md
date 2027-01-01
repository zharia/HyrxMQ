# Hyrx / HyrxMQ Project Mandate

## Purpose

Hyrx is an independent, general-purpose messaging substrate. HyrxMQ is the independently deployable broker product built on Hyrx.

This repository is the canonical home for both the Hyrx technology and the HyrxMQ product.

## Strategic intent

Develop Hyrx as reusable messaging infrastructure that applications can embed or access through local and network transports, independently of any broker, protocol, simulation, or application framework.

Develop HyrxMQ as the in-memory broker assembly that exposes Hyrx through AMQP 0-9-1 and provides security, management, observability, deployment, and lifecycle facilities within the explicitly bounded volatile-messaging product contract.

## Product boundaries

- **Hyrx:** canonical messaging semantics, message model, routing, queues, consumers, delivery, acknowledgement, backpressure, ownership, lifecycle, and instrumentation.
- **Hyrx Embedded:** direct in-process API; must not require a broker or network.
- **Hyrx Transport:** local and network transport implementations, including Unix-domain sockets and TCP.
- **Hyrx AMQP:** protocol adapter translating AMQP operations to canonical Hyrx operations.
- **HyrxMQ:** standalone in-memory broker product and operational assembly; persistence and durable recovery are explicitly excluded.
- **HyrxMQ Web:** management interface.
- **Hyrx WASM:** browser/WebAssembly implementation and bindings, subject to semantic conformance with the canonical Hyrx contract.

## Normative product scope

HyrxMQ is an **in-memory message broker**. Persistence is explicitly outside product scope: it is not a feature, optional tier, roadmap item, acceptance criterion, technical debt item, or release/production blocker. Broker messages and topology reside in volatile memory for the lifetime of the running process; process termination loses that state.

The product does not provide or promise durable queues/messages, WALs or journals, checkpoints, compaction, disk-backed storage, fsync guarantees, restart recovery, backup/restore, data migration, persistent-volume operation, or durability-specific failure qualification. Applications requiring durable business state must implement that responsibility outside HyrxMQ.

This scope declaration is normative for all requirements, milestones, tests, deployment profiles, release gates and documentation in this repository. Existing persistence code, tests, workflows, benchmarks, ADRs and programme records are retained historical/legacy engineering artefacts only. Their existence does not make persistence a supported product capability or create outstanding work. Historical documents are subordinate to this mandate. Persistence may enter scope only through a separately authorised, explicit product-scope change recorded by the project owner.

Qualification and release work is confined to the in-memory contract: message/routing/delivery correctness, lifecycle and ownership, settlement semantics within volatile operation, ordering, backpressure, resource bounds, failure containment, protocol/security behaviour, supported transports, interoperability, performance and operational behaviour.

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
