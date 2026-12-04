# Repository Spin-out Record

## Decision

Hyrx and HyrxMQ are maintained in the independent repository `zharia/HyrxMQ`.

The repository contains both the Hyrx messaging substrate and the HyrxMQ broker product. They are not split into separate repositories at this stage.

## Rationale

A single repository preserves atomic changes across the core, embedded API, transports, protocol adapters, broker, tests, benchmarks, and deployment assets. Product and API boundaries remain explicit inside the repository. Separate repositories may be reconsidered only when independent release, governance, or contributor requirements justify the additional coordination cost.

## Relationship with Semantic-Computational-Runtime

SCR is an external consumer of Hyrx. The former source path `runtime/HyrxMQ` is no longer the canonical development location.

The SCR integration should consume a pinned version or commit of this repository. SCR must not maintain a second independently modified copy of Hyrx or HyrxMQ.

## Repository boundary

This repository owns:

- Hyrx Core and embedded interfaces.
- Hyrx local and network transports.
- Hyrx protocol adapters, including AMQP 0-9-1.
- HyrxMQ broker runtime and management interface.
- Tests, interoperability fixtures, benchmarks, engineering gates, and deployment assets.

It does not own application-specific messaging topologies or simulation semantics belonging to downstream consumers.

## Migration policy

1. The extracted history is authoritative for changes made to the former subtree.
2. The original SCR repository remains unmodified by this extraction.
3. New development occurs in this repository.
4. Downstream consumers pin a known commit or release.
5. Changes needed by SCR are made here first, then consumed downstream.
6. Do not reintroduce an independently maintained copy under SCR.

## Deferred work

- Review and migrate any relevant release tags.
- Update SCR to reference this repository at a pinned commit.
- Verify clean-clone build, test, submodule initialisation, and benchmark commands.
- Reconcile project metadata and any remaining references to SCR as the governing authority.
- Establish release automation and publish a first independent release only after qualification.
