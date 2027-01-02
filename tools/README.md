# Repository support tools

This directory contains developer/repository utilities. It is deliberately
separate from the Hyrx messaging engine and HyrxMQ broker runtime: tools may
inspect the tree, drive engineering workflows or support local agent
coordination, but broker semantics belong under `src/`.

## Contents

| Path | Purpose | Boundary |
|---|---|---|
| `check_phase0.py` | Deterministic repository-structure preflight for the original Phase 0 contract. Checks required paths and reports whether `mojo` is available; it does not build or test the broker. | Repository hygiene only. |
| `bench/` | Reserved workspace for small developer bench helpers. The maintained benchmark suites live under the top-level `benchmarks/` directory. | Not a benchmark source of truth. |
| `inter_agent_com/` | Optional Python/Pika inter-agent coordination bus, CLI, local daemon and stdio MCP server. See its own [README](inter_agent_com/README.md), [protocol](inter_agent_com/protocol.md) and [MCP guide](inter_agent_com/MCP.md). | Development coordination plane, not HyrxMQ product functionality. |

## Running the repository preflight

From the repository root:

```bash
python3 tools/check_phase0.py
```

The check fails if its required Phase 0 files are absent. Mojo is optional for
this structural check: when `mojo` is not in `PATH`, the tool reports that
the toolchain is **not proven** rather than pretending a compiler check passed.
Use the canonical Pixi tasks and CI for build/test qualification.

## Inter-agent communication caution

`tools/inter_agent_com` is an auxiliary local tool and is not part of the
HyrxMQ broker's data plane or supported runtime API. Its sample defaults target
a local development RabbitMQ instance and are not production credentials.
The helper's own documentation records its shared-vhost trust model and lack
of per-agent broker ACL isolation; provision dedicated credentials and a
suitable broker boundary before using it outside a trusted development node.

Keep utility code small, deterministic, auditable and replaceable. Do not move
message routing, queue management, transport or protocol implementation into
this directory.
