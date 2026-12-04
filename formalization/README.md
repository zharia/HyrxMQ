# Hyrx Core formalisation

This directory contains the independent Lean 4 model for selected Hyrx Core
message, routing, and queue semantics.

## Build

From this directory:

    lake update
    lake build

The compiler version is pinned in lean-toolchain. The project currently uses
Lean's standard library only and has no Mathlib dependency.

See ../docs/FORMALIZATION.md for the semantic scope, explicit exclusions,
proof-status vocabulary, and staged refinement programme.

The theorems in this project establish properties of the abstract Lean model.
They do not yet establish that the Mojo implementation refines that model.
