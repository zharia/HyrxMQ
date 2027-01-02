#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FIXTURE="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-checkpoint-cycles.XXXXXX")"
trap 'rm -rf "$FIXTURE"' EXIT INT TERM
cargo build --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml --release --bin checkpoint_cycle_soak
rust/hyrxmq-persistence-ffi/target/release/checkpoint_cycle_soak "$FIXTURE"
