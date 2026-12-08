#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
rm -rf build/rust-wal-no-checkpoint-data
mkdir -p build/rust-wal-no-checkpoint-data
bash scripts/mojo_rust_link.sh build -I src -I vendor/flare \
    tests/phase10/rust_wal_no_checkpoint_test.mojo \
    -o build/rust-wal-no-checkpoint-test
MODULAR_DEBUG=stack-trace-on-error build/rust-wal-no-checkpoint-test
