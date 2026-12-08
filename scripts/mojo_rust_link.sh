#!/usr/bin/env bash
# Build and link the Rust WAL C ABI for every Mojo executable that imports
# Hyrx core storage. This keeps the Rust backend available without changing
# the disabled/native-file runtime defaults.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
cargo build --release --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml --target-dir target
mkdir -p build
cc -std=c11 -Wall -Wextra -Werror \
    -Irust/hyrxmq-persistence-ffi/include \
    -c rust/hyrxmq-persistence-ffi/tests/mojo_link_shim.c \
    -o build/persistence_mojo_link_shim.o
exec mojo "$@" \
    -Xlinker build/persistence_mojo_link_shim.o \
    -Xlinker target/release/libhyrxmq_persistence.a \
    -Xlinker -ldl -Xlinker -lpthread -Xlinker -lm \
    -Xlinker -lrt -Xlinker -lutil
