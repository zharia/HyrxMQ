#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
rm -rf build/rust-wal-journal-data
cargo build --release --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml --target-dir target
mkdir -p build/rust-wal-journal-data
cc -std=c11 -Wall -Wextra -Werror \
    -Irust/hyrxmq-persistence-ffi/include \
    -c rust/hyrxmq-persistence-ffi/tests/mojo_link_shim.c \
    -o build/persistence_mojo_link_shim.o
mojo build -I src -I vendor/flare tests/phase10/rust_wal_journal_test.mojo \
    -Xlinker build/persistence_mojo_link_shim.o \
    -Xlinker target/release/libhyrxmq_persistence.a \
    -Xlinker -ldl -Xlinker -lpthread -Xlinker -lm \
    -Xlinker -lrt -Xlinker -lutil \
    -o build/rust-wal-journal-test
MODULAR_DEBUG=stack-trace-on-error build/rust-wal-journal-test
