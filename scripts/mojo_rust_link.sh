#!/usr/bin/env bash
# Build and link the Rust WAL C ABI for every Mojo executable that imports
# Hyrx core storage. Mojo's JIT "run" path does not honour external linker
# objects, so run-mode requests are compiled to a temporary executable first.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
cargo build --release --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml --target-dir target
mkdir -p build
cc -std=c11 -Wall -Wextra -Werror \
    -Irust/hyrxmq-persistence-ffi/include \
    -c rust/hyrxmq-persistence-ffi/tests/mojo_link_shim.c \
    -o build/persistence_mojo_link_shim.o

link_args=(
    -Xlinker build/persistence_mojo_link_shim.o
    -Xlinker target/release/libhyrxmq_persistence.a
    -Xlinker -ldl -Xlinker -lpthread -Xlinker -lm
    -Xlinker -lrt -Xlinker -lutil
)

action="${1:-}"
if [ "$action" = "run" ]; then
    shift
    compile_args=()
    program_args=()
    after_separator=0
    for arg in "$@"; do
        if [ "$after_separator" -eq 1 ]; then
            program_args+=("$arg")
        elif [ "$arg" = "--" ]; then
            after_separator=1
        else
            compile_args+=("$arg")
        fi
    done
    bin="$(mktemp "$ROOT/build/mojo-rust-run.XXXXXX")"
    rm -f "$bin"
    trap 'rm -f "$bin"' EXIT
    mojo build "${compile_args[@]}" "${link_args[@]}" -o "$bin"
    "$bin" "${program_args[@]}"
elif [ "$action" = "build" ]; then
    shift
    exec mojo build "$@" "${link_args[@]}"
else
    echo "usage: $0 {build|run} [Mojo arguments...]" >&2
    exit 2
fi
