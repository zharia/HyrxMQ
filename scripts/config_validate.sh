#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p build
cp vendor/libflare_tls.so build/libflare_tls.so
clang -O2 -c src/hyrxmq/shutdown_shim.c -o build/shutdown_shim.o
bash scripts/mojo_rust_link.sh build -I src -I vendor/flare \
  -Xlinker build/shutdown_shim.o src/hyrxmq/main_listen.mojo \
  -o build/hyrxmq-listen
exec build/hyrxmq-listen config validate
