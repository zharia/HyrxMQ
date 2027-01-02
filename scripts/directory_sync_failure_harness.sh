#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
FIXTURE="$(mktemp -d "${TMPDIR:-/tmp}/hyrxmq-dirsync-eio.XXXXXX")"
SHIM="$FIXTURE/dirsync-eio.so"
TRIGGER="$FIXTURE/trigger"
FIRED="$FIXTURE/fired"
trap 'rm -rf "$FIXTURE"' EXIT INT TERM
command -v gcc >/dev/null 2>&1 || { echo "DIRECTORY_SYNC_EIO=FAIL gcc missing"; exit 1; }
cargo build --manifest-path rust/hyrxmq-persistence-ffi/Cargo.toml --release --bin directory_sync_failure
gcc -shared -fPIC -O2 -Wall -Wextra -Werror scripts/directory_sync_failure_inject.c -o "$SHIM"
: > "$TRIGGER"
env LD_PRELOAD="$SHIM" HYRX_DIRSYNC_TARGET="$FIXTURE/wal" \
    HYRX_DIRSYNC_TRIGGER="$TRIGGER" HYRX_DIRSYNC_FIRED="$FIRED" \
    rust/hyrxmq-persistence-ffi/target/release/directory_sync_failure "$FIXTURE"
echo "DIRECTORY_SYNC_EIO=PASS"
