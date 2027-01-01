#!/usr/bin/env bash
# Run one or more test directory groups. Each file is isolated so a failure is
# attributed to a specific test; intended for parallel GitHub Actions jobs.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ "$#" -lt 1 ]; then
    echo "usage: $0 <test-directory> [test-directory ...]" >&2
    exit 2
fi

if command -v mojo >/dev/null 2>&1; then
    MOJO=(bash scripts/mojo_rust_link.sh)
elif command -v pixi >/dev/null 2>&1; then
    MOJO=(pixi run bash scripts/mojo_rust_link.sh)
else
    echo "error: neither 'mojo' nor 'pixi' found on PATH" >&2
    exit 127
fi

files=()
for dir in "$@"; do
    if [ ! -d "$dir" ]; then
        echo "error: test directory does not exist: $dir" >&2
        exit 2
    fi
    while IFS= read -r file; do
        files+=("$file")
    done < <(find "$dir" -type f -name '*.mojo' | sort)
done

if [ "${#files[@]}" -eq 0 ]; then
    echo "error: no Mojo test files found in requested directories" >&2
    exit 2
fi

pass=0
fail=0
skip=0
failed_files=()
for file in "${files[@]}"; do
    if [ "${HYRX_PRODUCT_QUALIFICATION:-0}" = "1" ]; then
        case "$file" in
            tests/phase8/storage_test.mojo|tests/phase10/checkpoint_codec_test.mojo|tests/phase10/checkpoint_process_crash_reader.mojo|tests/phase10/checkpoint_process_crash_writer.mojo|tests/phase10/checkpoint_wal_lifecycle_test.mojo|tests/phase10/disk_failure_test.mojo|tests/phase10/persistence_crash_test.mojo|tests/phase10/sigkill_test.mojo|tests/phase10/router_checkpoint_filesystem_failure_test.mojo|tests/phase10/rust_wal_journal_test.mojo|tests/phase10/rust_wal_no_checkpoint_test.mojo|tests/phase10/rust_wal_sync_failure_test.mojo|tests/phase10/wal_compaction_test.mojo|tests/phase10/wal_hardening_test.mojo)
                printf 'SKIP  %s (historical persistence research; outside product scope)\\n' "$file"
                skip=$((skip + 1))
                continue
                ;;
        esac
    fi
    out="$(mktemp)"
    err="$(mktemp)"
    "${MOJO[@]}" run -I src -I vendor/flare "$file" >"$out" 2>"$err"
    rc=$?

    if [ "$file" = "tests/_selftest/assertion_negfail.mojo" ]; then
        # This test is deliberately supposed to fail at runtime. Accept only
        # the expected assertion path: execution reached the pre-check marker,
        # returned non-zero, and never reached the post-check marker.
        if [ "$rc" -ne 0 ] &&
           grep -q '^NEGFAIL_BEFORE$' "$out" &&
           ! grep -q '^NEGFAIL_AFTER_MUST_NOT_PRINT$' "$out"; then
            printf 'PASS  %s (expected assertion failure)\n' "$file"
            pass=$((pass + 1))
        else
            printf 'FAIL  %s (expected assertion failure; exit=%s)\n' "$file" "$rc"
            tail -10 "$out" | sed 's/^/   out| /'
            tail -10 "$err" | sed 's/^/  err| /'
            fail=$((fail + 1))
            failed_files+=("$file")
        fi
    elif [ "$rc" -eq 0 ] && grep -Eq '(=|_)PASS$' "$out"; then
        printf 'PASS  %s\n' "$file"
        pass=$((pass + 1))
    else
        printf 'FAIL  %s (exit=%s)\n' "$file" "$rc"
        tail -10 "$out" | sed 's/^/   out| /'
        tail -10 "$err" | sed 's/^/  err| /'
        fail=$((fail + 1))
        failed_files+=("$file")
    fi
    rm -f "$out" "$err"
done

echo
echo "TOTAL pass=$pass fail=$fail skipped=$skip"
if [ "$fail" -ne 0 ]; then
    printf 'failed: %s\n' "${failed_files[@]}"
    exit 1
fi
