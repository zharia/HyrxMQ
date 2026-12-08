#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BASE_REF="${BASE_REF:-1bceeaaddbcfead1af130266b3783dc3ff01691e}"
CANDIDATE_REF="${CANDIDATE_REF:-$(git rev-parse HEAD)}"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/m4-3-ab}"
REPETITIONS="${REPETITIONS:-5}"
mkdir -p "$OUT_DIR"

TMP_DIR="$(mktemp -d)"
cleanup() {
  git worktree remove --force "$TMP_DIR/base" >/dev/null 2>&1 || true
  git worktree remove --force "$TMP_DIR/candidate" >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

git worktree add --detach "$TMP_DIR/base" "$BASE_REF"
git worktree add --detach "$TMP_DIR/candidate" "$CANDIDATE_REF"
git -C "$TMP_DIR/base" submodule update --init --recursive
git -C "$TMP_DIR/candidate" submodule update --init --recursive
# Use the exact same benchmark fixture at both revisions; only engine sources differ.
cp "$TMP_DIR/candidate/benchmarks/interleaved_direct.mojo" "$TMP_DIR/base/benchmarks/interleaved_direct.mojo"

echo "BASE_REF=$BASE_REF" | tee "$OUT_DIR/metadata.txt"
echo "CANDIDATE_REF=$CANDIDATE_REF" | tee -a "$OUT_DIR/metadata.txt"
echo "REPETITIONS=$REPETITIONS" | tee -a "$OUT_DIR/metadata.txt"
echo "HOST=$(uname -a)" | tee -a "$OUT_DIR/metadata.txt"
echo "CPU=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)" | tee -a "$OUT_DIR/metadata.txt"
echo "NPROC=$(nproc)" | tee -a "$OUT_DIR/metadata.txt"
echo "MEMORY=$(grep MemTotal /proc/meminfo | awk '{print $2 " kB"}')" | tee -a "$OUT_DIR/metadata.txt"
echo "MOJO_VERSION=$(pixi run mojo --version 2>&1 | head -1)" | tee -a "$OUT_DIR/metadata.txt"

echo 'Building baseline benchmark...'
pixi run mojo build -I "$TMP_DIR/base/src" -I "$TMP_DIR/base/vendor/flare" "$TMP_DIR/base/benchmarks/interleaved_direct.mojo" -o "$TMP_DIR/base-bench"
echo 'Building candidate benchmark...'
pixi run mojo build -I "$TMP_DIR/candidate/src" -I "$TMP_DIR/candidate/vendor/flare" "$TMP_DIR/candidate/benchmarks/interleaved_direct.mojo" -o "$TMP_DIR/candidate-bench"

run_one() {
  local revision="$1"
  local rep="$2"
  local binary="$TMP_DIR/${revision}-bench"
  local output="$OUT_DIR/${revision}-rep-${rep}.txt"
  echo "Running ${revision}, repetition ${rep}"
  pixi run "$binary" > "$output"
}

for rep in $(seq 1 "$REPETITIONS"); do
  if (( rep % 2 == 1 )); then
    run_one base "$rep"
    run_one candidate "$rep"
  else
    run_one candidate "$rep"
    run_one base "$rep"
  fi
done

python3 scripts/report_m4_3_benchmark.py --raw-dir "$OUT_DIR" --base-ref "$BASE_REF" --candidate-ref "$CANDIDATE_REF" --repetitions "$REPETITIONS"
echo "Benchmark artifacts: $OUT_DIR"