#!/usr/bin/env bash
# Capture a reproducible target-host Mojo FileStorage vs Rust WAL A/B run.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
OUT="${HYRXMQ_PERSISTENCE_BENCH_OUT:-program-increments/v0.0.5/reports/M1.1_TARGET_HOST_AB_BENCHMARK.md}"
mkdir -p "$(dirname "$OUT")"

{
  echo "# M1.1 target-host persistence A/B benchmark"
  echo
  echo "- Captured: $(date --iso-8601=seconds)"
  echo "- Repository revision: $(git rev-parse HEAD)"
  echo "- Working tree: $(if [ -z "$(git status --porcelain)" ]; then echo clean; else echo dirty; fi)"
  echo "- Kernel: $(uname -srmo)"
  echo "- CPU:"
  if command -v lscpu >/dev/null 2>&1; then
    lscpu | grep -E '^(Architecture|CPU\(s\)|Model name|Thread|Core|Socket|NUMA node|CPU max MHz|CPU min MHz):' | sed 's/^/  - /'
  else
    grep -m1 'model name' /proc/cpuinfo | sed 's/^/  - /' || true
  fi
  echo "- CPU governor: $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unavailable)"
  echo "- Pixi: $(pixi --version 2>&1 | head -n1)"
  echo "- Mojo: $(pixi run mojo --version 2>&1 | head -n1)"
  echo "- Rust: $(rustc --version 2>&1)"
  echo
  echo "## Measurement"
  echo
  echo 'Both backends write the same 25,000 framed 256-byte records per sample, then sync the WAL and parent directory. Five fresh-directory samples are measured. This is a storage-path microbenchmark, not broker throughput.'
  echo
  echo '~~~text'
} > "$OUT"

echo "Building persistence A/B executable..."
pixi run persistence-ffi-benchmark-build 2>&1 | tee -a "$OUT"
echo "Running target-host persistence A/B..."
pixi run persistence-ffi-benchmark 2>&1 | tee -a "$OUT"
{
  echo '~~~'
  echo
  echo "## Interpretation"
  echo
  echo "Retain all five paired samples. Compare the per-sample Rust/native ratios and their spread; do not infer a production default change from the aggregate alone. Re-run under the same power profile and with competing workloads quiescent."
} >> "$OUT"
echo "TARGET_HOST_BENCHMARK_REPORT=$OUT"
