# HyrxMQ performance certification (M9)

Thresholded performance certification and extended soak testing for the
HyrxMQ broker (`build/hyrxmq-listen`). This directory is **not** part of the
correctness suite: it is a long-running empirical measurement that produces a
machine-readable report and a three-state verdict: `PASS`, `FAIL`, or
`INCOMPLETE`. Missing required measurements are never treated as a pass.

Files:

| File | Role |
|------|------|
| `certify.py` | performance certification driver (throughput, latency, memory, TLS overhead) |
| `soak.py` | extended soak driver (RSS/fd sampling, leak detection, latency drift) |
| `thresholds.json` | regression thresholds both drivers gate on |
| `run_certification.sh` | build → start broker → certify → soak → stop broker, with `trap` cleanup |
| `results/` | generated JSON reports + broker logs (not source of truth) |

## Quick start

```bash
bash benchmarks/certification/run_certification.sh --quick   # smoke (~30s)
bash benchmarks/certification/run_certification.sh           # full
SOAK_DURATION=3600 bash benchmarks/certification/run_certification.sh  # 1-hour soak
```

Standalone (already-running broker, no `run_certification.sh`):

```bash
python3 benchmarks/certification/certify.py --port 5673 --broker-pid "$(pgrep -f hyrxmq-listen)"
python3 benchmarks/certification/soak.py --duration 3600 --rate 200 --port 5673 --broker-pid "$PID"
```

## What is measured, how

All scenarios drive the **same single broker connection at a time**, closed
loop, so the measured rate is meaningful and the queue never exceeds its
1024-entry capacity (publishes past capacity are dropped **silently** by the
broker; the harness batches at ≤1024 and raises on under-delivery rather than
reporting a hollow rate).

| Metric | Method |
|--------|--------|
| throughput (msgs/s) | closed-loop publish → `basic_get(auto_ack)` cycle, 5 % warm-up, median of the timed window |
| latency p50/p95/p99/p99.9 | publish → get round trip, one message in flight |
| memory per message (bytes) | (peak − baseline broker `VmRSS`) ÷ queued messages, sampled from `/proc/<pid>/status` |
| TLS overhead (%) | 1 KB plaintext throughput vs 1 KB TLS throughput on the same binary |
| soak RSS growth | per-half medians of sampled `VmRSS`, plus monotonicity |
| soak fd growth | sampled `/proc/<pid>/fd` count, second half vs first half |
| soak latency drift | second-half p99 vs first-half p99 |

Scenarios: **1 KB**, **64 KB**, **1 MB**, each plaintext and (when configured)
TLS. TLS uses a self-signed cert generated with `openssl` into a temp dir, or an
explicit `--tls-cert` / `--tls-key`. If `openssl` is absent and no cert is
given, the TLS scenario is SKIPped, never faked.

Broker build knobs honoured: `HYRXMQ_HOST`, `HYRXMQ_PORT`,
`HYRXMQ_TLS_ENABLED`, `HYRXMQ_TLS_CERT`, `HYRXMQ_TLS_KEY` (see
`src/hyrxmq/main_listen.mojo`). Credentials default to `admin` / `password`
(`HYRX_USER` / `HYRX_PASS`).

Client: `pika` is required for full certification. A raw-socket fallback
measures only the transport floor (TCP connect + AMQP protocol-header
handshake and connection churn); it cannot validate message throughput,
latency, memory or TLS overhead. Missing metrics are `SKIP`, and the overall
verdict is `INCOMPLETE`, never `PASS`.

The TLS-overhead cell is ordinary server-authenticated TLS using the same
broker binary and an ephemeral self-signed test certificate. The harness sets
`HYRXMQ_TLS_VERIFY_PEER=false` in the TLS child process because the production
default (`true`) is mutual TLS and requires a client certificate and CA
bundle. This does not alter the production default. The Pika probe disables
certificate validation only for this disposable self-signed benchmark
endpoint; production clients must validate the broker certificate.

A failed TLS startup retains its child output under
`results/tls-startup-*.log`, with the relative path in the JSON report.
TLS startup failure, missing OpenSSL, an explicit `--no-tls`, or unavailable
Pika makes the full profile `INCOMPLETE` and exits non-zero. `--quick`
reduces sample counts but still requires all scenarios. Use `--no-tls` only
for a diagnostic plaintext-only run; it is not a full certification pass.

## Thresholds

`thresholds.json` is the single gate definition:

```json
"min_throughput_1kb": 5000,
"min_throughput_64kb": 1000,
"min_throughput_1mb": 100,
"max_p99_latency_ms_1kb": 50,
"max_p99_latency_ms_64kb": 100,
"max_p99_latency_ms_1mb": 250,
"max_p999_latency_ms_1kb": 200,
"max_memory_per_msg_bytes": 4096,
"max_tls_overhead_pct": 60,
"min_tls_throughput_ratio": 0.5,
"soak_max_rss_growth_pct": 10,
"soak_max_fd_growth": 16,
"soak_max_p99_degradation_pct": 25
```

`certify.py` exits zero only when every required check is measured and passes.
Any failed check yields `FAIL`; any missing required check yields
`INCOMPLETE` and a non-zero exit. `soak.py` exits non-zero on RSS growth,
fd growth, p99 drift, or a broker that died mid-soak.

## Hardware assumptions

Thresholds are a **floor for a quiet, modern x86-64 development host**
(comparable to the benchmark baseline: AMD Ryzen-class CPU, ≥4 cores, local
loopback, CPU governor not thermally throttled, no competing load). They are
**not** cross-machine comparable: absolute throughput/latency depends on CPU,
kernel, governor and load. Re-measure the thresholds on the target class of
hardware before treating a failure as a regression. Record the host signature
the drivers embed in every report (`cpu_model`, `nproc`, `kernel`, `python`,
`pika_version`, `hyrxmq_git_head`, `governor`).

Memory is sampled from `/proc`, so it is Linux-only (as is the broker's fd
accounting). The soak drivers require a live `/proc`; on non-Linux the sampling
is skipped and the corresponding checks are SKIP.

## How to reproduce

1. Build the broker:
   `pixi run mojo build -I src -I vendor/flare src/hyrxmq/main_listen.mojo -o build/hyrxmq-listen`
2. Ensure `pika` (optional; the scripts create `/tmp/hyrxmq-cert-venv` if not):
   `python3 -m venv /tmp/hyrxmq-cert-venv && /tmp/hyrxmq-cert-venv/bin/pip install 'pika==1.4.4'`
3. Run: `bash benchmarks/certification/run_certification.sh`
4. Inspect `results/certification-*.json`, `results/soak-*.json` and any
   `results/tls-startup-*.log`; the process exit code is authoritative
   (0 = complete PASS; non-zero = FAIL or INCOMPLETE).

The broker process is always torn down (shell `trap` on EXIT/INT/TERM; the
Python drivers stop a broker they spawned, and never stop an attached one). No
existing benchmark file is modified by these drivers.


## Listener build contract

The certification runner builds an absent listener using the canonical
`pixi run hyrxmq-listen` task. This is intentional: the task stages
`libflare_tls.so` and compiles the bounded-shutdown shim before linking the
listener binary. A bare Mojo compile omits required runtime/linker inputs and
is not an equivalent broker build.


## Recorded AMQP/TCP TLS result

The corrected server-authenticated TLS measurement passed on 2 January 2027
in [performance profile run #39](https://github.com/zharia/HyrxMQ/actions/runs/53273903310),
source `675ba22d52782486e15a71037353e66e92ab6a04`: **10/10 certification
checks passed**. For the 1 KiB workload, plaintext throughput was 10,790.0
messages/s and TLS throughput 9,730.0 messages/s. That is 9.82% throughput
overhead and a 0.9018 TLS/plaintext throughput ratio, inside the configured
60% maximum overhead and 0.50 minimum ratio. The server-authenticated test
mode is set only in the spawned benchmark broker; production mutual-TLS
defaults are unchanged.

Run #39 was cancelled during the separate one-hour soak. This does not
invalidate the completed TLS certification, but it means the new fast-path
revision still needs a full 3,600-second soak before its stability gate is
accepted.

## Latest complete certification and soak — run #43

[Performance profile #43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492), source `cca902cc7ba1478c8a0bf1be60a8b939572f942a`, passed the full certification and soak. Machine-readable evidence is in [artifact 18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204).

**Certification: 10/10 PASS.**

| Metric | Measured | Threshold |
|---|---:|---:|
| Throughput, 1 KiB | 9,765.3 msg/s | >=5,000 |
| Throughput, 64 KiB | 5,723.9 msg/s | >=1,000 |
| Throughput, 1 MiB | 559.1 msg/s | >=100 |
| p99, 1 KiB | 0.144 ms | <=50 ms |
| p99, 64 KiB | 0.2044 ms | <=100 ms |
| p99, 1 MiB | 1.9882 ms | <=250 ms |
| p99.9, 1 KiB | 0.3179 ms | <=200 ms |
| Memory per message, 1 KiB | 32 bytes | <=4,096 |
| TLS overhead, 1 KiB | 6.79% | <=60% |
| TLS/plaintext throughput ratio | 0.9321 | >=0.50 |

Plaintext/TLS 1 KiB throughput was 9,765.3 / 9,102.2 msg/s. The server-authenticated TLS override is confined to the spawned benchmark process; production mTLS defaults are unchanged.

**Soak: 3,600 seconds PASS.** 100 operations/s, 1 KiB payload, 360,000 measured latency operations, zero errors, broker alive at end, 721 samples. RSS 175,952 KiB at first and last sample (0% growth); file descriptors 8 at start/end, peak 9 (growth 1); p99 changed from 0.8898 ms to 0.8712 ms (-2.09%). All resource and latency-drift checks passed.
