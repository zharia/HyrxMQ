# Fair RabbitMQ-vs-HyrxMQ AMQP performance benchmark

Permanent, transport-symmetric benchmark of the HyrxMQ AMQP front end against
the reference RabbitMQ broker, driven by a real `pika` client. It is **not**
part of `scripts/test_all.sh` (correctness suite stays fast and deterministic);
run it explicitly with `pixi run bench-fair`.

Files:

| File | Role |
|------|------|
| `harness.py` | runs the matrix (4 cells × payloads + latency + floors), writes `results.json` |
| `pika_uds.py` | AF_UNIX transport for pika (subclass only, no pika source change, no new deps) |
| `docker_hyrx.py` | throwaway HyrxMQ-in-container image + lifecycle (the fairness cell) |
| `index.py` | the single Performance Rating `R` + transport matrix + floors |
| `compare.py` | baseline capture (`--update-baseline`) and the regression gate |
| `run_all.sh` | preflight → build → measure → rate → gate → cleanup |
| `baseline.json` | captured reference run (regenerate only via an explicit human step) |
| `results.json` | latest raw run |

## Quick start

```bash
/tmp/amqp-venv/bin/python -c 'import pika; print(pika.__version__)'  # 1.4.4
bash benchmarks/perf/run_all.sh                                      # full matrix (~6-8 min)
pixi run bench-fair                                                  # same thing
pixi run bench-regress                                               # gate only
```

Fast smoke variant: `BENCH_ARGS=--quick BENCH_PAYLOADS=64,1024 bash benchmarks/perf/run_all.sh`

## The four cells

| cell | endpoint | network path |
|------|----------|--------------|
| `rabbit-tcp` | `127.0.0.1:5672` | live `node-rabbitmq` container, docker port publish |
| `hyrx-tcp-docker` | `127.0.0.1:5700` | **throwaway container on the same bridge**, published the same way |
| `hyrx-tcp-native` | `127.0.0.1:5701` | host process, plain loopback |
| `hyrx-uds` | `/tmp/hyrx-bench-<pid>.sock` | `AF_UNIX`, no TCP/IP at all |

`rabbit-tcp` vs `hyrx-tcp-docker` is the **fair pair** used for the headline
rating: both brokers are reached through an identical userspace-proxy hop, so
the difference is the engine and not the wiring. `hyrx-tcp-native` and
`hyrx-uds` are reported as the transport matrix (they show the docker tax and
the UDS advantage), never as the headline.

RabbitMQ has **no** Unix-socket listener, so `hyrx-uds` is compared only
against `hyrx-tcp-native`. No RabbitMQ-over-UDS number exists here, by design.

## Fairness rules enforced by the harness

1. One process, one pika version, **one connection to one broker at a time**,
   strictly sequential, no concurrency on either side.
2. Identical AMQP configuration on both brokers (`PROTOCOL` in `harness.py`):
   ephemeral non-durable queue + direct exchange, `x-expires`, `auto_ack=True`
   on the drain get, `delivery_mode=1`, `heartbeat=0`, `frame_max=131072`,
   `channel_max=1`, no publisher confirms, same credentials, same connection
   teardown (abrupt fd close on every cell — our broker does not implement
   `channel.close-ok`/`connection.close-ok`, so graceful close would block
   there; keeping it abrupt on both sides keeps the two sides symmetric and
   outside every timed window).
3. Explicit exchange + bind, never the default exchange: default-exchange
   auto-binding is broker-specific behaviour, so it would not be a shared
   semantic.
4. Closed-loop workload: publish → `basic_get(auto_ack)` in batches of ≤256, so
   the in-flight depth stays far below HyrxMQ's 1024-entry queue capacity
   (beyond it, publishes are dropped **silently** — a rate measured past that
   point would be meaningless). Under-delivery raises instead of reporting.
   Why not open-loop: HyrxMQ has no push-to-idle-subscriber path (deliveries
   are flushed on subscribe, capped at 128), so an "active consumer" cell would
   stall on one broker and not the other. Ack correctness is proven separately
   by `scripts/interop/pika_content.py`, not here.
5. 5 % warm-up per rep, count auto-calibrated per cell so a rep lasts ≥2.5 s
   and a cell stays under `--max-cell-seconds` (default 90 s); 5 reps, median
   reported, spread reported, rep-aligned 95 % CI on the rating.
6. Measured floors, both raw and subtracted: `amqp_open_close` (handshake +
   teardown, no traffic), `bare_connect` (raw TCP/AF_UNIX connect + close, no
   AMQP at all — the docker-proxy tax and the transport floor), `empty_get`
   (get-empty method round trip on an established connection — the per-message
   latency floor).
7. The reference broker is only ever connected to: never started, stopped,
   restarted or reconfigured. Teardown of the benchmark's own container/image
   is unconditional (also on `--quick` runs and failures).

## The Performance Rating

```
G_T = exp( mean_p[ ln( T_hyrx(p) / T_rabbit(p) ) ] )     # median msgs/sec
G_L = exp( mean_p[ ln( L_rabbit(p) / L_hyrx(p) ) ] )     # p50 round-trip µs
R   = ( G_T + G_L ) / 2                                  # only for the fair pair
```

`R = 1.000` is parity, `R = 1.050` means HyrxMQ is ~5 % better on the geometric
average of throughput and latency. Higher = HyrxMQ faster. `index.py` prints
the per-payload factors, the CI from rep-aligned pairs, and the list of what the
number does **not** claim (durability, concurrency, open-loop producer rate,
TLS, cross-machine comparability).

## Regression gate

```bash
# capture (explicit human step, after reviewing a clean run)
/tmp/amqp-venv/bin/python benchmarks/perf/compare.py --update-baseline \
    --now benchmarks/perf/results.json

# gate
/tmp/amqp-venv/bin/python benchmarks/perf/compare.py \
    --baseline benchmarks/perf/baseline.json --now benchmarks/perf/results.json
```

Thresholds live in one block at the top of `compare.py`: HyrxMQ cell
throughput drop > 10 %, HyrxMQ p99 rise > 25 %, |ΔR| > 0.10 → `REGRESSION`,
exit 1. Missing/incomparable data → `INCONCLUSIVE`, exit 2 (never a silent
pass). The host/runtime signature (CPU model, logical CPU count, Pika version and
RabbitMQ version) is recorded in both files. A source revision change is
expected in a code comparison and is reported separately; it is **not** a host
mismatch. Kernel, governor and Python remain in the report as environment
context. A true host/runtime signature mismatch is INCONCLUSIVE
(`--fail-on-host-mismatch` → exit 3), because cross-machine deltas are not
evidence of a source regression.

The performance-profile workflow uses one concurrency slot per branch and
**does not cancel an in-flight run** when newer source is pushed. A later
revision waits in the pending slot; documentation-only edits do not trigger a
full performance profile. This preserves complete paired measurements and a
3,600-second soak against the exact checked-out source instead of terminating
long-running work. Always cite the exact run SHA; a queued run is not
acceptance evidence.

The performance-profile workflow captures the immediate parent of the first
HyrxWASM performance-optimisation commit (commit `160166f`) as its
pre-optimisation source:
`0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a` on the same runner, reuses the
same RabbitMQ service and Pika runtime, and overlays the identical current
benchmark harness, cell helper, UDS client, runner and rating code into the
historical worktree. Only target broker source/build context differs. It
uploads the baseline capture and
`artifacts/performance/same-host-regression-report.json`.

The comparator's `--require-complete` mode is fail-closed. Both historical
and current captures must contain all five broker cells, all six throughput
payload sizes (64 B through 64 KiB), at least five valid throughput repetitions
for every cell/payload, and the 256 B p99 latency sample for every cell. A
missing cell/payload/repetition or p99 record returns exit 2 (`INCONCLUSIVE`);
it cannot pass merely because the remaining numeric cells show no regression. The checked-in
`baseline.json` remains a historical reference; its older CPU/RabbitMQ
signature must not be used to claim a cross-machine regression.

## Results

Latest numbers are generated by the run, not by this file — read
`results.json` / the printed table, or the report under
`program-increments/.../reports/perf_rabbitmq_vs_hyrxmq_fair.md`.


The runner builds `build/hyrxmq-listen` with the canonical Pixi task before
the local AF_UNIX preflight. This ordering is required for clean historical
worktrees: they do not inherit the current worktree's untracked `build/`
directory. A baseline run must not quietly lose its UDS cell merely because
the helper attempted to launch a binary before building it.


## Latest TLS and regression-comparison qualification

The TLS startup correction has passed the dedicated AMQP/TCP measurement.
Run #39, source `675ba22d52782486e15a71037353e66e92ab6a04`, passed 10/10
certification checks. At 1 KiB, plaintext measured 10,790.0 msg/s and TLS
9,730.0 msg/s, equivalent to 9.82% overhead and a TLS/plaintext throughput
ratio of 0.9018. The broker's mutual-TLS production default is not weakened;
the harness explicitly selects server-authenticated TLS in its test child.

Do not use run #39's same-host score: its old baseline
`844b86c6033c242de79135be67ecd2a3d2deddd0` failed a Docker TCP cell with
`channel_max exceeded`, making the aggregate comparison INCONCLUSIVE. The
current workflow uses `0d1d98ccdb14b8bb7a22301a4db59bcdd0d7cb8a`, immediately
before the first optimisation commit `160166f`. It overlays identical
current measurement scripts and verifies machine/runtime identity, while
preserving the pre-optimisation broker build inputs. A completed run against
this corrected baseline is still required before stating any regression or
improvement factor.

Run #39 was superseded during the one-hour soak. Its 10/10 TLS/plaintext
certification pass is valid; it does not prove a fresh 3,600-second soak for
the later optimisation revision.


The strict comparison gate was added in commit `d0bb824` after review found
that the former comparator could return exit 0 even when it printed
INCONCLUSIVE rows. `--require-complete` now rejects incomplete historical
or current captures: five cells, six throughput sizes, five repetitions per
cell/size, plus the 256-byte p99 latency probe per cell. Run #43's completed
baseline/current captures have since passed those strict checks with zero
issues. Strict-gate run #48 has also completed its paired matrix and strict
same-runner comparison steps successfully; its independent certification/
soak stage remains in progress.


The strict comparator also requires `all_verified=true` on every throughput
record. A broker cell with five measured rates but any delivered-body mismatch
is incomplete. If strict capture validation fails, the JSON output records
`verdict: INCONCLUSIVE`, the missing/failed requirements, and both host
signatures before exit 2.


The strict completeness gate also requires the core host/runtime identity
fields (CPU model/count, architecture, kernel, Python, Pika, RabbitMQ
version/image and source revision) to be present on both captures. An empty
CPU-governor string is permitted and compared as recorded; not every hosted
runner exposes a governor setting.

## Accepted same-runner comparison — run #43

Run [#43](https://github.com/zharia/HyrxMQ/actions/runs/53278112492) captured the immediate pre-optimisation revision `0d1d98c` and current revision `cca902c` on the same Intel Xeon 6975P-C runner (4 logical CPUs), kernel 7.0.0-1021-aws, Python 3.14.4, Pika 1.4.4 and RabbitMQ 4.4.2 / `rabbitmq:4-management`. The source SHA changes by design; all host identity fields match.

Both captures have all five cells, six payload sizes, five repetitions per cell/size, finite positive rates, `all_verified=true`, and the required 256-byte p99 probe. Both pass the strict completeness rules with **zero issues**. The matched same-host rating is **R=0.983 -> R=0.955**, delta **-0.028** against the +/-0.10 non-regression threshold; current 95% CI [0.9521, 0.9613]. All 28 Hyrx-gated throughput/p99 rows pass. The measurement is a single-connection closed-loop comparison; current R is below 1, so it is not a claim of beating RabbitMQ.

Full raw capture: [artifact 18461690204](https://github.com/zharia/HyrxMQ/actions/runs/53278112492/artifacts/18461690204). The follow-up formal strict-gate workflow #48 remains an additional CI confirmation; it does not change the strict completeness result already established from the #43 captures.
