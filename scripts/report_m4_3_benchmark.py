#!/usr/bin/env python3
import argparse
import glob
import os
import re
import statistics

def latency_ns(text):
    m = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*(ns|us|µs|ms)", text)
    if not m:
        return None
    value = float(m.group(1))
    unit = m.group(2)
    return value * {"ns": 1, "us": 1_000, "µs": 1_000, "ms": 1_000_000}[unit]

def parse_file(path):
    text = open(path, encoding="utf-8").read()
    results = {}
    blocks = re.split(r"(?m)^---\s*$", text)
    for block in blocks:
        size = re.search(r"Workload:\s+Router\\.consume,\\s+(\\d+) B", block)
        rate = re.search(r"Throughput:\s+([0-9]+(?:\.[0-9]+)?)\s+msgs/sec", block)
        if not size or not rate:
            continue
        def get_latency(label):
            m = re.search(r"(?m)^\s*" + re.escape(label) + r":\s*(.+)$", block)
            return latency_ns(m.group(1)) if m else None
        results[int(size.group(1))] = {"throughput": float(rate.group(1)), "p50_ns": get_latency("p50"), "p95_ns": get_latency("p95")}
    return results

def median(values):
    return statistics.median(values) if values else None

def fmt(value, digits=2):
    return "n/a" if value is None else f"{value:.{digits}f}"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", required=True)
    ap.add_argument("--base-ref", required=True)
    ap.add_argument("--candidate-ref", required=True)
    ap.add_argument("--repetitions", type=int, default=5)
    args = ap.parse_args()
    parsed = {"base": {}, "candidate": {}}
    for revision in parsed:
        for path in sorted(glob.glob(os.path.join(args.raw_dir, f"{revision}-rep-*.txt"))):
            rep = int(re.search(r"rep-(\d+)", path).group(1))
            parsed[revision][rep] = parse_file(path)
    sizes = (64, 256)
    lines = ["# M4.3 paired benchmark report", "",
             f"- Baseline: `{args.base_ref}`", f"- Candidate: `{args.candidate_ref}`",
             f"- Repetitions: {args.repetitions}",
             "- Workload: isolated Router.consume; publish before and acknowledge after each timed call",
             "- Execution: same runner, same locked Pixi/Mojo environment; execution order alternated by repetition",
             "", "| Payload | Baseline median [min–max] msg/s | Candidate median [min–max] msg/s | Change | Candidate wins | Baseline p50 / p95 | Candidate p50 / p95 |",
             "|---:|---:|---:|---:|---:|---:|---:|"]
    all_pass = True
    for size in sizes:
        b = [parsed["base"][r][size]["throughput"] for r in parsed["base"] if size in parsed["base"][r]]
        c = [parsed["candidate"][r][size]["throughput"] for r in parsed["candidate"] if size in parsed["candidate"][r]]
        bp50 = [parsed["base"][r][size]["p50_ns"] for r in parsed["base"] if size in parsed["base"][r] and parsed["base"][r][size]["p50_ns"] is not None]
        cp50 = [parsed["candidate"][r][size]["p50_ns"] for r in parsed["candidate"] if size in parsed["candidate"][r] and parsed["candidate"][r][size]["p50_ns"] is not None]
        bp95 = [parsed["base"][r][size]["p95_ns"] for r in parsed["base"] if size in parsed["base"][r] and parsed["base"][r][size]["p95_ns"] is not None]
        cp95 = [parsed["candidate"][r][size]["p95_ns"] for r in parsed["candidate"] if size in parsed["candidate"][r] and parsed["candidate"][r][size]["p95_ns"] is not None]
        bm, cm = median(b), median(c)
        change = ((cm / bm) - 1) * 100 if bm and cm else None
        b_range = f"{fmt(bm)} [{fmt(min(b))}–{fmt(max(b))}]" if b else "n/a"
        c_range = f"{fmt(cm)} [{fmt(min(c))}–{fmt(max(c))}]" if c else "n/a"
        wins = sum(1 for r in set(parsed["base"]) & set(parsed["candidate"]) if size in parsed["base"][r] and size in parsed["candidate"][r] and parsed["candidate"][r][size]["throughput"] > parsed["base"][r][size]["throughput"])
        complete = len(b) == args.repetitions and len(c) == args.repetitions
        passed = complete and change is not None and change >= 2.0 and wins >= max(4, args.repetitions - 1)
        all_pass = all_pass and passed
        lines.append(f"| {size} B | {b_range} | {c_range} | {fmt(change)}% | {wins}/{args.repetitions} | {fmt(median(bp50)/1000 if bp50 else None)} / {fmt(median(bp95)/1000 if bp95 else None)} µs | {fmt(median(cp50)/1000 if cp50 else None)} / {fmt(median(cp95)/1000 if cp95 else None)} µs |")
    lines += ["", "## Verdict", "",
              "**PASS** — both payload sizes improved by at least 2% in the median, with wins in at least four of five paired repetitions." if all_pass else "**INCONCLUSIVE / NOT ACCEPTED** — the repeatable-improvement threshold was not met for every payload size. Keep the M4.3 performance gate open; do not infer a win from fewer source-level probes.",
              "", "Raw per-repetition output and host metadata accompany this report.", ""]
    report = "\n".join(lines)
    path = os.path.join(args.raw_dir, "REPORT_M4_3.md")
    open(path, "w", encoding="utf-8").write(report)
    print(report)
    print(f"WROTE {path}")

if __name__ == "__main__":
    main()