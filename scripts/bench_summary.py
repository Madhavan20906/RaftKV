#!/usr/bin/env python3
"""Prints a Markdown summary of bench-results/results.jsonl (median of repeats)."""
import json, statistics, sys
from collections import OrderedDict

rows = OrderedDict()
machine = ""
for line in open(sys.argv[1] if len(sys.argv) > 1 else "bench-results/results.jsonl"):
    r = json.loads(line)
    machine = r.get("machine", machine)
    rows.setdefault(r["label"], []).append(r)

def med(rs, k):
    v = [r.get(k, 0) for r in rs]
    return statistics.median(v) if v else 0

print(f"Machine: {machine}\n")
print("| Setup | ops/s (median) | ops/s (min..max) | p50 ms | p99 ms | p99.9 ms | errors | runs |")
print("|---|---:|---:|---:|---:|---:|---:|---:|")
for label, rs in rows.items():
    if rs[0]["mode"] != "throughput":
        continue
    ops = [r["ops_per_sec"] for r in rs]
    print(f"| {label} | {med(rs,'ops_per_sec'):,.0f} | {min(ops):,.0f}..{max(ops):,.0f} | "
          f"{med(rs,'p50_ms'):.2f} | {med(rs,'p99_ms'):.1f} | {med(rs,'p999_ms'):.1f} | "
          f"{sum(r['errors'] for r in rs)} | {len(rs)} |")
print()
print("| Failover | kills | new leader p50 / p99 / max (ms) | first successful write p50 / p99 / max (ms) |")
print("|---|---:|---:|---:|")
for label, rs in rows.items():
    if rs[0]["mode"] != "failover":
        continue
    r = rs[0]
    print(f"| {label} | {r['runs']} | {r['elect_p50_ms']:.0f} / {r['elect_p99_ms']:.0f} / {r['elect_max_ms']:.0f} | "
          f"{r['p50_ms']:.0f} / {r['p99_ms']:.0f} / {r['max_ms']:.0f} |")
