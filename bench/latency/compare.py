#!/usr/bin/env python3
"""Milestone 4's client comparison, ad hoc (analyze.py is milestone 7).

    python3 -I compare.py [--keep-csv] <run dir>... > report.txt

For every step of the given run.py result directories: oha clients' latency
percentiles computed from their csv over the measured window (rows whose
request-start is in [warm-up, duration)), with TTFB, the count over 10 ms
and the stall episodes; wrk2's from its step.json. Then one table per rate
(every repetition, and the median/min/max where there are several), and the
agreement of each oha client with wrk2 on p50 and p99 against the 10%
criterion of PLAN.md §7 milestone 4, |oha - wrk2| / wrk2 <= 10%.

A stall episode is a run of consecutive 100 ms slots, by release time
(request-start - (request-duration - Response-delay), the time oha stamped
the request with), that hold a request over 10 ms. Its result index is the
number of results completed (request-start + Response-delay) before it
starts: the length of oha's result Vec at that time, so a doubling stall of
stock oha starts near a power of two.

Unless --keep-csv is given, the csv of each oha step is deleted once it is
summarised: the summary goes to <step>/compare.json first.
"""

from __future__ import annotations

import argparse
import bisect
import gzip
import json
import math
import statistics
import sys
from array import array
from pathlib import Path

SLOW_MS = 10.0
SLOT_S = 0.1
PERCENTILES = (50, 90, 99, 99.9, 99.99)
AGREEMENT = 0.10


def nearest_rank(sorted_values, p: float) -> float:
    """The p-th percentile, nearest rank (like HdrHistogram's value at percentile)."""
    n = len(sorted_values)
    return sorted_values[max(0, math.ceil(p / 100 * n) - 1)]


def summarize_oha(step_dir: Path, meta: dict) -> dict:
    warmup, duration = meta["warmup_s"], meta["duration_s"]
    lat, ttfb = array("d"), array("d")
    completions = array("d")
    slow: list[tuple[float, float]] = []  # (release time, latency ms) of requests over SLOW_MS
    with gzip.open(step_dir / meta["csv"], "rt") as f:
        next(f)
        for line in f:
            fields = line.split(",")
            start, delay, duration_s = float(fields[0]), float(fields[3]), float(fields[4])
            completions.append(start + delay)
            if not warmup <= start < duration:
                continue
            ms = duration_s * 1000
            lat.append(ms)
            ttfb.append(delay * 1000)
            if ms > SLOW_MS:
                slow.append((start - (duration_s - delay), ms))
    lat_sorted, ttfb_sorted = sorted(lat), sorted(ttfb)
    del lat, ttfb
    completions = sorted(completions)
    episodes = []
    for release, ms in sorted(slow):
        slot = math.floor(release / SLOT_S)
        if episodes and slot <= episodes[-1]["last_slot"] + 1:
            episode = episodes[-1]
            episode["last_slot"] = slot
            episode["requests"] += 1
            episode["max_ms"] = max(episode["max_ms"], ms)
        else:
            episodes.append({"first_slot": slot, "last_slot": slot, "start_s": release, "requests": 1, "max_ms": ms})
    for episode in episodes:
        index = bisect.bisect_left(completions, episode["start_s"])
        power = round(math.log2(index)) if index > 0 else 0
        episode.update(
            start_s=round(episode["start_s"], 3),
            end_s=round((episode.pop("last_slot") + 1) * SLOT_S, 1),
            max_ms=round(episode["max_ms"], 2),
            result_index=index,
            nearest_power_of_two=power,
            offset_from_it=index - 2**power,
        )
        del episode["first_slot"]
    return {
        "rows_window": len(lat_sorted),
        "latency_ms": {f"p{p:g}": round(nearest_rank(lat_sorted, p), 4) for p in PERCENTILES}
        | {"max": round(lat_sorted[-1], 4)},
        "ttfb_ms": {f"p{p:g}": round(nearest_rank(ttfb_sorted, p), 4) for p in PERCENTILES}
        | {"max": round(ttfb_sorted[-1], 4)},
        "over_10ms": len(slow),
        "episodes": episodes,
    }


def wrk2_over(distribution: dict, threshold_ms: float) -> tuple[int, int]:
    """Bounds on the count over ``threshold_ms`` from wrk2's percentile spectrum."""
    total = distribution["count"]
    below = [row[2] for row in distribution["spectrum"] if row[0] <= threshold_ms]
    above = [row[2] for row in distribution["spectrum"] if row[0] > threshold_ms]
    upper = total - (below[-1] if below else 0)
    lower = total - above[0] if above else 0
    return max(0, lower), upper


def summarize_wrk2(meta: dict) -> dict:
    wrk2 = meta["wrk2"]
    latency = dict(wrk2["latency_ms"])
    return {
        "rows_window": meta["requests"]["measured"],
        "latency_ms": latency,
        "uncorrected_ms": wrk2["uncorrected_latency_ms"],
        "over_10ms_bounds": wrk2_over(wrk2["latency"], SLOW_MS),
        "socket_errors": meta["requests"]["socket_errors"],
        "non_2xx_or_3xx": meta["requests"]["non_2xx_or_3xx"],
    }


def step_summary(step_dir: Path, keep_csv: bool) -> dict | None:
    meta = json.loads((step_dir / "step.json").read_text())
    if meta.get("status") != "completed":
        return None
    cached = step_dir / "compare.json"
    if cached.exists():
        data = json.loads(cached.read_text())
    elif meta["client_tool"] == "oha":
        data = summarize_oha(step_dir, meta)
        cached.write_text(json.dumps(data, indent=1) + "\n")
        if not keep_csv:
            (step_dir / meta["csv"]).unlink()
    else:
        data = summarize_wrk2(meta)
        cached.write_text(json.dumps(data, indent=1) + "\n")
    busy = meta["cpu"]["host_cpu_busy_percent"] or {}
    return {
        "step": f"{step_dir.parent.parent.name}/{step_dir.name}",
        "client": meta["client_name"],
        "rate": meta["target_rate"],
        "repetition": meta["repetition"],
        "valid": meta["valid"],
        "invalid": meta["invalid_reasons"],
        "client_cpu": meta["cpu"]["client_percent"],
        "backend_cpu": meta["cpu"]["backend_percent"],
        "achieved": meta["requests"]["achieved_rate"],
        "busy": busy,
        "loadavg": meta.get("loadavg_end"),
        **data,
    }


def agreement(oha: float, wrk2: float) -> str:
    diff = (oha - wrk2) / wrk2
    return f"{diff:+.0%} {'agree' if abs(diff) <= AGREEMENT else 'DISAGREE'}"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep-csv", action="store_true")
    parser.add_argument("runs", nargs="+", type=Path)
    args = parser.parse_args(argv)
    rows = []
    for run_dir in args.runs:
        for step_dir in sorted((run_dir / "steps").iterdir()):
            summary = step_summary(step_dir, args.keep_csv)
            if summary is not None:
                rows.append(summary)
                print(f"summarised {summary['step']}", file=sys.stderr, flush=True)
    by_rate: dict[int, list[dict]] = {}
    for row in rows:
        by_rate.setdefault(row["rate"], []).append(row)
    for rate in sorted(by_rate):
        print(f"\n## {rate:,} req/s\n")
        print("| client | rep | valid | achieved | client CPU | p50 | p90 | p99 | p99.9 | max | over 10 ms |"
              " TTFB or uncorrected p50 / p99 | step |")
        print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        for row in sorted(by_rate[rate], key=lambda r: (r["client"], r["repetition"], r["step"])):
            lat = row["latency_ms"]
            second = row.get("ttfb_ms") or row.get("uncorrected_ms") or {}
            over = row.get("over_10ms", row.get("over_10ms_bounds"))
            print(f"| {row['client']} | {row['repetition']} | {'yes' if row['valid'] else 'NO ' + ','.join(row['invalid'])}"
                  f" | {row['achieved']:.0f} | {row['client_cpu']} | {lat['p50']:.3f} | {lat['p90']:.3f}"
                  f" | {lat['p99']:.3f} | {lat['p99.9']:.2f} | {lat['max']:.1f} | {over}"
                  f" | {second.get('p50', float('nan')):.3f} / {second.get('p99', float('nan')):.3f} | {row['step']} |")
        clients = sorted({r["client"] for r in by_rate[rate]})
        medians = {}
        for client in clients:
            reps = [r for r in by_rate[rate] if r["client"] == client]
            medians[client] = {k: statistics.median(r["latency_ms"][k] for r in reps) for k in ("p50", "p99", "p99.9", "max")}
            if len(reps) > 1:
                spread = {k: (min(r["latency_ms"][k] for r in reps), max(r["latency_ms"][k] for r in reps))
                          for k in ("p50", "p99", "p99.9", "max")}
                print(f"\n{client}, {len(reps)} repetitions: median p50 {medians[client]['p50']:.3f}"
                      f" ({spread['p50'][0]:.3f}-{spread['p50'][1]:.3f}), p99 {medians[client]['p99']:.3f}"
                      f" ({spread['p99'][0]:.3f}-{spread['p99'][1]:.3f}), p99.9 {medians[client]['p99.9']:.2f}"
                      f" ({spread['p99.9'][0]:.2f}-{spread['p99.9'][1]:.2f}), max {medians[client]['max']:.1f}"
                      f" ({spread['max'][0]:.1f}-{spread['max'][1]:.1f})")
        if "wrk2" in medians:
            for client in (c for c in clients if c != "wrk2"):
                print(f"\n{client} vs wrk2 (medians): p50 {agreement(medians[client]['p50'], medians['wrk2']['p50'])},"
                      f" p99 {agreement(medians[client]['p99'], medians['wrk2']['p99'])}")
        for row in by_rate[rate]:
            if row.get("episodes"):
                print(f"\nstall episodes, {row['step']} (release time s, slow requests, max ms, result index,"
                      " offset from the nearest 2^k):")
                for e in row["episodes"]:
                    print(f"  {e['start_s']:.2f}-{e['end_s']:.1f} s: {e['requests']} over 10 ms, max {e['max_ms']} ms,"
                          f" index {e['result_index']:,} (2^{e['nearest_power_of_two']} {e['offset_from_it']:+,})")
        print("\nbusy % of the client CPUs 4-6 and their siblings 12-14, backend 2-3 and siblings 10-11, load average:")
        for row in sorted(by_rate[rate], key=lambda r: r["step"]):
            busy = row["busy"]
            pick = lambda cpus: "/".join(str(busy.get(str(c))) for c in cpus)  # noqa: E731
            print(f"  {row['step']}: client {pick((4, 5, 6))} (cgroup {row['client_cpu']}), siblings"
                  f" {pick((12, 13, 14))}; backend {pick((2, 3))}, siblings {pick((10, 11))}; load {row['loadavg']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
