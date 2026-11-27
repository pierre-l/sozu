#!/usr/bin/env python3
"""Analysis of run.py's result directories (PLAN.md §4, §6, milestone 7).

    python3 -I analyze.py results/<run-id> [results/<run-id> ...] [--out DIR]

For every step of a run it streams oha's csv (``oha.csv.gz``), keeps the rows
whose ``request-start`` is in the measured window ``[warmup_s, duration_s)``
(the warm-up's rows and the requests sent after the deadline are dropped,
as run.py counts them), and computes from the full distribution of
``request-duration``: the count, p50, p90, p99, p99.9, p99.99, max and
mean; p50 and p99 of ``Response-delay`` (TTFB); and p50 and p99 of
``request-duration − Response-delay``, oha's wait before the send plus the
body's transfer (PLAN.md §2). Status codes, body sizes, shortfall, rates,
CPU and validity are taken from step.json, as run.py recorded them: the
proxy's CPU is the sum over its processes (Sōzu's workers), and
``proxy_cpu_percent_max`` the busiest one's.

Percentiles are **nearest rank**: the p-th percentile of n sorted values is
the ``ceil(p/100 × n)``-th smallest (1-based), an observed value, exact,
computed from every row (HdrHistogram's "value at percentile"). A
percentile above p99 is reported only when at least 100 measured requests
lie above it, ``n × (1 − p/100) ≥ 100``: p99.9 needs 100,000 (PLAN.md §6),
p99.99 1,000,000; otherwise it is left empty and the reason is in
``withheld``.

Steps are then aggregated per (proxy, path, keep-alive, connections,
target rate, client): median, min and max over the valid repetitions,
spread = (max − min) / median, with a warning when a percentile's spread is
over 10% (PLAN.md §6). Invalid and unanalysable steps are excluded, with
their reasons in the aggregate's ``excluded``. A proxy's aggregate also
carries its percentiles minus the baseline's at the same settings.

Outputs, in the run directory or ``--out`` (``--out DIR/<run-id>`` when
several runs are given):

- ``steps.csv``: one row per step, ``STEP_COLUMNS``;
- ``summary.csv``: one row per aggregate, ``SUMMARY_COLUMNS``;
- ``spectrum.csv``: the percentile spectrum of each aggregate, long format;
- ``analysis.json``: the run's flags (usable for measurement or not, and
  why), the steps not analysed and why, and the definitions above;
- ``charts/*.svg``: latency against rate per proxy, and the percentile
  spectrum per rate (``chart_specs``), standalone SVG.

Steps without a csv but with a ``compare.json`` (milestone 4's runs, whose
csv ``compare.py`` deleted) use that file's percentiles, which are nearest
rank over the same window, though up to one rank higher at p99.9 and above
(compare.py's float ``ceil(p/100 × n)``, e.g. rank 5,994,001 of 6,000,000
for p99.9); they have no mean and no client wait. Steps of
another client than oha (wrk2, in milestone 4's runs) are listed and
skipped. A directory without run.json that holds run directories is
expanded to them.

Standard library only; run it with ``python3 -I``. Peak memory is about
70 bytes per measured row (three arrays of doubles, plus one sorted list at
a time): about 850 MB for 12 million rows (200,000 req/s for 60 s).
"""

from __future__ import annotations

import argparse
import bisect
import csv
import dataclasses
import gzip
import html
import json
import math
import statistics
import sys
import zlib
from array import array
from fractions import Fraction
from pathlib import Path
from typing import Callable, Iterable, Iterator, Sequence

# run.py is imported for the constants both must agree on (oha's csv header,
# the proxies and paths, in their order). `python3 -I` leaves the script's
# directory off sys.path; it is this file's own, never the results'.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import run  # noqa: E402

ANALYZER_VERSION = 1

# Latency percentiles of steps.csv and summary.csv, and the spectrum.
PERCENTILES = ("50", "90", "99", "99.9", "99.99")
SPECTRUM = ("50", "75", "90", "95", "99", "99.5", "99.9", "99.95", "99.99", "99.995", "99.999")
# A percentile above p99 needs this many measured requests above it.
TAIL_SAMPLES_ABOVE = 100
TAIL_RULE_ABOVE = Fraction(99)
SPREAD_LIMIT_PCT = 10.0  # PLAN.md §6
SPREAD_DECIMALS = 1  # summary.csv rounds spreads to 0.1 point, after the comparison
# The percentile whose spread decides the §6 warning.
SPREAD_RULE_METRIC = "p99_ms"
MS_DECIMALS = 4  # 0.1 µs; oha writes nanoseconds

LATENCY_METRICS = tuple(f"p{p}_ms" for p in PERCENTILES) + ("max_ms", "mean_ms")
OTHER_METRICS = ("ttfb_p50_ms", "ttfb_p99_ms", "client_wait_p50_ms", "client_wait_p99_ms")
METRICS = LATENCY_METRICS + OTHER_METRICS
SPREAD_CHECKED = tuple(f"p{p}_ms" for p in PERCENTILES)

STEP_COLUMNS = (
    "run_id", "step", "index", "proxy", "path", "keepalive", "connections", "target_rate", "client",
    "repetition", "mode", "usable_for_measurement", "status", "valid", "excluded", "source",
    "duration_s", "warmup_s", "scheduled", "rows_window", "shortfall", "achieved_rate",
    "wrong_status", "wrong_size", "status_counts",
    "client_cpu_percent", "backend_cpu_percent", "proxy_cpu_percent", "proxy_cpu_percent_max", "proxy_rss_max_kib",
    "count", *METRICS, "withheld", "proxy_version", "proxy_configs", "note",
)  # fmt: skip

KEY_COLUMNS = ("proxy", "path", "keepalive", "connections", "target_rate", "client")
CONTEXT_MEDIANS = (
    "count", "achieved_rate", "shortfall", "client_cpu_percent", "backend_cpu_percent", "proxy_cpu_percent",
    "proxy_cpu_percent_max",
)
SUMMARY_COLUMNS = (
    "run_id", "usable_for_measurement", *KEY_COLUMNS, "steps", "valid_steps", "excluded", "source",
    *(f"{name}_median" for name in CONTEXT_MEDIANS), "proxy_rss_max_kib_max",
    *(f"{metric}_{stat}" for metric in METRICS for stat in ("median", "min", "max", "spread_pct")),
    "spread_warning", "spread_over_limit", "withheld",
    *(f"p{p}_ms_minus_baseline" for p in PERCENTILES),
    "proxy_version", "proxy_configs", "note",
)  # fmt: skip
SPECTRUM_COLUMNS = (
    "run_id", "usable_for_measurement", *KEY_COLUMNS, "percentile", "valid_steps",
    "latency_ms_median", "latency_ms_min", "latency_ms_max",
)  # fmt: skip


class AnalysisError(Exception):
    """A run or step that cannot be analysed; the message says why."""


# --------------------------------------------------------------------------
# Percentiles


def min_samples(p: str) -> int:
    """Measured requests a percentile needs: none up to p99, else 100 above it.

    ``n × (1 − p/100) ≥ 100``, so p99.9 needs 100,000 (PLAN.md §6) and
    p99.99 1,000,000. Exact (``Fraction``): no float rounding at the edge.
    """
    fraction = Fraction(p)
    if fraction <= TAIL_RULE_ABOVE:
        return 0
    return math.ceil(TAIL_SAMPLES_ABOVE / (1 - fraction / 100))


def nearest_rank(sorted_values: Sequence[float], p: str) -> float:
    """The p-th percentile, nearest rank: the ceil(p/100 × n)-th smallest value."""
    n = len(sorted_values)
    if n == 0:
        raise ValueError("no values")
    rank = math.ceil(Fraction(p) * n / 100)
    return sorted_values[min(n, max(1, rank)) - 1]


def withheld_reason(p: str, count: int) -> str:
    return f"p{p} needs {min_samples(p)} measured requests, has {count}"


def to_ms(seconds: float) -> float:
    return round(seconds * 1000, MS_DECIMALS)


# --------------------------------------------------------------------------
# oha's csv


@dataclasses.dataclass
class Window:
    """The measured rows of one oha csv, in seconds, in csv order."""

    latency: array = dataclasses.field(default_factory=lambda: array("d"))  # request-duration
    ttfb: array = dataclasses.field(default_factory=lambda: array("d"))  # Response-delay
    wait: array = dataclasses.field(default_factory=lambda: array("d"))  # request-duration − Response-delay
    rows: int = 0
    rows_warmup: int = 0
    rows_after: int = 0
    # Measured rows with a Response-delay of 0: oha stamps it at the first
    # body byte, so a response without a body (/0b) has none. They are left
    # out of ttfb and wait.
    no_first_byte: int = 0


def read_window(lines: Iterable[bytes], warmup_s: float, duration_s: float) -> Window:
    """Keeps the rows whose request-start is in [warmup_s, duration_s), streaming.

    ``lines`` are the csv's lines, the header first (a binary file object
    will do). The header must be run.py's ``OHA_CSV_HEADER``.
    """
    window = Window()
    it = iter(lines)
    header = next(it, None)
    if header is None:
        raise AnalysisError("oha csv is empty: no header")
    if header.rstrip(b"\r\n").decode(errors="replace") != run.OHA_CSV_HEADER:
        raise AnalysisError(f"oha csv header is {header[:200]!r}, expected {run.OHA_CSV_HEADER!r}")
    latency, ttfb, wait = window.latency.append, window.ttfb.append, window.wait.append
    rows = warm = after = no_first_byte = 0
    line = b""
    try:
        for line in it:
            fields = line.split(b",")
            if len(fields) != 7:
                if not line.strip():
                    continue
                raise AnalysisError(f"oha csv row {rows + 1} has {len(fields)} fields: {line[:200]!r}")
            rows += 1
            start = float(fields[0])
            if start < warmup_s:
                warm += 1
            elif start < duration_s:
                delay, total = float(fields[3]), float(fields[4])
                latency(total)
                if delay > 0:
                    ttfb(delay)
                    wait(total - delay)
                else:
                    no_first_byte += 1
            else:
                after += 1
    except ValueError:
        raise AnalysisError(f"oha csv row {rows}: not numeric: {line[:200]!r}") from None
    window.rows, window.rows_warmup, window.rows_after = rows, warm, after
    window.no_first_byte = no_first_byte
    return window


def distribution(window: Window) -> dict[str, object]:
    """The step's latency metrics, in ms, from every measured row."""
    count = len(window.latency)
    metrics: dict[str, object] = {"count": count, "withheld": []}
    if count == 0:
        metrics["withheld"].append("no row in the measured window")  # type: ignore[union-attr]
        return metrics
    values = sorted(window.latency)
    for p in PERCENTILES:
        if count >= min_samples(p):
            metrics[f"p{p}_ms"] = to_ms(nearest_rank(values, p))
        else:
            metrics["withheld"].append(withheld_reason(p, count))  # type: ignore[union-attr]
    metrics["max_ms"] = to_ms(values[-1])
    metrics["mean_ms"] = to_ms(math.fsum(window.latency) / count)
    metrics["spectrum"] = {p: to_ms(nearest_rank(values, p)) for p in SPECTRUM if count >= min_samples(p)}
    del values
    if window.no_first_byte:
        metrics["withheld"].append(  # type: ignore[union-attr]
            f"ttfb and client_wait over the {len(window.ttfb)} rows with a Response-delay:"
            f" {window.no_first_byte} have none (oha stamps it at the first body byte)"
        )
    for name, data in (("ttfb", window.ttfb), ("client_wait", window.wait)):
        if not data:
            continue
        values = sorted(data)
        metrics[f"{name}_p50_ms"] = to_ms(nearest_rank(values, "50"))
        metrics[f"{name}_p99_ms"] = to_ms(nearest_rank(values, "99"))
        del values
    return metrics


def from_compare_json(data: dict[str, object]) -> dict[str, object]:
    """The same metrics from compare.py's ``compare.json`` (same window, ms).

    compare.py's nearest rank is a float ``ceil(p/100 × n)``, which can land
    one rank above the exact one: at p99.9 for 1.5M, 3M, 6M, 9M or 10.5M
    rows. The values differ negligibly at those counts, but a ``compare.json``
    row is not quite the exact rank analysis.json's ``definitions`` state.

    It has no mean and no client wait; the tail rule is applied to its
    p99.9 and p99.99 like to the csv's.
    """
    count = int(data["rows_window"])  # type: ignore[arg-type]
    latency: dict[str, float] = data["latency_ms"]  # type: ignore[assignment]
    ttfb: dict[str, float] = data.get("ttfb_ms") or {}  # type: ignore[assignment]
    metrics: dict[str, object] = {"count": count, "withheld": [], "spectrum": {}}
    for p in PERCENTILES:
        value = latency.get(f"p{p}")
        if value is None:
            continue
        if count >= min_samples(p):
            metrics[f"p{p}_ms"] = value
            metrics["spectrum"][p] = value  # type: ignore[index]
        else:
            metrics["withheld"].append(withheld_reason(p, count))  # type: ignore[union-attr]
    metrics["max_ms"] = latency.get("max")
    metrics["ttfb_p50_ms"] = ttfb.get("p50")
    metrics["ttfb_p99_ms"] = ttfb.get("p99")
    return metrics


def open_lines(path: Path) -> Iterator[bytes]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rb") as f:  # type: ignore[operator]
        yield from f


# --------------------------------------------------------------------------
# Identity records (run.json's `proxies`, step.json's `proxy_identity`)


def listed(record: dict[str, object], plural: str, singular: str) -> list[dict[str, object]]:
    """``record[plural]`` (milestone 6 on), or ``[record[singular]]`` (milestone 5), or []."""
    many = record.get(plural)
    if isinstance(many, list):
        return [item for item in many if isinstance(item, dict)]
    one = record.get(singular)
    return [one] if isinstance(one, dict) else []


def proxy_version(record: dict[str, object] | None) -> str:
    """What ran: Sōzu's ``--version`` and binary hash, or the image reference."""
    if not record:
        return ""
    binary, image = record.get("binary"), record.get("image")
    if isinstance(binary, dict):
        sha = str(binary.get("sha256") or "")[:12]
        return f"{binary.get('version') or binary.get('path')} (sha256 {sha})"
    if isinstance(image, dict):
        return str(image.get("reference") or image.get("run") or image.get("id") or "")
    return ""


def step_configs(identity: dict[str, object] | None) -> str:
    """The config templates a step's proxy ran from, ``path@sha256[:12]``."""
    if not identity:
        return ""
    configs = listed(identity, "configs", "config")
    return " ".join(f"{c.get('template')}@{str(c.get('template_sha256') or '')[:12]}" for c in configs)


def run_proxies(run_meta: dict[str, object]) -> dict[str, dict[str, object]]:
    """run.json's proxies with their templates as one list, whichever key holds them."""
    proxies = run_meta.get("proxies")
    if not isinstance(proxies, dict):
        return {}
    return {
        name: {
            "kind": record.get("kind"),
            "version": proxy_version(record),
            "config_templates": listed(record, "config_templates", "config_template"),
        }
        for name, record in proxies.items()
        if isinstance(record, dict)
    }


# --------------------------------------------------------------------------
# Runs and steps


@dataclasses.dataclass
class RunInfo:
    path: Path
    run_id: str
    meta: dict[str, object]
    usable: bool
    not_usable_reasons: list[str]
    notes: list[str]


def governor_problems(environment: dict[str, object]) -> list[str]:
    governor = environment.get("governor")
    if not isinstance(governor, dict):
        return ["CPU governor not recorded"]
    bad = {value: cpus for value, cpus in governor.items() if value != run.GOVERNOR_REQUIRED}
    return [f"CPU governor not {run.GOVERNOR_REQUIRED!r} everywhere: " + "; ".join(
        f"{value} on {cpus}" for value, cpus in bad.items())] if bad else []  # fmt: skip


def load_run(path: Path) -> RunInfo:
    """run.json, with whether the run is usable for measurement and why not.

    Runs before milestone 5 do not record it: it is then inferred from the
    governor, as run.py would have decided it, and said so in the notes.
    """
    try:
        meta = json.loads((path / "run.json").read_text())
    except (OSError, ValueError) as err:
        raise AnalysisError(f"{path}: cannot read run.json: {err}") from None
    if not isinstance(meta, dict):
        raise AnalysisError(f"{path}: run.json is a {type(meta).__name__}, not an object")
    notes: list[str] = []
    environment = meta.get("environment") or {}
    if "usable_for_measurement" in meta:
        usable = bool(meta["usable_for_measurement"])
        reasons = [str(reason) for reason in meta.get("not_usable_reasons") or []]
    else:
        reasons = governor_problems(environment)
        usable = not reasons
        notes.append("run.json predates usable_for_measurement (milestone 5): inferred from the CPU governor")
    status = meta.get("status")
    if status != "completed":
        notes.append(f"run status {status!r}" + (f": {meta['error']}" if meta.get("error") else ""))
    return RunInfo(path, str(meta.get("run_id") or path.name), meta, usable, reasons, notes)


def step_client(meta: dict[str, object], run_meta: dict[str, object]) -> tuple[str, str]:
    """(client name, tool); run.json's single ``client`` before milestone 4."""
    if "client_name" in meta:
        return str(meta["client_name"]), str(meta.get("client_tool") or meta["client_name"])
    client = run_meta.get("client")
    tool = str(client.get("tool") or "oha") if isinstance(client, dict) else "oha"
    return tool, tool


def step_measurements(step_dir: Path, meta: dict[str, object]) -> tuple[str, dict[str, object]]:
    """(source, metrics) from the step's csv, or else its compare.json."""
    csv_path = step_dir / str(meta.get("csv") or "oha.csv.gz")
    cached = step_dir / "compare.json"
    if csv_path.exists():
        warmup_s, duration_s = float(meta["warmup_s"]), float(meta["duration_s"])  # type: ignore[arg-type]
        source, metrics = "csv", distribution(read_window(open_lines(csv_path), warmup_s, duration_s))
    elif cached.exists():
        source, metrics = "compare.json", from_compare_json(json.loads(cached.read_text()))
    else:
        raise AnalysisError(f"no {csv_path.name} and no compare.json")
    # The same window as run.py's, or the analysis is of other rows.
    recorded = (meta.get("requests") or {}).get("rows_window")  # type: ignore[union-attr]
    if recorded is not None and recorded != metrics["count"]:
        raise AnalysisError(f"{metrics['count']} rows in the window ({source}), step.json says {recorded}")
    return source, metrics


# What reading a step's csv or compare.json raises on damaged input: a
# truncated gzip (EOFError), a bad header (BadGzipFile), a damaged deflate
# stream (zlib.error), JSON of the wrong shape (TypeError, AttributeError,
# KeyError). The step is then excluded, not the run.
STEP_INPUT_ERRORS = (
    AnalysisError, OSError, EOFError, gzip.BadGzipFile, zlib.error, ValueError, KeyError, TypeError, AttributeError,
)


def counts(mapping: object) -> str:
    return " ".join(f"{k}:{v}" for k, v in mapping.items()) if isinstance(mapping, dict) else ""


def analyse_step(step_dir: Path, info: RunInfo) -> dict[str, object]:
    """One steps.csv row (plus ``spectrum``, used for the aggregates)."""
    meta = json.loads((step_dir / "step.json").read_text())
    if not isinstance(meta, dict):
        raise AnalysisError(f"step.json is a {type(meta).__name__}, not an object")
    client, tool = step_client(meta, info.meta)
    requests = meta.get("requests") or {}
    cpu = meta.get("cpu") or {}
    correctness = ((meta.get("checks") or {}).get("correctness") or {}).get("value") or {}
    identity = meta.get("proxy_identity")
    row: dict[str, object] = {
        "run_id": info.run_id,
        "step": step_dir.name,
        "index": meta.get("index"),
        "proxy": meta.get("proxy"),
        "path": meta.get("path"),
        "keepalive": meta.get("keepalive"),
        "connections": meta.get("connections"),
        "target_rate": meta.get("target_rate"),
        "client": client,
        "repetition": meta.get("repetition"),
        "mode": meta.get("mode", "measurement"),
        "usable_for_measurement": meta.get("usable_for_measurement", info.usable) and info.usable,
        "status": meta.get("status"),
        "valid": meta.get("valid"),
        "duration_s": meta.get("duration_s"),
        "warmup_s": meta.get("warmup_s"),
        "scheduled": requests.get("scheduled"),
        "rows_window": requests.get("rows_window"),
        "shortfall": requests.get("shortfall"),
        "achieved_rate": round(requests["achieved_rate"], 1) if "achieved_rate" in requests else None,
        "wrong_status": correctness.get("wrong_status"),
        "wrong_size": correctness.get("wrong_size"),
        "status_counts": counts(requests.get("status_all", requests.get("status"))),
        "client_cpu_percent": cpu.get("client_percent"),
        "backend_cpu_percent": cpu.get("backend_percent"),
        "proxy_cpu_percent": cpu.get("proxy_percent"),
        # Before multi-worker runs, the one process sampled was the busiest.
        "proxy_cpu_percent_max": cpu.get("proxy_percent_max", cpu.get("proxy_percent")),
        "proxy_rss_max_kib": cpu.get("proxy_rss_max_kib"),
        "proxy_version": proxy_version(identity),
        "proxy_configs": step_configs(identity),
    }
    excluded: list[str] = []
    notes: list[str] = []
    if tool != "oha":
        row["excluded"] = f"not analysed: {tool} step (only oha's csv is analysed; wrk2 was dropped, CLIENT.md)"
        row["skipped"] = True
        return row
    if meta.get("status") != "completed":
        excluded.append(f"step {meta.get('status')}" + (f": {meta['error']}" if meta.get("error") else ""))
    elif "valid" not in meta:
        excluded.append("unchecked: step.json predates run.py's validity checks (milestone 3)")
    elif not meta["valid"]:
        excluded.append("invalid: " + ",".join(str(reason) for reason in meta.get("invalid_reasons") or []))
    if meta.get("traced"):
        excluded.append("traced: a diagnostic step, see trace.csv")
    if meta.get("status") == "completed":
        try:
            source, metrics = step_measurements(step_dir, meta)
        except STEP_INPUT_ERRORS as err:
            excluded.append(f"not analysed: {err}" if isinstance(err, AnalysisError) else f"not analysed: {err!r}")
        else:
            row["source"] = source
            row["spectrum"] = metrics.pop("spectrum", {})
            withheld: list[str] = metrics.pop("withheld")  # type: ignore[assignment]
            row.update(metrics)
            row["withheld"] = "; ".join(withheld)
            if source == "compare.json":
                notes.append("csv deleted by compare.py: percentiles from its compare.json, no mean or client wait")
    row["excluded"] = "; ".join(excluded)
    row["note"] = "; ".join(notes)
    return row


def step_dirs(run_dir: Path) -> list[Path]:
    steps = run_dir / "steps"
    if not steps.is_dir():
        return []
    return sorted(path for path in steps.iterdir() if (path / "step.json").is_file())


# --------------------------------------------------------------------------
# Aggregation


def spread_pct(values: Sequence[float]) -> Fraction | None:
    """(max − min) / median, in percent, exact and unrounded; None for fewer than two values or a zero median.

    It is computed on the values as written (their shortest decimal form),
    in fractions: in floats, 0.95, 1.0, 1.05 would spread 10.000000000000009%.
    The §6 warning compares this exact value with the limit; only the output
    is rounded (``SPREAD_DECIMALS``), so 10.04% warns though it shows 10.0.
    """
    if len(values) < 2:
        return None
    exact = [Fraction(str(value)) for value in values]
    median = statistics.median(exact)
    if median == 0:
        return None
    return (max(exact) - min(exact)) / median * 100


def rank(value: str, order: Sequence[str]) -> tuple[int, str]:
    """Sorts known names in run.py's order (proxies, paths, clients), unknown ones after, by name."""
    return (list(order).index(value) if value in order else len(order), value)


def order_key(row: dict[str, object]) -> tuple:
    return (
        rank(str(row["proxy"]), tuple(run.PROXIES)), rank(str(row["path"]), run.BACKEND_PATHS),
        not row["keepalive"], row["connections"] or 0, row["target_rate"] or 0,
        rank(str(row["client"]), tuple(run.CLIENTS)),
    )  # fmt: skip


def group_key(row: dict[str, object]) -> tuple:
    return tuple(row[column] for column in KEY_COLUMNS)


def describe_exclusion(row: dict[str, object]) -> str:
    return f"r{row.get('repetition')} {row['step']}: {row['excluded']}"


def aggregate(steps: Sequence[dict[str, object]]) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """summary.csv and spectrum.csv rows from steps.csv rows (skipped steps left out)."""
    groups: dict[tuple, list[dict[str, object]]] = {}
    for row in sorted((r for r in steps if not r.get("skipped")), key=order_key):
        groups.setdefault(group_key(row), []).append(row)
    summary, spectrum = [], []
    for key, rows in groups.items():
        valid = [row for row in rows if not row["excluded"]]
        out: dict[str, object] = dict(zip(KEY_COLUMNS, key))
        out["run_id"] = rows[0]["run_id"]
        out["usable_for_measurement"] = all(row["usable_for_measurement"] for row in rows)
        out["steps"] = len(rows)
        out["valid_steps"] = len(valid)
        out["excluded"] = "; ".join(describe_exclusion(row) for row in rows if row["excluded"])
        out["source"] = "+".join(sorted({str(row["source"]) for row in valid}))
        notes = []
        for name in CONTEXT_MEDIANS:
            values = [row[name] for row in valid if row.get(name) is not None]
            out[f"{name}_median"] = statistics.median(values) if values else None
        rss = [row["proxy_rss_max_kib"] for row in valid if row.get("proxy_rss_max_kib") is not None]
        out["proxy_rss_max_kib_max"] = max(rss) if rss else None
        over = []
        spread_over: set[str] = set()  # metrics over the limit, for the charts' hollow markers
        out["spread_warning"] = None
        for metric in METRICS:
            values = [row.get(metric) for row in valid]
            if not values or any(value is None for value in values):
                continue  # a metric is aggregated only when every valid repetition has it
            out[f"{metric}_median"] = round(statistics.median(values), MS_DECIMALS)  # type: ignore[arg-type]
            out[f"{metric}_min"] = min(values)  # type: ignore[type-var]
            out[f"{metric}_max"] = max(values)  # type: ignore[type-var]
            spread = spread_pct(values)  # type: ignore[arg-type]
            out[f"{metric}_spread_pct"] = None if spread is None else float(round(spread, SPREAD_DECIMALS))
            if spread is not None and spread > SPREAD_LIMIT_PCT:
                spread_over.add(metric)  # unrounded: rounding must not hide a spread just over the limit
                if metric in SPREAD_CHECKED:
                    over.append(f"{metric.removesuffix('_ms')} {float(round(spread, SPREAD_DECIMALS))}%")
            if metric == SPREAD_RULE_METRIC:
                out["spread_warning"] = None if spread is None else metric in spread_over
        out["spread_over_limit"] = "; ".join(over)
        out["spread_over"] = spread_over
        out["withheld"] = "; ".join(sorted({str(row["withheld"]) for row in valid if row.get("withheld")}))
        if len(valid) == 1:
            notes.append("one valid repetition: no spread")
        identities = sorted({(str(row["proxy_version"]), str(row["proxy_configs"])) for row in valid})
        out["proxy_version"] = " | ".join(sorted({version for version, _ in identities}))
        out["proxy_configs"] = " | ".join(sorted({configs for _, configs in identities}))
        if len(identities) > 1:
            notes.append("the proxy's binary, image or config templates differ between repetitions")
        if any(row.get("note") for row in valid):
            notes.extend(sorted({str(row["note"]) for row in valid if row.get("note")}))
        out["note"] = "; ".join(notes)
        summary.append(out)
        for p in SPECTRUM:
            values = [row.get("spectrum", {}).get(p) for row in valid]  # type: ignore[union-attr]
            if not values or any(value is None for value in values):
                continue
            spectrum.append({
                "run_id": out["run_id"], "usable_for_measurement": out["usable_for_measurement"],
                **dict(zip(KEY_COLUMNS, key)), "percentile": p, "valid_steps": len(valid),
                "latency_ms_median": round(statistics.median(values), MS_DECIMALS),  # type: ignore[arg-type]
                "latency_ms_min": min(values), "latency_ms_max": max(values),  # type: ignore[type-var]
            })  # fmt: skip
    add_baseline_deltas(summary)
    return summary, spectrum


def add_baseline_deltas(summary: list[dict[str, object]]) -> None:
    """Each proxy's median percentiles minus the baseline's at the same settings."""
    baselines = {group_key(row)[1:]: row for row in summary if row["proxy"] == run.DEFAULT_PROXY}
    for row in summary:
        base = baselines.get(group_key(row)[1:])
        if row["proxy"] == run.DEFAULT_PROXY or base is None:
            continue
        for p in PERCENTILES:
            mine, theirs = row.get(f"p{p}_ms_median"), base.get(f"p{p}_ms_median")
            if mine is not None and theirs is not None:
                row[f"p{p}_ms_minus_baseline"] = round(mine - theirs, MS_DECIMALS)  # type: ignore[operator]


# --------------------------------------------------------------------------
# SVG charts: scales and ticks (tested), then the drawing


class LinearScale:
    def __init__(self, domain: tuple[float, float], out: tuple[float, float]):
        if domain[1] <= domain[0]:
            raise ValueError(f"empty domain {domain}")
        self.domain, self.out = domain, out

    def __call__(self, value: float) -> float:
        (d0, d1), (r0, r1) = self.domain, self.out
        return r0 + (value - d0) / (d1 - d0) * (r1 - r0)


class LogScale(LinearScale):
    def __init__(self, domain: tuple[float, float], out: tuple[float, float]):
        if domain[0] <= 0:
            raise ValueError(f"log scale needs a positive domain, got {domain}")
        super().__init__((math.log10(domain[0]), math.log10(domain[1])), out)

    def __call__(self, value: float) -> float:
        return super().__call__(math.log10(value))


def nice_step(span: float, target: int = 6) -> float:
    """A 1, 2, 2.5 or 5 × 10^k step giving about ``target`` intervals over ``span``."""
    raw = span / target
    magnitude = 10 ** math.floor(math.log10(raw))
    for multiple in (1, 2, 2.5, 5):
        if multiple * magnitude >= raw * (1 - 1e-9):
            return multiple * magnitude
    return 10 * magnitude


def linear_ticks(lo: float, hi: float, target: int = 6) -> tuple[tuple[float, float], list[float]]:
    """The domain widened to whole steps, and its ticks."""
    if hi <= lo:
        hi = lo + (abs(lo) or 1)
    step = nice_step(hi - lo, target)
    start, end = math.floor(lo / step + 1e-9), math.ceil(hi / step - 1e-9)
    ticks = [round(i * step, 10) for i in range(start, end + 1)]
    return (ticks[0], ticks[-1]), ticks


def _125(value: float, up: bool) -> float:
    """The 1-2-5 × 10^k value at or below (or above) ``value``."""
    exponent = math.floor(math.log10(value) + 1e-12)
    candidates = [m * 10.0**e for e in (exponent - 1, exponent, exponent + 1) for m in (1, 2, 5)]
    if up:
        return min(c for c in candidates if c >= value * (1 - 1e-9))
    return max(c for c in candidates if c <= value * (1 + 1e-9))


def log_ticks(lo: float, hi: float) -> tuple[tuple[float, float], list[float]]:
    """A log domain widened to 1-2-5 values, with ticks at 1-2-5 (or powers of ten past 3 decades)."""
    if lo <= 0:
        raise ValueError(f"log ticks need positive values, got {lo}")
    d0, d1 = _125(lo, up=False), _125(max(hi, lo), up=True)
    if d1 <= d0:
        d1 = _125(d0 * 1.5, up=True)
    multiples = (1, 2, 5) if math.log10(d1 / d0) <= 3 else (1,)
    ticks = []
    for exponent in range(math.floor(math.log10(d0)) - 1, math.ceil(math.log10(d1)) + 1):
        for m in multiples:
            value = float(f"{m}e{exponent}")
            if d0 * (1 - 1e-9) <= value <= d1 * (1 + 1e-9):
                ticks.append(value)
    return (d0, d1), ticks


def percentile_position(p: str | float) -> float:
    """Where a percentile sits on the spectrum's axis: log10(1 / (1 − p/100))."""
    return -math.log10(1 - float(Fraction(str(p))) / 100)


def format_number(value: float) -> str:
    """1000 → "1000", 0.25 → "0.25", 2.5e-05 → "0.000025": no exponent."""
    text = f"{value:.6f}".rstrip("0").rstrip(".")
    return text if text not in ("", "-0") else "0"


def format_rate(rate: float) -> str:
    """Requests per second, short: 100, 25k, 1.5k, 1M."""
    for factor, suffix in ((1_000_000, "M"), (1_000, "k")):
        if abs(rate) >= factor:
            return format_number(round(rate / factor, 3)) + suffix
    return format_number(rate)


@dataclasses.dataclass
class Point:
    x: float
    y: float
    lo: float | None = None
    hi: float | None = None
    hollow: bool = False
    tip: str = ""


@dataclasses.dataclass
class Series:
    label: str
    proxy: str
    dash: int
    points: list[Point]


# Fixed categorical colours, a light-scheme and a dark-scheme step each: the
# baseline in neutral ink (it is the reference, not a contender), then the
# proxies in run.py's order, so a proxy keeps its colour in every chart. Marker shapes repeat the identity for colour-blind readers.
COLORS = {
    "baseline": ("#52514e", "#c3c2b7"),
    "sozu": ("#2a78d6", "#3987e5"),
    "haproxy": ("#eb6834", "#d95926"),
    "nginx": ("#1baf7a", "#199e70"),
    "traefik": ("#eda100", "#c98500"),
    "other": ("#6250d6", "#9085e9"),
}
SHAPES = {"baseline": "circle", "sozu": "square", "haproxy": "triangle", "nginx": "diamond", "traefik": "down"}
DASHES = ("", "6 4", "2 3", "8 3 2 3")
WIDTH, HEIGHT = 880, 520
MARGIN = {"left": 76, "right": 220, "top": 100, "bottom": 64}
FONT = "system-ui, -apple-system, 'Segoe UI', sans-serif"


def color_key(proxy: str) -> str:
    return proxy if proxy in COLORS else "other"


def svg_style() -> str:
    def rules(dark: bool) -> str:
        surface, text, muted, grid, axis = (
            ("#1a1a19", "#f0efec", "#c3c2b7", "#383835", "#6b6a64") if dark
            else ("#fcfcfb", "#0b0b0b", "#52514e", "#e8e7e3", "#a3a29c")
        )  # fmt: skip
        out = [
            f".bg{{fill:{surface}}} .t{{fill:{text}}} .m{{fill:{muted}}} .grid{{stroke:{grid}}}",
            f".axis{{stroke:{axis}}} .mk{{stroke:{surface}}} .hollow{{fill:{surface}}}",
            f".flag{{fill:{'#e66767' if dark else '#d03b3b'}}}",
        ]
        for key, (light_color, dark_color) in COLORS.items():
            color = dark_color if dark else light_color
            out.append(f".c-{key}{{stroke:{color}}} .f-{key}{{fill:{color}}}")
        return "\n".join(out)

    return (
        "<style>\n"
        f"text{{font-family:{FONT}}} .ln{{fill:none;stroke-width:2}} .eb{{stroke-width:1.25}}\n"
        ".mk{stroke-width:1.5} .hollow{stroke-width:2} .grid{stroke-width:1} .axis{stroke-width:1}\n"
        f"{rules(False)}\n@media (prefers-color-scheme: dark) {{\n{rules(True)}\n}}\n</style>"
    )


def marker(shape: str, x: float, y: float, css: str, tip: str, r: float = 4.5) -> str:
    title = f"<title>{html.escape(tip)}</title>" if tip else ""
    if shape == "square":
        body = f'<rect x="{x - r:.1f}" y="{y - r:.1f}" width="{2 * r:.1f}" height="{2 * r:.1f}" class="{css}">'
        return body + title + "</rect>"
    if shape in ("triangle", "down", "diamond"):
        k = 1.25 * r
        if shape == "triangle":
            pts = [(x, y - k), (x + k, y + 0.8 * k), (x - k, y + 0.8 * k)]
        elif shape == "down":
            pts = [(x, y + k), (x + k, y - 0.8 * k), (x - k, y - 0.8 * k)]
        else:
            pts = [(x, y - k), (x + k, y), (x, y + k), (x - k, y)]
        coords = " ".join(f"{px:.1f},{py:.1f}" for px, py in pts)
        return f'<polygon points="{coords}" class="{css}">{title}</polygon>'
    return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r:.1f}" class="{css}">{title}</circle>'


def text(x: float, y: float, content: str, css: str = "t", size: int = 12, anchor: str = "start",
         weight: str = "normal", extra: str = "") -> str:  # fmt: skip
    return (f'<text x="{x:.1f}" y="{y:.1f}" class="{css}" font-size="{size}" text-anchor="{anchor}"'
            f' font-weight="{weight}"{extra}>{html.escape(content)}</text>')  # fmt: skip


def render_chart(
    *, title: str, subtitle: str, flag: str, x_label: str, y_label: str,
    x_scale: LinearScale, x_ticks: Sequence[tuple[float, str]],
    y_scale: LinearScale, y_ticks: Sequence[tuple[float, str]],
    series: Sequence[Series], notes: Sequence[str],
) -> str:  # fmt: skip
    """One chart as a standalone SVG document. Scales map data to pixels."""
    left, top = MARGIN["left"], MARGIN["top"]
    right, bottom = WIDTH - MARGIN["right"], HEIGHT - MARGIN["bottom"]
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" viewBox="0 0 {WIDTH} {HEIGHT}"'
        f' role="img" aria-label="{html.escape(title)}">',
        f"<title>{html.escape(title)}</title>",
        svg_style(),
        f'<rect class="bg" x="0" y="0" width="{WIDTH}" height="{HEIGHT}"/>',
        text(left, 26, title, size=16, weight="600"),
        text(left, 46, subtitle, css="m", size=12),
    ]
    for number, line in enumerate(wrap(flag, 110)[:2]):
        out.append(text(left, 66 + 16 * number, line, css="flag", size=12, weight="700"))
    for value, label in y_ticks:
        y = y_scale(value)
        out.append(f'<line class="grid" x1="{left}" x2="{right}" y1="{y:.1f}" y2="{y:.1f}"/>')
        out.append(text(left - 8, y + 4, label, css="m", size=11, anchor="end"))
    for value, label in x_ticks:
        x = x_scale(value)
        out.append(f'<line class="axis" x1="{x:.1f}" x2="{x:.1f}" y1="{bottom}" y2="{bottom + 5}"/>')
        out.append(text(x, bottom + 19, label, css="m", size=11, anchor="middle"))
    out.append(f'<line class="axis" x1="{left}" x2="{right}" y1="{bottom}" y2="{bottom}"/>')
    out.append(f'<line class="axis" x1="{left}" x2="{left}" y1="{top}" y2="{bottom}"/>')
    out.append(text((left + right) / 2, HEIGHT - 18, x_label, size=12, anchor="middle"))
    middle = (top + bottom) / 2
    out.append(text(18, middle, y_label, size=12, anchor="middle", extra=f' transform="rotate(-90 18 {middle:.1f})"'))
    legend_y = top + 4
    for s in series:
        key, shape = color_key(s.proxy), SHAPES.get(s.proxy, "circle")
        dash = f' stroke-dasharray="{DASHES[s.dash % len(DASHES)]}"' if s.dash % len(DASHES) else ""
        points = sorted(s.points, key=lambda p: p.x)
        if len(points) > 1:
            coords = " ".join(f"{x_scale(p.x):.1f},{y_scale(p.y):.1f}" for p in points)
            out.append(f'<polyline class="ln c-{key}"{dash} points="{coords}"/>')
        for p in points:
            x = x_scale(p.x)
            if p.lo is not None and p.hi is not None and p.hi > p.lo:
                y0, y1 = y_scale(p.lo), y_scale(p.hi)
                out.append(f'<path class="eb c-{key}" d="M{x:.1f} {y0:.1f}V{y1:.1f}M{x - 4:.1f} {y0:.1f}'
                           f'h8M{x - 4:.1f} {y1:.1f}h8"/>')  # fmt: skip
        for p in points:
            css = f"c-{key} hollow" if p.hollow else f"f-{key} mk"
            out.append(marker(shape, x_scale(p.x), y_scale(p.y), css, p.tip))
        lx = right + 20
        out.append(f'<line class="ln c-{key}"{dash} x1="{lx}" x2="{lx + 28}" y1="{legend_y}" y2="{legend_y}"/>')
        out.append(marker(shape, lx + 14, legend_y, f"f-{key} mk", ""))
        out.append(text(lx + 36, legend_y + 4, s.label, size=12))
        legend_y += 22
    legend_y += 8
    for note in notes:
        for line in wrap(note, 30):
            out.append(text(right + 20, legend_y, line, css="m", size=11))
            legend_y += 15
        legend_y += 6
    out.append("</svg>")
    return "\n".join(out) + "\n"


def wrap(content: str, width: int) -> list[str]:
    lines, line = [], ""
    for word in content.split():
        if line and len(line) + 1 + len(word) > width:
            lines.append(line)
            line = word
        else:
            line = f"{line} {word}".strip()
    return lines + ([line] if line else [])


# --------------------------------------------------------------------------
# Which charts


def scenario_name(path: str, connections: int, keepalive: bool) -> str:
    return f"{path.strip('/') or 'root'}-c{connections}" + ("" if keepalive else "-close")


def scenario_title(path: str, connections: int, keepalive: bool) -> str:
    return f"{path}, {connections} connections, " + ("keep-alive" if keepalive else "no keep-alive")


Y_LABEL = "Latency, request-duration (ms, log scale)"
X_RANGE = (MARGIN["left"], WIDTH - MARGIN["right"])
Y_RANGE = (HEIGHT - MARGIN["bottom"], MARGIN["top"])
RATE_CHART_PERCENTILES = ("50", "99", "99.9")
SPECTRUM_TICKS = ("50", "90", "99", "99.9", "99.99", "99.999")


@dataclasses.dataclass
class ChartContext:
    """What every chart of a run shares: its subtitle, its flag, and the series order."""

    subtitle: str
    flag: str  # empty for a run usable for measurement
    proxies: list[str]
    clients: list[str]

    @property
    def prefix(self) -> str:
        return "[NOT A MEASUREMENT] " if self.flag else ""

    def label(self, proxy: str, client: str) -> str:
        return f"{proxy} ({client})" if len(self.clients) > 1 else proxy


def chart_context(info: RunInfo, summary: Sequence[dict[str, object]]) -> ChartContext:
    """The run and its host for the subtitle; the flag when it is not a measurement."""
    env = info.meta.get("environment") or {}
    governor = env.get("governor")
    governor_text = ", ".join(governor) if isinstance(governor, dict) else "?"
    subtitle = (f"run {info.run_id} · {env.get('cpu_model', 'CPU ?')} · governor {governor_text},"
                f" boost {env.get('boost', '?')}")  # fmt: skip
    flag = "" if info.usable else "NOT A MEASUREMENT: " + "; ".join(info.not_usable_reasons or ["see analysis.json"])
    return ChartContext(
        subtitle, flag,
        sorted({str(r["proxy"]) for r in summary}, key=lambda p: rank(p, tuple(run.PROXIES))),
        sorted({str(r["client"]) for r in summary}, key=lambda c: rank(c, tuple(run.CLIENTS))),
    )  # fmt: skip


def series_of(ctx: ChartContext, rows: Sequence[dict[str, object]], point: Callable[[dict], Point | None]
              ) -> list[Series]:  # fmt: skip
    """One series per (proxy, client) that has a point, in the fixed order; ``point`` maps a row to one."""
    series = []
    for proxy in ctx.proxies:
        for client in ctx.clients:
            mine = [point(r) for r in rows if r["proxy"] == proxy and r["client"] == client]
            points = [p for p in mine if p is not None]
            if points:
                series.append(Series(ctx.label(proxy, client), proxy, ctx.clients.index(client), points))
    return series


def latency_chart(
    ctx: ChartContext, title: str, x_label: str, x_scale: LinearScale, x_ticks: Sequence[tuple[float, str]],
    series: Sequence[Series], notes: Sequence[str],
) -> str:
    """A chart of latency on a log axis fitted to the points and their bars."""
    ys = [v for s in series for pt in s.points for v in (pt.y, pt.lo, pt.hi) if v is not None]
    (y0, y1), y_ticks = log_ticks(min(ys), max(ys))
    return render_chart(
        title=ctx.prefix + title, subtitle=ctx.subtitle, flag=ctx.flag, x_label=x_label, y_label=Y_LABEL,
        x_scale=x_scale, x_ticks=x_ticks, y_scale=LogScale((y0, y1), Y_RANGE),
        y_ticks=[(t, format_number(t)) for t in y_ticks], series=series, notes=notes,
    )  # fmt: skip


def bar_tip(who: str, what: str, median: object, lo: object, hi: object) -> str:
    return f"{who}, {what} {median} ms (min {lo}, max {hi})"


def rate_chart(ctx: ChartContext, scenario: str, rows: Sequence[dict[str, object]], p: str) -> str | None:
    """p<p> against the target rate, one series per proxy, min-max bars; None without a point."""
    metric = f"p{p}_ms"

    def point(r: dict[str, object]) -> Point | None:
        median = r.get(f"{metric}_median")
        if median is None:
            return None
        lo, hi = r[f"{metric}_min"], r[f"{metric}_max"]
        where = f"{format_rate(r['target_rate'])} req/s: p{p}"  # type: ignore[arg-type]
        tip = bar_tip(f"{r['proxy']} ({r['client']})", where, median, lo, hi)
        tip += f", {r['valid_steps']} of {r['steps']} repetitions valid"
        hollow = metric in r.get("spread_over", ())  # type: ignore[operator]
        return Point(float(r["target_rate"]), median, lo, hi, hollow, tip)  # type: ignore[arg-type]

    series = series_of(ctx, rows, point)
    if not series:
        return None
    missing = [
        f"{ctx.label(str(r['proxy']), str(r['client']))} at {format_rate(r['target_rate'])}"  # type: ignore[arg-type]
        for r in rows if r.get(f"{metric}_median") is None
    ]  # fmt: skip
    notes = [
        "Median of the valid repetitions; bars from min to max.",
        f"Hollow marker: spread over {SPREAD_LIMIT_PCT:g}% (PLAN.md §6).",
        "Invalid steps are left out.",
    ]
    if min_samples(p):
        notes.append(f"p{p} only with >= {min_samples(p):,} measured requests.")
    if missing:
        notes.append(f"Not plotted (no valid step, or p{p} withheld): {', '.join(missing)}.")
    (x0, x1), x_ticks = linear_ticks(0, max(pt.x for s in series for pt in s.points))
    return latency_chart(
        ctx, f"p{p} latency vs request rate, {scenario}", "Target rate (requests per second)",
        LinearScale((x0, x1), X_RANGE), [(t, format_rate(t)) for t in x_ticks], series, notes,
    )  # fmt: skip


def spectrum_axis(top: str) -> tuple[LinearScale, list[tuple[float, str]]]:
    """The percentile axis from p50 to the first tick at or above ``top``, with its ticks."""
    top_p = max(Fraction(top), Fraction(99))
    end = next((p for p in SPECTRUM_TICKS if Fraction(p) >= top_p), top)
    ticks = [(percentile_position(p), f"{p}%") for p in SPECTRUM_TICKS if Fraction(p) <= Fraction(end)]
    return LinearScale((percentile_position("50"), percentile_position(end)), X_RANGE), ticks


def spectrum_chart(ctx: ChartContext, scenario: str, rows: Sequence[dict[str, object]], rate: int) -> str | None:
    """Latency against percentile at one rate, one series per proxy; None without a point."""

    def point(r: dict[str, object]) -> Point:
        tip = bar_tip(f"{r['proxy']} ({r['client']})", f"p{r['percentile']}",
                      r["latency_ms_median"], r["latency_ms_min"], r["latency_ms_max"])  # fmt: skip
        return Point(percentile_position(str(r["percentile"])), r["latency_ms_median"],  # type: ignore[arg-type]
                     r["latency_ms_min"], r["latency_ms_max"], tip=tip)  # type: ignore[arg-type]  # fmt: skip

    series = series_of(ctx, rows, point)
    if not series:
        return None
    top = max((str(r["percentile"]) for r in rows), key=Fraction)
    x_scale, x_ticks = spectrum_axis(top)
    return latency_chart(
        ctx, f"Latency by percentile at {format_rate(rate)} req/s, {scenario}",
        "Percentile (log scale of 1 / (1 − p))", x_scale, x_ticks, series,
        ["Median of the valid repetitions at each percentile; bars from min to max.",
         f"A percentile above p99 is shown only with {TAIL_SAMPLES_ABOVE} measured requests above it."],
    )  # fmt: skip


def chart_specs(info: RunInfo, summary: Sequence[dict[str, object]], spectrum: Sequence[dict[str, object]]
                ) -> dict[str, str]:  # fmt: skip
    """File name → SVG: latency against rate (p50, p99, p99.9) per scenario, and the spectrum per rate."""
    if not summary:
        return {}
    ctx = chart_context(info, summary)
    charts: dict[str, str | None] = {}
    scenarios = sorted(
        {(str(r["path"]), int(r["connections"]), bool(r["keepalive"])) for r in summary},  # type: ignore[arg-type]
        key=lambda s: (rank(s[0], run.BACKEND_PATHS), not s[2], s[1]),
    )
    for scenario in scenarios:
        name, title = scenario_name(*scenario), scenario_title(*scenario)
        rows = [r for r in summary if (r["path"], r["connections"], r["keepalive"]) == scenario]
        for p in RATE_CHART_PERCENTILES:
            charts[f"rate-p{p}-{name}.svg"] = rate_chart(ctx, title, rows, p)
        for rate in sorted({int(r["target_rate"]) for r in rows}):  # type: ignore[arg-type]
            points = [r for r in spectrum if (r["path"], r["connections"], r["keepalive"]) == scenario
                      and r["target_rate"] == rate]  # fmt: skip
            charts[f"spectrum-{name}-q{rate}.svg"] = spectrum_chart(ctx, title, points, rate)
    return {name: svg for name, svg in charts.items() if svg is not None}


# --------------------------------------------------------------------------
# Output


def cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return format_number(value) if abs(value) >= 1e-6 or value == 0 else repr(value)
    return str(value)


def write_csv(path: Path, columns: Sequence[str], rows: Iterable[dict[str, object]]) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(columns)
        for row in rows:
            writer.writerow([cell(row.get(column)) for column in columns])
    tmp.replace(path)


def analyse_run(info: RunInfo, out_dir: Path, log=print) -> dict[str, object]:
    """Analyses every step of a run and writes the outputs to ``out_dir``."""
    steps = []
    for step_dir in step_dirs(info.path):
        log(f"analyze.py: {info.run_id}/{step_dir.name}")
        try:
            row = analyse_step(step_dir, info)
        except (AnalysisError, OSError, ValueError, KeyError, TypeError, AttributeError) as err:
            row = {"run_id": info.run_id, "step": step_dir.name, "skipped": True,
                   "excluded": f"not analysed: unreadable step.json: {err!r}"}  # fmt: skip
        steps.append(row)
    if not steps:
        raise AnalysisError(f"{info.path}: no steps")
    summary, spectrum = aggregate(steps)
    charts = chart_specs(info, summary, spectrum)
    out_dir.mkdir(parents=True, exist_ok=True)
    write_csv(out_dir / "steps.csv", STEP_COLUMNS, steps)
    write_csv(out_dir / "summary.csv", SUMMARY_COLUMNS, summary)
    write_csv(out_dir / "spectrum.csv", SPECTRUM_COLUMNS, spectrum)
    traces, trace_charts = analyse_traces(info, steps, out_dir, log)
    charts.update(trace_charts)
    chart_dir = out_dir / "charts"
    chart_dir.mkdir(exist_ok=True)
    for old in chart_dir.glob("*.svg"):
        old.unlink()
    for name, svg in charts.items():
        (chart_dir / name).write_text(svg)
    env = info.meta.get("environment") or {}
    report = {
        "analyzer": {"script": "analyze.py", "version": ANALYZER_VERSION},
        "run_id": info.run_id,
        "run_status": info.meta.get("status"),
        "mode": info.meta.get("mode", "measurement"),
        "usable_for_measurement": info.usable,
        "not_usable_reasons": info.not_usable_reasons,
        "notes": info.notes,
        "environment": {key: env.get(key) for key in ("cpu_model", "kernel", "governor", "boost")},
        "proxies": run_proxies(info.meta),
        "steps": len(steps),
        "steps_excluded": {str(row["step"]): row["excluded"] for row in steps if row["excluded"]},
        "aggregates": len(summary),
        "traced_steps": len(traces),
        "traced_steps_excluded": {str(row["step"]): row["excluded"] for row in traces if row.get("excluded")},
        "charts": sorted(charts),
        "definitions": {
            "window": "rows with warmup_s <= request-start < duration_s (step.json)",
            "percentile": "nearest rank: the ceil(p/100 * n)-th smallest of the n measured rows",
            "tail_rule": f"a percentile p above p99 needs n * (1 - p/100) >= {TAIL_SAMPLES_ABOVE}",
            "aggregate": "median, min and max over the valid steps of each " + "/".join(KEY_COLUMNS),
            "spread_pct": "(max - min) / median * 100, over the valid steps; empty with fewer than two",
            "spread_warning": f"{SPREAD_RULE_METRIC} spread over {SPREAD_LIMIT_PCT:g}% (PLAN.md §6)",
            "units": "latency in ms, rounded to 0.1 us; rates in requests per second; CPU in percent of one CPU",
            "trace_window": "records whose request_epoll is in [oha seen + warmup_s, oha seen + duration_s)"
                            " on the wall clock (step.json's client.client_seen_wall_ns)",
            "trace_cells": "differences of consecutive marks from request_epoll on (doc/latency_trace.md §2.2), in us",
            "trace_slept": f"a response's epoll_wait slept when upstream/sleeping >= {SLEPT_MIN_NS} ns",
            "trace_loop": "the worker loop's totals divided by every record of the dump, warm-up included;"
                          " with several workers, both summed over their dumps",
            "trace_workers": "with several workers, one dump each: their records merged for the distributions,"
                             " one row each in trace_workers.csv",
        },
    }
    (out_dir / "analysis.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


# --------------------------------------------------------------------------
# The latency trace (doc/latency_trace.md on Sōzu's feat/latency-trace-core
# branch, milestone T5): the dumps of `run.py --trace`, broken down per stage.

# The marks this analysis reads, in their fixed order (Sōzu's `Mark::ALL`).
# They are found in a dump by the names its header lists, so a dump with more
# marks (T6's arrival marks, outside this order) is read too.
TRACE_MARKS = (
    "request_wait_entry", "request_epoll", "request_dispatch", "request_headers", "routed", "connected",
    "request_sent", "response_wait_entry", "response_epoll", "response_dispatch", "response_headers",
    "response_sent",
)  # fmt: skip
MARK = {name: index for index, name in enumerate(TRACE_MARKS)}
# The words before a record's marks: the session id's low word, then the
# request id's high and low words.
TRACE_ID_WORDS = 3
# doc/latency_trace.md §2.2: each cell is the interval between two consecutive
# marks, from `request_epoll` on, so the cells add up to `total`.
TRACE_CELLS = (
    ("receive/busy", "request_epoll", "request_dispatch"),
    ("receive/work", "request_dispatch", "request_headers"),
    ("route", "request_headers", "routed"),
    ("connect", "routed", "connected"),
    ("send", "connected", "request_sent"),
    ("upstream/running", "request_sent", "response_wait_entry"),
    ("upstream/sleeping", "response_wait_entry", "response_epoll"),
    ("upstream/busy", "response_epoll", "response_dispatch"),
    ("response_head/work", "response_dispatch", "response_headers"),
    ("forward", "response_headers", "response_sent"),
)
CELL_NAMES = tuple(name for name, _, _ in TRACE_CELLS)
# `total` runs from `request_epoll` to `response_sent`; `waiting_on_peers` is
# the two upstream cells, `request_sent` to `response_epoll` (an upper bound
# before kernel timestamps, §2.2), and `sozu_own` the rest (a lower bound).
# `os_wakeup` needs T6's `asleep` cells.
TRACE_AGGREGATES = ("total", "sozu_own", "waiting_on_peers")
# §2.6: HAProxy's timer names, naming only. Four are one cell or the total;
# `TR` and `Tr` are sums of cells, computed as quantities of their own.
HAPROXY_NAMES = {"route": "Tw", "connect": "Tc", "forward": "Td", "total": "Ta"}
HAPROXY_SUMS = (
    ("TR", ("receive/busy", "receive/work")),
    ("Tr", ("send", "upstream/running", "upstream/sleeping", "upstream/busy", "response_head/work")),
)
TRACE_PERCENTILES = ("50", "90", "99", "99.9", "99.99")
# The breakdown's bands of `total`: each holds the records up to its upper
# percentile (nearest rank), above the previous band's.
TRACE_BANDS = (("<=p50", "50"), ("p50-p90", "90"), ("p90-p99", "99"), ("p99-p99.9", "99.9"), (">p99.9", None))
# An `epoll_wait` call that returns at once takes a microsecond or two; one
# that slept and was woken takes more. A response whose call took at least
# this long arrived while the worker slept (§2.2).
SLEPT_MIN_NS = 5_000
# §6, `forward` has one mode: a response written in one pass takes about the
# same time every time; one whose head and body came in two reads also waits
# for the backend and other sessions, many times longer. The check fails
# when more than 1% of the records take over 4 times the median.
FORWARD_SLOW_FACTOR = 4
FORWARD_SLOW_MAX_SHARE = 0.01
# §4's exemplars: records evenly spread over each band, and the slowest.
EXEMPLARS_PER_BAND = 3
SLOWEST_EXEMPLARS = 10
US_DECIMALS = 3  # µs to the nanosecond
CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"  # a ULID's alphabet

TRACE_COLUMNS = (
    "run_id", "step", "path", "connections", "target_rate", "client", "repetition", "excluded",
    "records", "dropped", "before_step", "step_records", "oha_rows", "incomplete", "out_of_order",
    "window_records", "negative_ti", "forward_slow_share", "failed_checks",
    "total_mean_us", "sozu_own_mean_us", "waiting_on_peers_mean_us",
    "slept_share", "backend_slept_mean_us", "waiting_awake_mean_us", "queueing_lower_bound_us",
    "client_mean_us", "baseline_mean_us", "client_delta_us", "residual_us",
    "idle_us_per_request", "dispatch_us_per_request", "other_us_per_request", "metrics_us_per_request",
    "turns_per_request", "proxy_minor_faults", "proxy_runqueue_wait_us_per_request",
    "proxy_nonvoluntary_switches", "proxy_cpu_percent",
)  # fmt: skip
TRACE_CELL_COLUMNS = ("run_id", "step", "target_rate", "quantity", "haproxy", "count", "mean_us") + tuple(
    f"p{p}_us" for p in TRACE_PERCENTILES
) + ("max_us", "withheld")
TRACE_BAND_COLUMNS = ("run_id", "step", "target_rate", "band", "count", "total_mean_us") + tuple(
    f"{name}_us" for name in CELL_NAMES
) + ("dominant",)
TRACE_EXEMPLAR_COLUMNS = ("run_id", "step", "target_rate", "kind", "request_id", "session", "total_us") + tuple(
    f"{name}_us" for name in CELL_NAMES
)
TRACE_FORWARD_COLUMNS = ("run_id", "step", "target_rate", "from_ns", "to_ns", "count")
TRACE_WORKER_COLUMNS = ("run_id", "step", "target_rate", "dump", "records", "step_records", "window_records",
                        "window_share", "total_mean_us", "turns_per_request")


def us(ns: float) -> float:
    return round(ns / 1000, US_DECIMALS)


def ulid(value: int) -> str:
    """A 128-bit id as a ULID, the way Sōzu prints its request ids."""
    return "".join(CROCKFORD[(value >> (5 * i)) & 31] for i in reversed(range(26)))


@dataclasses.dataclass
class TraceDump:
    header: dict[str, object]
    words: array  # every record's words, back to back
    width: int  # words per record
    positions: tuple[int, ...]  # the word of each of TRACE_MARKS in a record

    @property
    def records(self) -> int:
        return len(self.words) // self.width


def read_trace_dump(path: Path) -> TraceDump:
    """A dump of `run.py --trace`: its header and its records, checked against each other.

    The record layout comes from the header: its `record_words`, and the
    position of each mark in `marks` (§4).
    """
    try:
        header, offset = run.read_trace_header(path)
    except run.BenchError as err:
        raise AnalysisError(str(err)) from None
    names, width = header.get("marks"), header.get("record_words")
    if header.get("format") != run.TRACE_FORMAT or not isinstance(names, list):
        raise AnalysisError(f"{path.name}: format {header.get('format')}, analyze.py reads {run.TRACE_FORMAT}")
    missing = [name for name in TRACE_MARKS if name not in names]
    if missing or width != TRACE_ID_WORDS + len(names):
        raise AnalysisError(f"{path.name}: marks {names} in {width} words, analyze.py needs {list(TRACE_MARKS)}")
    with path.open("rb") as dump:
        dump.seek(offset)
        data = dump.read()
    records = header.get("records")
    if not isinstance(records, int) or len(data) != records * width * 8:
        raise AnalysisError(f"{path.name}: {len(data)} bytes of records, the header announces {records}")
    words = array("Q")
    assert words.itemsize == 8, "array('Q') must hold 64-bit words"
    words.frombytes(data)
    if sys.byteorder == "big":
        words.byteswap()  # the dump is little-endian
    positions = tuple(TRACE_ID_WORDS + names.index(name) for name in TRACE_MARKS)
    return TraceDump(header, words, width, positions)


@dataclasses.dataclass
class TraceCounts:
    """What happened to every record of a dump (§2.3), and the Ti check."""

    before_step: int = 0  # route checks, before oha was launched
    step_records: int = 0
    incomplete: int = 0
    out_of_order: int = 0
    window_records: int = 0
    negative_ti: int = 0


@dataclasses.dataclass
class TraceWindow:
    """The complete, regular records in the window: each cell, the aggregates' two spans and the ids.

    A window merged from several workers' dumps (``merge_windows``) names
    them in ``sources``, and ``source`` has each record's dump, an index
    into it: a session id is only unique within its worker.
    """

    cells: dict[str, array]
    total: array
    waiting: array  # waiting_on_peers
    ids: array  # three words per record: the session id's low word, the request id's high and low words
    source: array = dataclasses.field(default_factory=lambda: array("H"))
    sources: tuple[str, ...] = ()

    def __len__(self) -> int:
        return len(self.total)


def trace_window(
    dump: TraceDump, launched_wall_ns: int, window_wall_ns: tuple[int, int]
) -> tuple[TraceCounts, TraceWindow]:
    """Every cell of each complete, regular record in the window, and the counts of all records.

    Ticks are nanoseconds since the worker's start; the header's adjacent
    `tick_ns` and `wall_ns` place them on the wall clock. A record belongs to
    the step if its first mark comes after oha's launch (`launched_wall_ns`),
    to the window if its `request_epoll` is in `window_wall_ns` (from the
    warm-up's end to the step's). `Ti`, per session, is the time from one
    response's `response_sent` to the next request's `request_epoll`: a
    negative one is a mark left over from the previous request.
    """
    offset = int(dump.header["tick_ns"]) - int(dump.header["wall_ns"])  # type: ignore[call-overload]
    launched, (start, end) = launched_wall_ns + offset, (window_wall_ns[0] + offset, window_wall_ns[1] + offset)
    counts = TraceCounts()
    window = TraceWindow({name: array("q") for name in CELL_NAMES}, array("q"), array("q"), array("Q"))
    columns = [(window.cells[name], MARK[first], MARK[second]) for name, first, second in TRACE_CELLS]
    epoll, sent = MARK["request_epoll"], MARK["response_sent"]
    request_sent, response_epoll = MARK["request_sent"], MARK["response_epoll"]
    last_sent: dict[int, int] = {}
    words, width, positions = dump.words, dump.width, dump.positions
    first, count = positions[0], len(positions)
    contiguous = positions == tuple(range(first, first + count))
    for base in range(0, len(words), width):
        if contiguous:
            marks = words[base + first : base + first + count]
        else:
            marks = array("Q", (words[base + position] for position in positions))
        set_marks = [tick for tick in marks if tick]
        if not set_marks or min(set_marks) < launched:
            counts.before_step += 1
            continue
        counts.step_records += 1
        if len(set_marks) != count:
            counts.incomplete += 1
            continue
        if any(marks[i] > marks[i + 1] for i in range(count - 1)):
            counts.out_of_order += 1
            continue
        session = words[base]
        previous = last_sent.get(session)
        if previous is not None and marks[epoll] < previous:
            counts.negative_ti += 1
        last_sent[session] = marks[sent]
        if not start <= marks[epoll] < end:
            continue
        counts.window_records += 1
        for column, a, b in columns:
            column.append(marks[b] - marks[a])
        window.total.append(marks[sent] - marks[epoll])
        window.waiting.append(marks[response_epoll] - marks[request_sent])
        window.ids.extend(words[base : base + TRACE_ID_WORDS])
    assert all(len(column) == counts.window_records for column in window.cells.values())
    return counts, window


def add_counts(counts: Sequence[TraceCounts]) -> TraceCounts:
    """The counts of several dumps' records, added up."""
    total = TraceCounts()
    for one in counts:
        for field in dataclasses.fields(TraceCounts):
            setattr(total, field.name, getattr(total, field.name) + getattr(one, field.name))
    return total


def merge_windows(windows: Sequence[TraceWindow], names: Sequence[str]) -> TraceWindow:
    """One window of several workers' records (one window per dump, named ``names``), in that order.

    One window is returned as it is. The distributions, bands and checks are
    then read from every worker's records at once; `Ti` was checked within
    each dump, since a session belongs to one worker.
    """
    if len(windows) == 1:
        return windows[0]
    merged = TraceWindow({name: array("q") for name in CELL_NAMES}, array("q"), array("q"), array("Q"),
                         array("H"), tuple(names))  # fmt: skip
    for index, window in enumerate(windows):
        for name in CELL_NAMES:
            merged.cells[name].extend(window.cells[name])
        merged.total.extend(window.total)
        merged.waiting.extend(window.waiting)
        merged.ids.extend(window.ids)
        merged.source.extend([index] * len(window))
    return merged


def trace_distribution(values: Iterable[int]) -> dict[str, object]:
    """Count, mean and nearest-rank percentiles of one quantity, in µs; tail percentiles withheld as in steps.csv."""
    ordered = sorted(values)
    n = len(ordered)
    row: dict[str, object] = {"count": n}
    withheld = []
    if n:
        row["mean_us"] = us(math.fsum(ordered) / n)
        row["max_us"] = us(ordered[-1])
    for p in TRACE_PERCENTILES:
        if n and n >= min_samples(p):
            row[f"p{p}_us"] = us(nearest_rank(ordered, p))
        elif n:
            withheld.append(withheld_reason(p, n))
    row["withheld"] = "; ".join(withheld)
    return row


def trace_quantities(window: TraceWindow) -> list[dict[str, object]]:
    """trace_cells.csv's rows: every cell, the aggregates and HAProxy's `TR` and `Tr`, with their HAProxy name."""
    rows = [{"quantity": name, **trace_distribution(window.cells[name])} for name in CELL_NAMES]
    own = (total - waiting for total, waiting in zip(window.total, window.waiting))
    for name, values in (("total", window.total), ("sozu_own", own), ("waiting_on_peers", window.waiting)):
        rows.append({"quantity": name, **trace_distribution(values)})
    for name, parts in HAPROXY_SUMS:
        columns = [window.cells[part] for part in parts]
        rows.append({"quantity": name, "haproxy": name, **trace_distribution(map(sum, zip(*columns)))})
    for row in rows:
        row.setdefault("haproxy", HAPROXY_NAMES.get(str(row["quantity"])))
    return rows


def band_ranges(total: Sequence[int]) -> tuple[list[int], list[tuple[int, int]]]:
    """The records' indices sorted by `total`, and each band's range in that order.

    A band holds the totals up to its percentile's value, so ties stay
    together and a band can be empty.
    """
    order = sorted(range(len(total)), key=total.__getitem__)
    ordered = [total[i] for i in order]
    edges = [0]
    for _, high in TRACE_BANDS:
        if high is None or not ordered:
            edges.append(len(ordered))
        else:
            edges.append(bisect.bisect_right(ordered, nearest_rank(ordered, high)))
    return order, list(zip(edges, edges[1:]))


def trace_bands(
    window: TraceWindow, order: Sequence[int], ranges: Sequence[tuple[int, int]]
) -> list[dict[str, object]]:
    """§4's breakdown: each band of `total`, its per-cell means (adding up to its mean total) and dominant cell.

    The dominant cell is the one that was largest in the most records of the band.
    """
    columns = [window.cells[name] for name in CELL_NAMES]
    out = []
    for (name, _), (low, high) in zip(TRACE_BANDS, ranges):
        indices = order[low:high]
        row: dict[str, object] = {"band": name, "count": len(indices)}
        if indices:
            largest = [0] * len(columns)
            for i in indices:
                values = [column[i] for column in columns]
                largest[values.index(max(values))] += 1
            row["total_mean_us"] = us(math.fsum(window.total[i] for i in indices) / len(indices))
            for cell_name, column in zip(CELL_NAMES, columns):
                row[f"{cell_name}_us"] = us(math.fsum(column[i] for i in indices) / len(indices))
            row["dominant"] = CELL_NAMES[largest.index(max(largest))]
        out.append(row)
    return out


def trace_exemplars(
    window: TraceWindow, order: Sequence[int], ranges: Sequence[tuple[int, int]]
) -> list[dict[str, object]]:
    """§4's exemplars: records evenly spread over each band, then the slowest, slowest first."""
    picks = []
    for (name, _), (low, high) in zip(TRACE_BANDS, ranges):
        n = high - low
        spread = sorted({low + (2 * k + 1) * n // (2 * EXEMPLARS_PER_BAND) for k in range(EXEMPLARS_PER_BAND)})
        picks += [(name, order[rank]) for rank in spread if n]
    picks += [("slowest", i) for i in reversed(order[-SLOWEST_EXEMPLARS:])]
    rows = []
    for kind, i in picks:
        session, high, low = window.ids[3 * i : 3 * i + 3]
        # With several workers, the session is named with its worker's dump.
        where = f"{window.sources[window.source[i]]}:" if window.sources else ""
        row: dict[str, object] = {"kind": kind, "request_id": ulid(high << 64 | low),
                                  "session": f"{where}{session:016x}", "total_us": us(window.total[i])}  # fmt: skip
        row.update({f"{name}_us": us(window.cells[name][i]) for name in CELL_NAMES})
        rows.append(row)
    return rows


def trace_queueing(cells: dict[str, array]) -> dict[str, object]:
    """§2.2's queueing bound, from the records whose response's `epoll_wait` slept.

    When that call slept, the response came while the worker was asleep, so
    `upstream/running + upstream/sleeping` holds no queueing: it is the
    backend's time plus the worker's wake-up, an upper bound on the backend's
    time. The other records' excess over its mean is queueing in the worker;
    divided by every record, it is a lower bound on the queueing per request.
    """
    running, sleeping = cells["upstream/running"], cells["upstream/sleeping"]
    slept = [r + s for r, s in zip(running, sleeping) if s >= SLEPT_MIN_NS]
    awake = [r + s for r, s in zip(running, sleeping) if s < SLEPT_MIN_NS]
    n = len(running)
    out: dict[str, object] = {"slept_share": round(len(slept) / n, 4) if n else None}
    backend = math.fsum(slept) / len(slept) if slept else None
    out["backend_slept_mean_us"] = us(backend) if backend is not None else None
    out["waiting_awake_mean_us"] = us(math.fsum(awake) / len(awake)) if awake else None
    if backend is not None:
        out["queueing_lower_bound_us"] = us(math.fsum(max(0.0, w - backend) for w in awake) / n)
    return out


def forward_slow_share(forward: Sequence[int]) -> float | None:
    """The share of records whose `forward` took over FORWARD_SLOW_FACTOR times its median (§6, one mode)."""
    if not forward:
        return None
    limit = FORWARD_SLOW_FACTOR * nearest_rank(sorted(forward), "50")
    return round(sum(value > limit for value in forward) / len(forward), 4)


def forward_histogram(forward: Sequence[int]) -> list[tuple[int, int, int]]:
    """`forward` in quarter-octave bins, ``(from_ns, to_ns, count)``, to see its modes."""
    bins: dict[int, int] = {}
    for value in forward:
        index = int(4 * math.log2(value)) if value > 0 else -1
        bins[index] = bins.get(index, 0) + 1
    edge = lambda index: 0 if index < 0 else math.ceil(2 ** (index / 4))  # noqa: E731
    return [(edge(index), edge(index + 1), bins[index]) for index in sorted(bins)]


def loop_per_request(headers: Sequence[dict[str, object]]) -> dict[str, object]:
    """§2.5: the worker loop's activities and turns, divided by every record of the dumps (they can't be cut).

    One header per worker's dump: each activity's time and the turns are
    summed over the workers, as are the records they are divided by.
    """
    records = sum(int(header.get("records") or 0) for header in headers)  # type: ignore[call-overload]
    loop_ns: dict[str, float] = {}
    for header in headers:
        for name, ns in zip(header.get("activities") or [], header.get("loop_ns") or []):  # type: ignore[call-overload]
            loop_ns[name] = loop_ns.get(name, 0) + ns
    out: dict[str, object] = {f"{name}_us_per_request": us(ns / records) if records else None
                              for name, ns in loop_ns.items()}  # fmt: skip
    turns = sum(sum(header.get("busy_buckets") or []) for header in headers)  # type: ignore[arg-type]
    out["turns_per_request"] = round(turns / records, 3) if records else None
    return out


def trace_dump_paths(trace: dict[str, object]) -> list[str]:
    """The dumps of a traced step, relative to the run directory: ``dump``, or each of ``dumps`` (several workers)."""
    dumps = trace.get("dumps")
    if isinstance(dumps, list):
        return [str(dump["dump"]) for dump in dumps]
    return [str(trace["dump"])] if trace.get("dump") else []


def trace_checks(counts: TraceCounts, oha_rows: int | None, forward_slow: float | None) -> list[str]:
    """The T5 checks a breakdown is read with (§6); the names of the failed ones.

    S1 has no irregular request (§2.3); its step holds exactly one record per
    oha row (oha's `-w` waits for the requests in flight, and a request that
    failed, with no row, still has a record); no session has a negative `Ti`;
    `forward` has one mode.
    """
    failed = []
    if counts.incomplete or counts.out_of_order:
        failed.append("irregular_records")
    if counts.step_records != oha_rows:
        failed.append("record_count")
    if counts.negative_ti:
        failed.append("negative_ti")
    if forward_slow is not None and forward_slow > FORWARD_SLOW_MAX_SHARE:
        failed.append("forward_one_mode")
    return failed


def baseline_mean(steps: Sequence[dict[str, object]], row: dict[str, object]) -> float | None:
    """The mean client latency, in ms, of the run's valid baseline step at the same load as ``row``."""
    for step in steps:
        if step.get("proxy") == "baseline" and not step.get("excluded") and step.get("mean_ms") is not None and all(
            step.get(key) == row.get(key) for key in ("path", "connections", "target_rate", "client")
        ):
            return float(step["mean_ms"])  # type: ignore[arg-type]
    return None


def runqueue_per_request(cpu: dict[str, object], requests: dict[str, object]) -> float | None:
    """The worker's run-queue wait per request, in µs.

    The wait is measured over the CPU window, one second shorter than the
    measured window whose rows count the requests, so the rows are scaled to
    the CPU window first.
    """
    wait, rows = cpu.get("proxy_runqueue_wait_ns"), requests.get("rows_window")
    cpu_window, window = cpu.get("window_s"), requests.get("window_s")
    if wait is None or not rows or not cpu_window or not window:
        return None
    share = (cpu_window[1] - cpu_window[0]) / (window[1] - window[0])  # type: ignore[index]
    return us(wait / (rows * share)) if share > 0 else None  # type: ignore[operator]


def analyse_trace_step(
    step_dir: Path, info: RunInfo, step_row: dict[str, object], steps: Sequence[dict[str, object]]
) -> tuple[dict[str, object], dict[str, list[dict[str, object]]]]:
    """One traced step: its trace.csv row, and its rows of each of TRACE_OUTPUTS (and TRACE_WORKERS_OUTPUT), by key.

    With several Sōzu workers, the step has one dump per worker: each is cut
    to the window on its own clock, then their records are merged for the
    distributions, bands, exemplars and checks, and their loop accounting
    added up (``loop_per_request``); ``workers`` has a row per dump.
    """
    meta = json.loads((step_dir / "step.json").read_text())
    trace = meta["trace"]
    keys = ("path", "connections", "target_rate", "client", "repetition")
    row: dict[str, object] = {"run_id": info.run_id, "step": step_dir.name, **{k: step_row.get(k) for k in keys}}
    cpu, requests, checks = meta.get("cpu") or {}, meta.get("requests") or {}, meta.get("checks") or {}
    row.update(
        proxy_minor_faults=cpu.get("proxy_minor_faults"), proxy_nonvoluntary_switches=cpu.get(
            "proxy_nonvoluntary_switches"), proxy_cpu_percent=cpu.get("proxy_percent"),
        proxy_runqueue_wait_us_per_request=runqueue_per_request(cpu, requests),
        records=trace.get("records"), dropped=trace.get("dropped"),
    )  # fmt: skip
    outputs: dict[str, list[dict[str, object]]] = {"cells": [], "bands": [], "exemplars": [], "forward": [],
                                                   "workers": []}  # fmt: skip
    paths = trace_dump_paths(trace)
    if meta.get("status") != "completed" or not paths:
        row["excluded"] = f"no dump to analyse: step {meta.get('status')}"
        return row, outputs
    seen = int(meta["client"]["client_seen_wall_ns"])
    span = (seen + int(meta["warmup_s"]) * 10**9, seen + int(meta["duration_s"]) * 10**9)
    # One dump per worker, each on its own clock: cut one at a time, then merged.
    headers, all_counts, windows = [], [], []
    for path in paths:
        dump = read_trace_dump(info.path / path)
        counts, window = trace_window(dump, int(meta["client_launched_wall_ns"]), span)
        headers.append(dump.header)
        all_counts.append(counts)
        windows.append(window)
        del dump
    common = {"run_id": info.run_id, "step": step_dir.name, "target_rate": step_row.get("target_rate")}
    if len(paths) > 1:
        outputs["workers"] = trace_workers(common, paths, headers, all_counts, windows)
    counts, window = add_counts(all_counts), merge_windows(windows, [Path(path).stem for path in paths])
    del windows
    row.update(dataclasses.asdict(counts), oha_rows=requests.get("rows"))
    row["forward_slow_share"] = forward_slow_share(window.cells["forward"])
    failed = trace_checks(counts, requests.get("rows"), row["forward_slow_share"])  # type: ignore[arg-type]
    # run.py's checks: the dump's, and the page faults' (none in a smoke step).
    for name in ("trace_dump", "trace_page_faults"):
        if (name == "trace_dump" or name in checks) and not (checks.get(name) or {}).get("passed", False):
            failed.append(name)
    row["failed_checks"] = ",".join(failed)
    row.update(loop_per_request(headers))
    if not len(window):
        row["excluded"] = "no complete, regular record in the window"
        return row, outputs
    n = len(window)
    total, waiting = math.fsum(window.total) / n, math.fsum(window.waiting) / n
    row.update(total_mean_us=us(total), sozu_own_mean_us=us(total - waiting), waiting_on_peers_mean_us=us(waiting))
    row.update(trace_queueing(window.cells))
    # §6: what the client sees through Sōzu beyond the baseline, against what
    # the trace attributes to Sōzu; the residual is what the trace can't see.
    if step_row.get("mean_ms") is not None:
        client_us = float(step_row["mean_ms"]) * 1000  # type: ignore[arg-type]
        row["client_mean_us"] = round(client_us, US_DECIMALS)
        base = baseline_mean(steps, step_row)
        if base is not None:
            delta_us = client_us - base * 1000
            row["baseline_mean_us"] = round(base * 1000, US_DECIMALS)
            row["client_delta_us"] = round(delta_us, US_DECIMALS)
            row["residual_us"] = round(delta_us - (total - waiting) / 1000, US_DECIMALS)
    order, ranges = band_ranges(window.total)
    outputs["cells"] = [{**common, **quantity} for quantity in trace_quantities(window)]
    outputs["bands"] = [{**common, **band} for band in trace_bands(window, order, ranges)]
    outputs["exemplars"] = [{**common, **exemplar} for exemplar in trace_exemplars(window, order, ranges)]
    outputs["forward"] = [
        {**common, "from_ns": low, "to_ns": high, "count": count}
        for low, high, count in forward_histogram(window.cells["forward"])
    ]
    return row, outputs


def trace_workers(
    common: dict[str, object], paths: Sequence[str], headers: Sequence[dict[str, object]],
    counts: Sequence[TraceCounts], windows: Sequence[TraceWindow],
) -> list[dict[str, object]]:
    """trace_workers.csv's rows: each worker's dump, its records, its share of the window's and its mean `total`.

    How evenly the workers shared the requests, as far as the trace sees it:
    the window's records, a worker's turns per record of its own dump.
    """
    in_window = sum(len(window) for window in windows)
    rows = []
    for path, header, count, window in zip(paths, headers, counts, windows):
        n = len(window)
        rows.append({
            **common, "dump": path, "records": header.get("records"), "step_records": count.step_records,
            "window_records": n, "window_share": round(n / in_window, 4) if in_window else None,
            "total_mean_us": us(math.fsum(window.total) / n) if n else None,
            "turns_per_request": loop_per_request([header])["turns_per_request"],
        })  # fmt: skip
    return rows


# The breakdown chart's segments: the cells, with the three near-zero ones of
# a reused connection folded into one so that the eight hues of the
# categorical palette (dataviz palette, light and dark) are enough. Every
# cell keeps its own column in trace_bands.csv.
BREAKDOWN_SEGMENTS = (
    ("receive/busy", ("receive/busy",)),
    ("receive/work", ("receive/work",)),
    ("route, connect, send", ("route", "connect", "send")),
    ("upstream/running", ("upstream/running",)),
    ("upstream/sleeping", ("upstream/sleeping",)),
    ("upstream/busy", ("upstream/busy",)),
    ("response_head/work", ("response_head/work",)),
    ("forward", ("forward",)),
)
SEGMENT_COLORS = (
    ("#257de0", "#338ced"), ("#f47230", "#e76624"), ("#00b894", "#00a888"), ("#f2a600", "#d28e05"),
    ("#ee7fac", "#e24d8b"), ("#008a17", "#0aac23"), ("#6a4ce2", "#9887ef"), ("#ec4647", "#eb6263"),
)  # fmt: skip
BREAKDOWN_ROW, BREAKDOWN_BAR, BREAKDOWN_GAP = 56, 28, 2


def breakdown_chart(row: dict[str, object], bands: Sequence[dict[str, object]]) -> str:
    """One traced step's breakdown: a 100% bar per band of `total`, split into the cells' shares of its mean."""
    left, right, top = 200, WIDTH - 40, 150
    height = top + BREAKDOWN_ROW * len(bands) + 40
    colors = "\n".join(
        f".s{i}{{fill:{light}}}" for i, (light, _) in enumerate(SEGMENT_COLORS)
    ) + "\n@media (prefers-color-scheme: dark) {\n" + "\n".join(
        f".s{i}{{fill:{dark}}}" for i, (_, dark) in enumerate(SEGMENT_COLORS)
    ) + "\n}"  # fmt: skip
    title = f"Where Sōzu's latency goes, by band of total latency: {row['target_rate']} req/s"
    subtitle = (f"{row['step']} · {row['path']} · {row['connections']} connections · {row['window_records']}"
                " requests in the window · shares of each band's mean total")  # fmt: skip
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{height}" viewBox="0 0 {WIDTH} {height}"'
        f' role="img" aria-label="{html.escape(title)}">',
        f"<title>{html.escape(title)}</title>",
        svg_style().replace("</style>", colors + "\n</style>"),
        f'<rect class="bg" x="0" y="0" width="{WIDTH}" height="{height}"/>',
        text(24, 26, title, size=16, weight="600"),
        text(24, 46, subtitle, css="m", size=12),
    ]
    if row.get("failed_checks"):
        out.append(text(24, 66, f"failed checks: {row['failed_checks']}", css="flag", size=12, weight="700"))
    x, y = 24.0, 92.0
    for i, (name, _) in enumerate(BREAKDOWN_SEGMENTS):  # the legend, in block order
        width = 22 + 7 * len(name)
        if x + width > WIDTH - 24:
            x, y = 24.0, y + 20
        out.append(f'<rect class="s{i}" x="{x:.1f}" y="{y - 10:.1f}" width="12" height="12" rx="3"/>')
        out.append(text(x + 18, y, name, size=12))
        x += width + 14
    for index, band in enumerate(bands):
        y0 = top + BREAKDOWN_ROW * index
        out.append(text(24, y0 + 12, f"{band['band']}", size=12, weight="600"))
        n = int(band.get("count") or 0)  # type: ignore[call-overload]
        mean = band.get("total_mean_us")
        out.append(text(24, y0 + 28, f"{n} req, mean {mean} µs" if n else "no request", css="m", size=11))
        if not n or not mean:
            continue
        values = [
            sum(float(band[f"{c}_us"]) for c in cells)  # type: ignore[arg-type]
            for _, cells in BREAKDOWN_SEGMENTS
        ]
        x0 = float(left)
        for i, ((name, _), value) in enumerate(zip(BREAKDOWN_SEGMENTS, values)):
            share = value / float(mean)  # type: ignore[arg-type]
            width = share * (right - left)
            if width <= 0:
                continue
            drawn = max(0.5, width - BREAKDOWN_GAP)
            tip = f"{band['band']} · {name}: {value:.3f} µs, {100 * share:.1f}% of {mean} µs"
            out.append(f'<rect class="s{i}" x="{x0:.1f}" y="{y0:.1f}" width="{drawn:.1f}" height="{BREAKDOWN_BAR}"'
                       f' rx="4"><title>{html.escape(tip)}</title></rect>')  # fmt: skip
            if drawn >= 44:
                ink = "#ffffff" if i in (0, 5, 6, 7) else "#0b0b0b"
                out.append(f'<text x="{x0 + 6:.1f}" y="{y0 + 18:.1f}" font-size="11" fill="{ink}">'
                           f"{100 * share:.0f}%</text>")  # fmt: skip
            x0 += width
    out.append("</svg>")
    return "\n".join(out) + "\n"


# Each trace output, its columns and the key of its rows in analyse_trace_step.
TRACE_OUTPUTS = (
    ("trace_cells.csv", TRACE_CELL_COLUMNS, "cells"),
    ("trace_bands.csv", TRACE_BAND_COLUMNS, "bands"),
    ("trace_exemplars.csv", TRACE_EXEMPLAR_COLUMNS, "exemplars"),
    ("trace_forward.csv", TRACE_FORWARD_COLUMNS, "forward"),
)
# The per-worker table, written only for a run whose Sōzu ran several workers.
TRACE_WORKERS_OUTPUT = ("trace_workers.csv", TRACE_WORKER_COLUMNS, "workers")


def analyse_traces(
    info: RunInfo, steps: Sequence[dict[str, object]], out_dir: Path, log=print
) -> tuple[list[dict[str, object]], dict[str, str]]:
    """Every traced step of a run: writes trace.csv and the TRACE_OUTPUTS, returns trace.csv's rows and the charts.

    trace_workers.csv is written only when a step had several workers' dumps.
    """
    rows: list[dict[str, object]] = []
    collected: dict[str, list[dict[str, object]]] = {key: [] for _, _, key in (*TRACE_OUTPUTS, TRACE_WORKERS_OUTPUT)}
    charts: dict[str, str] = {}
    by_step = {str(row["step"]): row for row in steps}
    for step_dir in step_dirs(info.path):
        try:
            meta = json.loads((step_dir / "step.json").read_text())
            if not isinstance(meta, dict) or not isinstance(meta.get("trace"), dict):
                continue
            log(f"analyze.py: {info.run_id}/{step_dir.name}: latency trace")
            row, outputs = analyse_trace_step(step_dir, info, by_step.get(step_dir.name, {}), steps)
        except STEP_INPUT_ERRORS as err:
            row, outputs = {"run_id": info.run_id, "step": step_dir.name, "excluded": f"not analysed: {err}"}, {}
        rows.append(row)
        for key, values in outputs.items():
            collected[key] += values
        if outputs.get("bands"):
            charts[f"trace-{step_dir.name}.svg"] = breakdown_chart(row, outputs["bands"])
    if rows:
        write_csv(out_dir / "trace.csv", TRACE_COLUMNS, rows)
        for name, columns, key in TRACE_OUTPUTS:
            write_csv(out_dir / name, columns, collected[key])
    name, columns, key = TRACE_WORKERS_OUTPUT
    if collected[key]:
        write_csv(out_dir / name, columns, collected[key])
    return rows, charts


def expand(paths: Sequence[Path]) -> list[Path]:
    """Run directories: each path itself, or the run directories it holds."""
    runs = []
    for path in paths:
        if (path / "run.json").is_file():
            runs.append(path)
            continue
        inner = sorted(child for child in path.iterdir() if (child / "run.json").is_file()) if path.is_dir() else []
        if not inner:
            raise AnalysisError(f"{path}: no run.json, and no run directory in it")
        runs.extend(inner)
    return runs


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("runs", nargs="+", type=Path, help="run directories (results/<run-id>), or directories of them")
    parser.add_argument("--out", type=Path, help="write here instead of into each run directory"
                        " (into <out>/<run-id>/ when there are several runs)")  # fmt: skip
    return parser.parse_args(argv)


def main(argv: Sequence[str]) -> int:
    args = parse_args(argv)
    try:
        runs = expand(args.runs)
    except (AnalysisError, OSError) as err:
        print(f"analyze.py: {err}", file=sys.stderr)
        return 2
    status = 0
    for path in runs:
        out = path if args.out is None else (args.out if len(runs) == 1 else args.out / path.name)
        try:
            info = load_run(path)
            report = analyse_run(info, out, log=lambda message: print(message, file=sys.stderr, flush=True))
        except (AnalysisError, OSError, ValueError) as err:
            print(f"analyze.py: {err}", file=sys.stderr)
            status = 1
            continue
        flag = "" if report["usable_for_measurement"] else " NOT USABLE FOR MEASUREMENT: " + "; ".join(
            report["not_usable_reasons"])  # type: ignore[arg-type]
        print(f"{path}: {report['steps']} steps, {len(report['steps_excluded'])} excluded,"
              f" {report['aggregates']} aggregates, {len(report['charts'])} charts -> {out}{flag}")  # fmt: skip
        for note in report["notes"]:  # type: ignore[attr-defined]
            print(f"  note: {note}")
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
