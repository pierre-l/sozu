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
CPU and validity are taken from step.json, as run.py recorded them.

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
    "client_cpu_percent", "backend_cpu_percent", "proxy_cpu_percent", "proxy_rss_max_kib",
    "count", *METRICS, "withheld", "proxy_version", "proxy_configs", "note",
)  # fmt: skip

KEY_COLUMNS = ("proxy", "path", "keepalive", "connections", "target_rate", "client")
CONTEXT_MEDIANS = (
    "count", "achieved_rate", "shortfall", "client_cpu_percent", "backend_cpu_percent", "proxy_cpu_percent",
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
        "charts": sorted(charts),
        "definitions": {
            "window": "rows with warmup_s <= request-start < duration_s (step.json)",
            "percentile": "nearest rank: the ceil(p/100 * n)-th smallest of the n measured rows",
            "tail_rule": f"a percentile p above p99 needs n * (1 - p/100) >= {TAIL_SAMPLES_ABOVE}",
            "aggregate": "median, min and max over the valid steps of each " + "/".join(KEY_COLUMNS),
            "spread_pct": "(max - min) / median * 100, over the valid steps; empty with fewer than two",
            "spread_warning": f"{SPREAD_RULE_METRIC} spread over {SPREAD_LIMIT_PCT:g}% (PLAN.md §6)",
            "units": "latency in ms, rounded to 0.1 us; rates in requests per second; CPU in percent of one CPU",
        },
    }
    (out_dir / "analysis.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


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
