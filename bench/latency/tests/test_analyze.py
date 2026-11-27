"""Unit tests of analyze.py. Run from bench/latency: ``python3 -I -m unittest``.

The end-to-end tests build small synthetic result directories in the
layout run.py writes (README.md, "Each run writes ..."), in both identity
formats: milestone 5's singular ``config``/``config_template`` and
milestone 6's plural ``configs``/``config_templates``.
"""

from __future__ import annotations

import contextlib
import csv
import gzip
import io
import json
import math
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from array import array
from fractions import Fraction
from pathlib import Path
from typing import Sequence

import analyze
import run

HEADER = run.OHA_CSV_HEADER


def csv_lines(rows: list[tuple[float, float, float]], size: int = 1024, status: int = 200) -> list[bytes]:
    """oha csv lines from (request-start, Response-delay, request-duration) in seconds."""
    lines = [HEADER.encode() + b"\n"]
    lines += [f"{start},0,0,{delay},{total},{size},{status}\n".encode() for start, delay, total in rows]
    return lines


def window_of(latencies_s: list[float], ttfb_s: float = 0.0001) -> analyze.Window:
    window = analyze.Window()
    window.latency.extend(latencies_s)
    window.ttfb.extend([ttfb_s] * len(latencies_s))
    window.wait.extend([v - ttfb_s for v in latencies_s])
    return window


class PercentileTest(unittest.TestCase):
    def test_nearest_rank_definition(self):
        values = list(range(1, 11))
        self.assertEqual(analyze.nearest_rank(values, "50"), 5)  # ceil(5) = 5th
        self.assertEqual(analyze.nearest_rank(values, "51"), 6)  # ceil(5.1) = 6th: no interpolation
        self.assertEqual(analyze.nearest_rank(values, "90"), 9)
        self.assertEqual(analyze.nearest_rank(values, "99"), 10)
        self.assertEqual(analyze.nearest_rank(values, "1"), 1)
        self.assertEqual(analyze.nearest_rank(values, "100"), 10)
        self.assertEqual(analyze.nearest_rank(values, "0"), 1)
        self.assertEqual(analyze.nearest_rank([7.5], "99.99"), 7.5)
        with self.assertRaises(ValueError):
            analyze.nearest_rank([], "50")

    def test_exact_rank_where_floats_round_up(self):
        # 99.9 / 100 * 1000 is 999.0000000000001 in floats: ceil would take
        # the 1000th value. The rank is computed exactly.
        self.assertGreater(99.9 / 100 * 1000, 999)
        values = list(range(1, 1001))
        self.assertEqual(analyze.nearest_rank(values, "99.9"), 999)
        values = list(range(1, 100_001))
        self.assertEqual(analyze.nearest_rank(values, "99.9"), 99_900)
        self.assertEqual(analyze.nearest_rank(values, "99.99"), 99_990)

    def test_sample_thresholds(self):
        for p in ("50", "90", "99"):
            self.assertEqual(analyze.min_samples(p), 0, p)
        self.assertEqual(analyze.min_samples("99.9"), 100_000)  # PLAN.md §6
        self.assertEqual(analyze.min_samples("99.99"), 1_000_000)
        self.assertEqual(analyze.min_samples("99.5"), 20_000)
        self.assertEqual(analyze.min_samples("99.999"), 10_000_000)

    def test_distribution_withholds_tails_below_the_threshold(self):
        values = [i / 1e6 for i in range(1, 100_000)]  # 99,999 rows, 1 µs to 99.999 ms
        metrics = analyze.distribution(window_of(values))
        self.assertEqual(metrics["count"], 99_999)
        self.assertNotIn("p99.9_ms", metrics)
        self.assertNotIn("p99.99_ms", metrics)
        self.assertEqual(metrics["withheld"], [
            "p99.9 needs 100000 measured requests, has 99999",
            "p99.99 needs 1000000 measured requests, has 99999",
        ])  # fmt: skip
        self.assertNotIn("99.9", metrics["spectrum"])
        self.assertIn("99", metrics["spectrum"])
        values.append(0.1)  # the 100,000th row
        metrics = analyze.distribution(window_of(values))
        self.assertEqual(metrics["p99.9_ms"], 99.9)  # the 99,900th value, 99,900 µs
        self.assertNotIn("p99.99_ms", metrics)

    def test_distribution_metrics(self):
        values = [0.004, 0.001, 0.003, 0.002]  # seconds, unsorted as in a csv
        metrics = analyze.distribution(window_of(values, ttfb_s=0.0005))
        self.assertEqual(metrics["count"], 4)
        self.assertEqual(metrics["p50_ms"], 2.0)
        self.assertEqual(metrics["p90_ms"], 4.0)
        self.assertEqual(metrics["p99_ms"], 4.0)
        self.assertEqual(metrics["max_ms"], 4.0)
        self.assertEqual(metrics["mean_ms"], 2.5)
        self.assertEqual(metrics["ttfb_p50_ms"], 0.5)
        self.assertEqual(metrics["ttfb_p99_ms"], 0.5)
        self.assertEqual(metrics["client_wait_p50_ms"], 1.5)
        self.assertEqual(metrics["client_wait_p99_ms"], 3.5)
        self.assertEqual(metrics["spectrum"]["50"], 2.0)

    def test_distribution_of_an_empty_window(self):
        metrics = analyze.distribution(analyze.Window())
        self.assertEqual(metrics, {"count": 0, "withheld": ["no row in the measured window"]})

    def test_rounding_keeps_a_tenth_of_a_microsecond(self):
        self.assertEqual(analyze.to_ms(0.000244123), 0.2441)
        self.assertEqual(analyze.to_ms(1.5), 1500.0)


class ReadWindowTest(unittest.TestCase):
    def test_drops_warmup_and_after_deadline_rows(self):
        lines = csv_lines([
            (0.5, 0.001, 0.002),     # warm-up
            (9.999, 0.001, 0.002),   # warm-up
            (10.0, 0.001, 0.003),    # first measured: the window is [10, 70)
            (40.0, 0.002, 0.005),
            (69.9999, 0.001, 0.004),
            (70.0, 0.001, 0.009),    # sent after the deadline
        ])  # fmt: skip
        window = analyze.read_window(lines, 10, 70)
        self.assertEqual(list(window.latency), [0.003, 0.005, 0.004])
        self.assertEqual(list(window.ttfb), [0.001, 0.002, 0.001])
        self.assertEqual([round(v, 9) for v in window.wait], [0.002, 0.003, 0.003])
        self.assertEqual((window.rows, window.rows_warmup, window.rows_after), (6, 2, 1))

    def test_same_window_as_run_py(self):
        rows = [(start / 10, 0.001, 0.002) for start in range(0, 800)]
        lines = csv_lines(rows)
        window = analyze.read_window(lines, 10, 70)
        summary = run.summarize_csv(lines, 10, 70)
        self.assertEqual(len(window.latency), summary.rows_window)
        self.assertEqual(window.rows_warmup, summary.rows_warmup)
        self.assertEqual(window.rows_after, summary.rows_after)

    def test_rows_without_response_delay(self):
        # oha stamps Response-delay at the first body byte: none without a body.
        lines = csv_lines([(1.0, 0, 0.002), (2.0, 0, 0.003), (3.0, 0.001, 0.002)], size=0)
        window = analyze.read_window(lines, 0, 5)
        self.assertEqual(len(window.latency), 3)
        self.assertEqual(list(window.ttfb), [0.001])
        self.assertEqual(window.no_first_byte, 2)
        metrics = analyze.distribution(window)
        self.assertEqual(metrics["ttfb_p50_ms"], 1.0)
        self.assertIn("ttfb and client_wait over the 1 rows with a Response-delay: 2 have none"
                      " (oha stamps it at the first body byte)", metrics["withheld"])
        window = analyze.read_window(csv_lines([(1.0, 0, 0.002)], size=0), 0, 5)
        metrics = analyze.distribution(window)
        self.assertNotIn("ttfb_p50_ms", metrics)
        self.assertNotIn("client_wait_p99_ms", metrics)

    def test_crlf_header_and_blank_lines(self):
        lines = [HEADER.encode() + b"\r\n", b"1.0,0,0,0.001,0.002,1024,200\n", b"\n"]
        self.assertEqual(len(analyze.read_window(lines, 0, 5).latency), 1)

    def test_errors(self):
        with self.assertRaisesRegex(analyze.AnalysisError, "empty"):
            analyze.read_window([], 0, 5)
        with self.assertRaisesRegex(analyze.AnalysisError, "header"):
            analyze.read_window([b"a,b,c\n"], 0, 5)
        with self.assertRaisesRegex(analyze.AnalysisError, "row 1 has 3 fields"):
            analyze.read_window([HEADER.encode(), b"1,2,3\n"], 0, 5)
        with self.assertRaisesRegex(analyze.AnalysisError, "row 2: not numeric"):
            analyze.read_window(csv_lines([(1.0, 0.001, 0.002)]) + [b"x,0,0,0.1,0.2,1024,200\n"], 0, 5)

    def test_from_compare_json(self):
        data = {"rows_window": 99_000, "latency_ms": {"p50": 0.2, "p90": 0.3, "p99": 0.4, "p99.9": 0.6, "p99.99": 0.9,
                                                       "max": 1.8}, "ttfb_ms": {"p50": 0.1, "p99": 0.2}}  # fmt: skip
        metrics = analyze.from_compare_json(data)
        self.assertEqual(metrics["p99_ms"], 0.4)
        self.assertNotIn("p99.9_ms", metrics)
        self.assertEqual(len(metrics["withheld"]), 2)
        self.assertEqual(metrics["max_ms"], 1.8)
        self.assertEqual(metrics["ttfb_p99_ms"], 0.2)
        self.assertNotIn("mean_ms", metrics)
        self.assertEqual(metrics["spectrum"], {"50": 0.2, "90": 0.3, "99": 0.4})
        data["rows_window"] = 6_000_000
        self.assertEqual(analyze.from_compare_json(data)["p99.99_ms"], 0.9)
        del data["latency_ms"]["p99.99"]  # an older compare.json
        metrics = analyze.from_compare_json(data)
        self.assertNotIn("p99.99_ms", metrics)
        self.assertEqual(metrics["withheld"], [])


class IdentityTest(unittest.TestCase):
    TEMPLATE = {"path": "configs/sozu.toml", "sha256": "7d69ecae9d5d37005cda"}
    RENDERED = {"path": "proxies/r1-sozu/sozu.toml", "sha256": "ef52", "template": "configs/sozu.toml",
                "template_sha256": "7d69ecae9d5d37005cda"}  # fmt: skip

    def test_listed_reads_both_formats(self):
        self.assertEqual(analyze.listed({"configs": [self.RENDERED]}, "configs", "config"), [self.RENDERED])
        self.assertEqual(analyze.listed({"config": self.RENDERED}, "configs", "config"), [self.RENDERED])
        self.assertEqual(analyze.listed({}, "configs", "config"), [])

    def test_step_configs(self):
        singular = {"name": "sozu", "config": self.RENDERED}
        plural = {"name": "sozu", "configs": [self.RENDERED, {**self.RENDERED, "template": "configs/b.toml"}]}
        self.assertEqual(analyze.step_configs(singular), "configs/sozu.toml@7d69ecae9d5d")
        self.assertEqual(analyze.step_configs(plural), "configs/sozu.toml@7d69ecae9d5d configs/b.toml@7d69ecae9d5d")
        self.assertEqual(analyze.step_configs({"name": "baseline", "kind": "none"}), "")
        self.assertEqual(analyze.step_configs(None), "")

    def test_run_proxies(self):
        meta = {"proxies": {
            "baseline": {"kind": "none"},
            "sozu": {"kind": "native", "config_template": self.TEMPLATE,
                     "binary": {"version": "sozu 2.3.5", "sha256": "d3c796d3474f5418"}},
            "haproxy": {"kind": "container", "config_templates": [self.TEMPLATE],
                        "image": {"reference": "haproxy:3.4.8@sha256:ae3c", "id": "sha256:f4e6"}},
        }}  # fmt: skip
        proxies = analyze.run_proxies(meta)
        self.assertEqual(proxies["sozu"]["config_templates"], [self.TEMPLATE])
        self.assertEqual(proxies["haproxy"]["config_templates"], [self.TEMPLATE])
        self.assertEqual(proxies["baseline"]["config_templates"], [])
        self.assertEqual(proxies["sozu"]["version"], "sozu 2.3.5 (sha256 d3c796d3474f)")
        self.assertEqual(proxies["haproxy"]["version"], "haproxy:3.4.8@sha256:ae3c")
        self.assertEqual(analyze.run_proxies({}), {})


def summary_step(rep: int, p99: float | None, *, proxy="sozu", rate=1000, excluded="", **metrics) -> dict:
    row = {
        "run_id": "r", "step": f"{rep:03d}-{proxy}", "proxy": proxy, "path": "/1kib", "keepalive": True,
        "connections": 64, "target_rate": rate, "client": "oha", "repetition": rep, "excluded": excluded,
        "usable_for_measurement": True, "source": "csv", "count": 60_000, "achieved_rate": rate,
        "p50_ms": 0.1, "p99_ms": p99, "proxy_version": "v", "proxy_configs": "c", "withheld": "",
        "spectrum": {"50": 0.1, "99": p99} if p99 is not None else {"50": 0.1},
    }  # fmt: skip
    row.update(metrics)
    return row


class AggregateTest(unittest.TestCase):
    def test_median_min_max_and_spread(self):
        summary, spectrum = analyze.aggregate([summary_step(1, 1.0), summary_step(2, 1.2), summary_step(3, 1.05)])
        (row,) = summary
        self.assertEqual((row["p99_ms_median"], row["p99_ms_min"], row["p99_ms_max"]), (1.05, 1.0, 1.2))
        self.assertEqual(row["p99_ms_spread_pct"], 19.0)  # 0.2 / 1.05
        self.assertIs(row["spread_warning"], True)
        self.assertEqual(row["spread_over_limit"], "p99 19.0%")
        self.assertEqual(row["p50_ms_spread_pct"], 0.0)
        self.assertEqual((row["steps"], row["valid_steps"], row["excluded"]), (3, 3, ""))
        points = {r["percentile"]: (r["latency_ms_median"], r["latency_ms_min"], r["latency_ms_max"]) for r in spectrum}
        self.assertEqual(points, {"50": (0.1, 0.1, 0.1), "99": (1.05, 1.0, 1.2)})

    def test_spread_at_the_limit_is_no_warning(self):
        (row,), _ = analyze.aggregate([summary_step(1, 0.95), summary_step(2, 1.0), summary_step(3, 1.05)])
        self.assertEqual(row["p99_ms_spread_pct"], 10.0)
        self.assertIs(row["spread_warning"], False)
        self.assertEqual(row["spread_over_limit"], "")

    def test_spread_just_over_the_limit_warns(self):
        # 0.1004 / 1.0 = 10.04%: shown as 10.0, but over the limit, so it warns.
        (row,), _ = analyze.aggregate([summary_step(1, 1.0), summary_step(2, 1.0), summary_step(3, 1.1004)])
        self.assertEqual(row["p99_ms_spread_pct"], 10.0)
        self.assertIs(row["spread_warning"], True)
        self.assertEqual(row["spread_over_limit"], "p99 10.0%")
        self.assertEqual(row["spread_over"], {"p99_ms"})  # what the charts draw hollow

    def test_spread_pct(self):
        self.assertIsNone(analyze.spread_pct([1.0]))
        self.assertIsNone(analyze.spread_pct([0.0, 0.0]))
        self.assertEqual(analyze.spread_pct([1.0, 3.0]), 100.0)  # median of two is their mean
        self.assertEqual(analyze.spread_pct([2.0, 2.0, 2.0]), 0.0)
        self.assertEqual(analyze.spread_pct([1.0, 1.0, 1.1004]), Fraction("10.04"))  # unrounded
        self.assertEqual(analyze.spread_pct([0.95, 1.0, 1.05]), 10)  # exact: no float residue

    def test_invalid_steps_are_excluded_with_their_reasons(self):
        steps = [
            summary_step(1, 1.0),
            summary_step(2, 9.0, excluded="invalid: client_cpu,achieved_rate"),
            summary_step(3, 1.1),
        ]
        (row,), _ = analyze.aggregate(steps)
        self.assertEqual((row["steps"], row["valid_steps"]), (3, 2))
        self.assertEqual(row["p99_ms_max"], 1.1)
        self.assertEqual(row["p99_ms_median"], 1.05)
        self.assertEqual(row["excluded"], "r2 002-sozu: invalid: client_cpu,achieved_rate")

    def test_no_valid_step_leaves_the_metrics_empty(self):
        (row,), spectrum = analyze.aggregate([summary_step(1, 5.0, excluded="invalid: client_cpu")])
        self.assertEqual(row["valid_steps"], 0)
        self.assertNotIn("p99_ms_median", row)
        self.assertIsNone(row["spread_warning"])
        self.assertEqual(spectrum, [])

    def test_one_valid_step_has_no_spread(self):
        (row,), _ = analyze.aggregate([summary_step(1, 1.0)])
        self.assertIsNone(row["p99_ms_spread_pct"])
        self.assertIsNone(row["spread_warning"])
        self.assertIn("one valid repetition", row["note"])

    def test_a_metric_some_repetitions_lack_is_not_aggregated(self):
        steps = [summary_step(1, 1.0, **{"p99.9_ms": 2.0}), summary_step(2, 1.0)]
        (row,), _ = analyze.aggregate(steps)
        self.assertNotIn("p99.9_ms_median", row)

    def test_groups_are_keyed_and_ordered(self):
        steps = [
            summary_step(1, 1.0, proxy="traefik"), summary_step(1, 1.0, proxy="sozu", rate=2000),
            summary_step(1, 1.0, proxy="sozu"), summary_step(1, 0.5, proxy="baseline"),
            summary_step(1, 1.0, proxy="sozu", client="oha-prealloc"),
        ]  # fmt: skip
        summary, _ = analyze.aggregate(steps)
        self.assertEqual([(r["proxy"], r["target_rate"], r["client"]) for r in summary], [
            ("baseline", 1000, "oha"), ("sozu", 1000, "oha"), ("sozu", 1000, "oha-prealloc"),
            ("sozu", 2000, "oha"), ("traefik", 1000, "oha"),
        ])  # fmt: skip

    def test_mixed_identities_are_noted(self):
        (row,), _ = analyze.aggregate([summary_step(1, 1.0), summary_step(2, 1.0, proxy_version="w")])
        self.assertEqual(row["proxy_version"], "v | w")
        self.assertIn("differ between repetitions", row["note"])

    def test_skipped_steps_are_left_out(self):
        summary, _ = analyze.aggregate([summary_step(1, 1.0), {**summary_step(2, 1.0, client="wrk2"), "skipped": True}])
        self.assertEqual([r["client"] for r in summary], ["oha"])

    def test_baseline_subtraction(self):
        steps = [
            summary_step(1, 0.4, proxy="baseline"), summary_step(1, 1.0), summary_step(1, 3.0, proxy="haproxy"),
            summary_step(1, 2.0, rate=2000),  # no baseline at 2000
            summary_step(1, 0.6, proxy="baseline", rate=3000, excluded="invalid: client_cpu"),
            summary_step(1, 2.5, rate=3000),  # the baseline at 3000 has no valid step
        ]  # fmt: skip
        summary, _ = analyze.aggregate(steps)
        by = {(r["proxy"], r["target_rate"]): r for r in summary}
        self.assertEqual(by["sozu", 1000]["p99_ms_minus_baseline"], 0.6)
        self.assertEqual(by["sozu", 1000]["p50_ms_minus_baseline"], 0.0)
        self.assertEqual(by["haproxy", 1000]["p99_ms_minus_baseline"], 2.6)
        self.assertNotIn("p99_ms_minus_baseline", by["baseline", 1000])
        self.assertNotIn("p99_ms_minus_baseline", by["sozu", 2000])
        self.assertNotIn("p99_ms_minus_baseline", by["sozu", 3000])

    def test_baseline_subtraction_needs_the_same_settings(self):
        steps = [summary_step(1, 0.4, proxy="baseline", client="oha-prealloc"), summary_step(1, 1.0)]
        summary, _ = analyze.aggregate(steps)
        self.assertNotIn("p99_ms_minus_baseline", summary[1])


class ChartGeometryTest(unittest.TestCase):
    def test_linear_scale(self):
        scale = analyze.LinearScale((0, 200), (76, 660))
        self.assertEqual(scale(0), 76)
        self.assertEqual(scale(200), 660)
        self.assertEqual(scale(100), 368)
        inverted = analyze.LinearScale((0, 10), (456, 100))  # SVG y grows downwards
        self.assertEqual(inverted(10), 100)
        with self.assertRaises(ValueError):
            analyze.LinearScale((1, 1), (0, 1))

    def test_log_scale(self):
        scale = analyze.LogScale((0.1, 10), (400, 100))
        self.assertAlmostEqual(scale(0.1), 400)
        self.assertAlmostEqual(scale(1), 250)  # a decade per half
        self.assertAlmostEqual(scale(10), 100)
        with self.assertRaises(ValueError):
            analyze.LogScale((0, 10), (0, 1))

    def test_nice_step(self):
        self.assertEqual(analyze.nice_step(200_000), 50_000)
        self.assertEqual(analyze.nice_step(100), 20)
        self.assertEqual(analyze.nice_step(12), 2)
        self.assertEqual(analyze.nice_step(15), 2.5)
        self.assertEqual(analyze.nice_step(6), 1)

    def test_linear_ticks(self):
        self.assertEqual(analyze.linear_ticks(0, 200_000), ((0, 200_000), [0, 50_000, 100_000, 150_000, 200_000]))
        domain, ticks = analyze.linear_ticks(0, 300_000)
        self.assertEqual(domain, (0, 300_000))
        self.assertEqual(ticks[1], 50_000)
        self.assertEqual(analyze.linear_ticks(0, 100), ((0, 100), [0, 20, 40, 60, 80, 100]))
        domain, ticks = analyze.linear_ticks(0, 130_000)  # widened to a whole step
        self.assertEqual(domain, (0, 150_000))
        self.assertEqual(ticks, [0, 25_000, 50_000, 75_000, 100_000, 125_000, 150_000])
        self.assertEqual(analyze.linear_ticks(5, 5)[0], (5, 10))  # a single value still spans
        self.assertEqual(analyze.linear_ticks(0, 0.3)[1], [0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3])

    def test_log_ticks(self):
        self.assertEqual(analyze.log_ticks(0.07, 0.98), ((0.05, 1.0), [0.05, 0.1, 0.2, 0.5, 1.0]))
        self.assertEqual(analyze.log_ticks(0.1, 1.0), ((0.1, 1.0), [0.1, 0.2, 0.5, 1.0]))
        # Past three decades only powers of ten.
        self.assertEqual(analyze.log_ticks(0.07, 580), ((0.05, 1000.0), [0.1, 1.0, 10.0, 100.0, 1000.0]))
        # One value: widened to the next 1-2-5 step, so there are two ticks.
        domain, ticks = analyze.log_ticks(0.2, 0.2)
        self.assertEqual(domain, (0.2, 0.5))
        self.assertEqual(ticks, [0.2, 0.5])
        with self.assertRaises(ValueError):
            analyze.log_ticks(0, 1)

    def test_log_ticks_cover_the_values(self):
        for lo, hi in ((0.0001, 0.0003), (0.31, 0.33), (3, 7000), (1.5, 1.5), (99, 101)):
            (d0, d1), ticks = analyze.log_ticks(lo, hi)
            self.assertLessEqual(d0, lo)
            self.assertGreaterEqual(d1, hi)
            self.assertGreaterEqual(len(ticks), 2, (lo, hi))
            self.assertEqual(ticks, sorted(ticks))

    def test_percentile_axis(self):
        self.assertAlmostEqual(analyze.percentile_position("50"), math.log10(2))
        self.assertAlmostEqual(analyze.percentile_position("90"), 1)
        self.assertAlmostEqual(analyze.percentile_position("99"), 2)
        self.assertAlmostEqual(analyze.percentile_position("99.9"), 3)
        self.assertAlmostEqual(analyze.percentile_position("99.99"), 4)

    def test_formats(self):
        self.assertEqual(analyze.format_rate(100), "100")
        self.assertEqual(analyze.format_rate(25_000), "25k")
        self.assertEqual(analyze.format_rate(1_500), "1.5k")
        self.assertEqual(analyze.format_rate(1_000_000), "1M")
        self.assertEqual(analyze.format_number(0.05), "0.05")
        self.assertEqual(analyze.format_number(1000.0), "1000")
        self.assertEqual(analyze.format_number(2.5e-05), "0.000025")
        self.assertEqual(analyze.format_number(0.0), "0")
        self.assertEqual(analyze.cell(None), "")
        self.assertEqual(analyze.cell(True), "true")
        self.assertEqual(analyze.cell(0.1 + 0.2), "0.3")

    def test_render_chart_places_points_inside_the_plot(self):
        series = [
            analyze.Series("sozu", "sozu", 0, [analyze.Point(50_000, 0.3, 0.25, 0.4, tip="a < b"),
                                               analyze.Point(100_000, 0.5, hollow=True)]),
            analyze.Series("mystery", "mystery", 1, [analyze.Point(100_000, 0.2)]),
        ]  # fmt: skip
        (y0, y1), yt = analyze.log_ticks(0.2, 0.5)
        svg = analyze.render_chart(
            title="t & u", subtitle="s", flag="NOT A MEASUREMENT: smoke", x_label="x", y_label="y",
            x_scale=analyze.LinearScale((0, 100_000), analyze.X_RANGE),
            x_ticks=[(0, "0"), (100_000, "100k")],
            y_scale=analyze.LogScale((y0, y1), analyze.Y_RANGE),
            y_ticks=[(t, analyze.format_number(t)) for t in yt], series=series, notes=["n"],
        )  # fmt: skip
        root = ET.fromstring(svg)  # well-formed, text escaped
        ns = "{http://www.w3.org/2000/svg}"
        self.assertEqual(root.find(f"{ns}title").text, "t & u")
        texts = [t.text for t in root.iter(f"{ns}text")]
        self.assertIn("NOT A MEASUREMENT: smoke", texts)
        self.assertIn("100k", texts)
        squares = [r for r in root.iter(f"{ns}rect") if {"f-sozu", "c-sozu"} & set(r.get("class", "").split())]
        self.assertEqual(len(squares), 3)  # two points and the legend
        hollow = [r for r in squares if "hollow" in r.get("class")]
        self.assertEqual(len(hollow), 1)
        left, right = analyze.MARGIN["left"], analyze.WIDTH - analyze.MARGIN["right"]
        top, bottom = analyze.MARGIN["top"], analyze.HEIGHT - analyze.MARGIN["bottom"]
        for rect in squares[:2]:
            x = float(rect.get("x")) + float(rect.get("width")) / 2
            y = float(rect.get("y")) + float(rect.get("height")) / 2
            self.assertTrue(left <= x <= right and top <= y <= bottom, (x, y))
        self.assertEqual(squares[0].find(f"{ns}title").text, "a < b")
        self.assertIn('class="ln c-sozu"', svg)
        self.assertIn("c-other", svg)  # an unknown proxy gets the spare colour
        self.assertIn('stroke-dasharray="6 4"', svg)  # the second client is dashed
        self.assertEqual(svg.count('class="eb c-sozu"'), 1)  # one min-max bar
        self.assertIn("@media (prefers-color-scheme: dark)", svg)

    def test_marker_shapes(self):
        for shape, tag in (("circle", "circle"), ("square", "rect"), ("triangle", "polygon"), ("down", "polygon"),
                           ("diamond", "polygon")):  # fmt: skip
            element = ET.fromstring(analyze.marker(shape, 100, 50, "f-sozu mk", "tip"))
            self.assertEqual(element.tag, tag, shape)
            self.assertEqual(element.find("title").text, "tip")
            if tag == "polygon":
                points = [tuple(map(float, xy.split(","))) for xy in element.get("points").split()]
                xs, ys = [x for x, _ in points], [y for _, y in points]
                # Centred on the point, within 1.25 radius.
                self.assertAlmostEqual((min(xs) + max(xs)) / 2, 100, delta=0.1)
                self.assertLessEqual(max(abs(x - 100) for x in xs), 1.25 * 4.5 + 0.05)
                self.assertLessEqual(max(abs(y - 50) for y in ys), 1.25 * 4.5 + 0.05)
        self.assertEqual(ET.fromstring(analyze.marker("diamond", 1, 1, "c", "")).find("title"), None)
        self.assertEqual({analyze.SHAPES[p] for p in ("sozu", "haproxy", "nginx", "traefik", "baseline")},
                         {"square", "triangle", "diamond", "down", "circle"})  # fmt: skip


# --------------------------------------------------------------------------
# Synthetic result directories


def write_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


def make_run(root: Path, name: str, *, smoke: bool = False, plural: bool = True, legacy: bool = False) -> Path:
    """A run directory with run.json, as run.py writes it (``legacy``: before milestone 5)."""
    run_dir = root / name
    template = {"path": "configs/sozu.toml", "sha256": "7d69ecae9d5d37005cda"}
    meta: dict[str, object] = {
        "run_id": name, "status": "completed",
        "environment": {"cpu_model": "Test CPU", "kernel": "7.0", "governor": {"performance": "0-15"},
                        "boost": "off"},
    }  # fmt: skip
    if not legacy:
        meta.update(
            mode="smoke" if smoke else "measurement",
            usable_for_measurement=not smoke,
            not_usable_reasons=["smoke test: a functional check at a low rate, not a measurement"] if smoke else [],
            proxies={"baseline": {"kind": "none"},
                     "sozu": {"kind": "native", "binary": {"version": "sozu 9", "sha256": "abcdef0123456789"},
                              **({"config_templates": [template]} if plural else {"config_template": template})}},
        )  # fmt: skip
    write_json(run_dir / "run.json", meta)
    return run_dir


def add_step(run_dir: Path, index: int, *, proxy: str = "baseline", rate: int = 100, rep: int = 1,
             latencies_ms: list[float] | None = None, valid: bool = True, reasons: list[str] | None = None,
             plural: bool = True, client: str = "oha", status: str = "completed", csv_rows: bool = True,
             compare: dict | None = None, warmup: int = 1, duration: int = 3,
             legacy: bool = False, rows_window: int | None = None) -> Path:  # fmt: skip
    name = f"{index:03d}-{proxy}-1kib-c64-q{rate}-{client}"
    step_dir = run_dir / "steps" / name
    latencies_ms = latencies_ms or [0.1, 0.2, 0.3, 0.4]
    # Two warm-up rows of 50 ms and one after the deadline, which must not count.
    rows = [(0.1, 0.01, 0.05), (0.5, 0.01, 0.05)]
    spacing = (duration - warmup) / len(latencies_ms)
    rows += [(warmup + i * spacing, v / 2000, v / 1000) for i, v in enumerate(latencies_ms)]
    rows.append((duration + 0.001, 0.01, 0.05))
    in_window = sum(warmup <= start < duration for start, _, _ in rows) if rows_window is None else rows_window
    identity = {"name": proxy, "kind": "none"}
    if proxy == "sozu":
        rendered = {"path": "proxies/r1-sozu/sozu.toml", "sha256": "ef52", "template": "configs/sozu.toml",
                    "template_sha256": "7d69ecae9d5d37005cda"}  # fmt: skip
        identity = {"name": "sozu", "kind": "native", "binary": {"version": "sozu 9", "sha256": "abcdef0123456789"},
                    **({"configs": [rendered]} if plural else {"config": rendered})}  # fmt: skip
    meta: dict[str, object] = {
        "index": index, "proxy": proxy, "repetition": rep, "target_rate": rate, "connections": 64,
        "path": "/1kib", "keepalive": True, "duration_s": duration, "warmup_s": warmup,
        "csv": "oha.csv.gz", "status": status,
    }  # fmt: skip
    if not legacy:
        meta.update(client_name=client, client_tool="wrk2" if client == "wrk2" else "oha", proxy_identity=identity)
    if status == "completed" and not legacy:
        meta.update(
            valid=valid, invalid_reasons=reasons or ([] if valid else ["client_cpu"]),
            requests={"scheduled": rate * (duration - warmup), "rows_window": in_window, "shortfall": 0,
                      "achieved_rate": in_window / (duration - warmup), "status_all": {"200": len(rows)}},
            cpu={"client_percent": 1.0, "backend_percent": 0.5, "proxy_percent": 1.5 if proxy != "baseline" else None},
            checks={"correctness": {"value": {"rows": len(rows), "wrong_status": 0, "wrong_size": 0}}},
        )  # fmt: skip
    if status != "completed":
        meta["error"] = "boom"
    write_json(step_dir / "step.json", meta)
    if csv_rows and client != "wrk2":
        with gzip.open(step_dir / "oha.csv.gz", "wb") as f:
            f.writelines(csv_lines(rows))
    if compare is not None:
        write_json(step_dir / "compare.json", compare)
    return step_dir


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def hollow_markers(svg: str) -> int:
    """The markers drawn hollow (spread over the limit) in a chart."""
    return sum("hollow" in el.get("class", "").split() for el in ET.fromstring(svg).iter())


def run_main(*args: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        status = analyze.main(list(args))
    return status, out.getvalue(), err.getvalue()


class EndToEndTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_measurement_run(self):
        run_dir = make_run(self.root, "20260101T000000Z-abc")
        add_step(run_dir, 1, rate=100, latencies_ms=[0.1, 0.2, 0.3, 0.4])
        add_step(run_dir, 2, proxy="sozu", rate=100, latencies_ms=[0.5, 0.6, 0.7, 0.8])
        add_step(run_dir, 3, proxy="sozu", rate=100, rep=2, latencies_ms=[0.4, 0.6, 0.9, 1.0])
        add_step(run_dir, 4, proxy="sozu", rate=100, rep=3, latencies_ms=[5.0, 6.0], valid=False,
                 reasons=["client_cpu", "achieved_rate"])  # fmt: skip
        add_step(run_dir, 5, proxy="sozu", rate=200, latencies_ms=[0.9, 1.0])
        add_step(run_dir, 6, rate=200, client="wrk2")
        add_step(run_dir, 7, rate=200, status="failed")
        add_step(run_dir, 8, rate=300, csv_rows=False, rows_window=6_000_000, compare={
            "rows_window": 6_000_000, "latency_ms": {"p50": 0.2, "p90": 0.3, "p99": 0.4, "p99.9": 0.6, "p99.99": 0.9,
                                                     "max": 1.8}, "ttfb_ms": {"p50": 0.1, "p99": 0.2}})  # fmt: skip
        add_step(run_dir, 9, rate=400, csv_rows=False)
        status, out, err = run_main(str(run_dir))
        self.assertEqual(status, 0, err)
        self.assertIn("9 steps, 4 excluded", out)
        self.assertIn("001-baseline", err)  # progress on stderr

        steps = {r["step"]: r for r in read_csv(run_dir / "steps.csv")}
        self.assertEqual(list(read_csv(run_dir / "steps.csv")[0]), list(analyze.STEP_COLUMNS))
        first = steps["001-baseline-1kib-c64-q100-oha"]
        self.assertEqual([first[k] for k in ("count", "p50_ms", "p99_ms", "max_ms")], ["4", "0.2", "0.4", "0.4"])
        self.assertEqual(first["mean_ms"], "0.25")
        self.assertEqual(first["ttfb_p50_ms"], "0.1")
        self.assertEqual(first["source"], "csv")
        self.assertEqual(first["withheld"], "p99.9 needs 100000 measured requests, has 4; "
                                            "p99.99 needs 1000000 measured requests, has 4")  # fmt: skip
        self.assertEqual(first["status_counts"], "200:7")
        self.assertEqual(steps["002-sozu-1kib-c64-q100-oha"]["proxy_configs"], "configs/sozu.toml@7d69ecae9d5d")
        self.assertEqual(steps["002-sozu-1kib-c64-q100-oha"]["proxy_version"], "sozu 9 (sha256 abcdef012345)")
        self.assertEqual(steps["004-sozu-1kib-c64-q100-oha"]["excluded"], "invalid: client_cpu,achieved_rate")
        self.assertIn("not analysed: wrk2 step", steps["006-baseline-1kib-c64-q200-wrk2"]["excluded"])
        self.assertEqual(steps["007-baseline-1kib-c64-q200-oha"]["excluded"], "step failed: boom")
        compared = steps["008-baseline-1kib-c64-q300-oha"]
        self.assertEqual((compared["source"], compared["p99.9_ms"], compared["mean_ms"]), ("compare.json", "0.6", ""))
        self.assertIn("compare.py", compared["note"])
        self.assertIn("no oha.csv.gz and no compare.json", steps["009-baseline-1kib-c64-q400-oha"]["excluded"])

        summary = read_csv(run_dir / "summary.csv")
        self.assertEqual(list(summary[0]), list(analyze.SUMMARY_COLUMNS))
        by = {(r["proxy"], r["target_rate"]): r for r in summary}
        self.assertNotIn(("baseline", "200"), {k for k, r in by.items() if r["client"] == "wrk2"})
        sozu = by["sozu", "100"]
        self.assertEqual((sozu["steps"], sozu["valid_steps"]), ("3", "2"))
        self.assertEqual(sozu["excluded"], "r3 004-sozu-1kib-c64-q100-oha: invalid: client_cpu,achieved_rate")
        self.assertEqual((sozu["p99_ms_median"], sozu["p99_ms_min"], sozu["p99_ms_max"]), ("0.9", "0.8", "1"))
        self.assertEqual(sozu["p99_ms_spread_pct"], "22.2")
        # One worker: the busiest is the proxy's whole CPU (step.json before multi-worker runs has no max).
        self.assertEqual((sozu["proxy_cpu_percent_median"], sozu["proxy_cpu_percent_max_median"]), ("1.5", "1.5"))
        self.assertEqual(steps["002-sozu-1kib-c64-q100-oha"]["proxy_cpu_percent_max"], "1.5")
        self.assertEqual(first["proxy_cpu_percent_max"], "")
        self.assertEqual(sozu["spread_warning"], "true")
        self.assertEqual(sozu["p50_ms_minus_baseline"], "0.4")  # 0.6 − 0.2
        self.assertEqual(sozu["p99_ms_minus_baseline"], "0.5")
        self.assertEqual(by["sozu", "200"]["p99_ms_minus_baseline"], "")  # the baseline at 200 failed
        self.assertEqual(by["baseline", "200"]["valid_steps"], "0")
        self.assertEqual(by["baseline", "300"]["p99.9_ms_median"], "0.6")
        self.assertEqual(by["baseline", "300"]["source"], "compare.json")

        report = json.loads((run_dir / "analysis.json").read_text())
        self.assertIs(report["usable_for_measurement"], True)
        self.assertEqual(report["proxies"]["sozu"]["config_templates"][0]["path"], "configs/sozu.toml")
        self.assertIn("006-baseline-1kib-c64-q200-wrk2", report["steps_excluded"])
        charts = sorted(p.name for p in (run_dir / "charts").iterdir())
        self.assertEqual(charts, report["charts"])
        self.assertIn("rate-p99-1kib-c64.svg", charts)
        self.assertIn("rate-p99.9-1kib-c64.svg", charts)  # the compare.json step has a p99.9
        self.assertIn("spectrum-1kib-c64-q100.svg", charts)
        self.assertNotIn("spectrum-1kib-c64-q400.svg", charts)  # nothing valid to draw
        p99 = (run_dir / "charts" / "rate-p99-1kib-c64.svg").read_text()
        words = " ".join(t.text for t in ET.fromstring(p99).iter("{http://www.w3.org/2000/svg}text"))
        self.assertNotIn("NOT A MEASUREMENT", p99)
        self.assertIn("Not plotted (no valid step, or p99 withheld): baseline at 200, baseline at 400.", words)
        # The invalid repetition (5 to 6 ms) is neither a point nor in the bars.
        self.assertIn("sozu (oha), 100 req/s: p99 0.9 ms (min 0.8, max 1.0), 2 of 3 repetitions valid", p99)
        self.assertNotIn("max 6", p99)
        # The §6 warning on the chart: sozu at 100 req/s (p99 spread 22.2%) is the one hollow marker;
        # its p50 has no spread, so the p50 chart has none.
        self.assertEqual(hollow_markers(p99), 1)
        self.assertEqual(hollow_markers((run_dir / "charts" / "rate-p50-1kib-c64.svg").read_text()), 0)

        # A second analysis replaces the charts it wrote.
        (run_dir / "charts" / "rate-p99-stale.svg").write_text("<svg/>")
        self.assertEqual(run_main(str(run_dir))[0], 0)
        self.assertFalse((run_dir / "charts" / "rate-p99-stale.svg").exists())

    def test_smoke_run_with_singular_identity_keys(self):
        run_dir = make_run(self.root, "20260101T000000Z-abc-dirty", smoke=True, plural=False)
        add_step(run_dir, 1, warmup=0)
        add_step(run_dir, 2, proxy="sozu", plural=False, warmup=0)
        out_dir = self.root / "out"
        status, out, _ = run_main("--out", str(out_dir), str(run_dir))
        self.assertEqual(status, 0)
        self.assertIn("NOT USABLE FOR MEASUREMENT: smoke test", out)
        self.assertFalse((run_dir / "summary.csv").exists())
        summary = read_csv(out_dir / "summary.csv")
        self.assertEqual({r["usable_for_measurement"] for r in summary}, {"false"})
        self.assertEqual(summary[1]["proxy_configs"], "configs/sozu.toml@7d69ecae9d5d")
        steps = read_csv(out_dir / "steps.csv")
        self.assertEqual(steps[0]["count"], "6")  # warm-up 0: only the row after the deadline is dropped
        report = json.loads((out_dir / "analysis.json").read_text())
        self.assertIs(report["usable_for_measurement"], False)
        self.assertEqual(report["proxies"]["sozu"]["config_templates"][0]["sha256"], "7d69ecae9d5d37005cda")
        for chart in (out_dir / "charts").iterdir():
            svg = chart.read_text()
            self.assertIn("[NOT A MEASUREMENT]", svg)
            self.assertIn("NOT A MEASUREMENT: smoke test", svg)

    def test_legacy_run_is_inferred_and_flagged(self):
        run_dir = make_run(self.root, "20251231T000000Z-old", legacy=True)
        meta = json.loads((run_dir / "run.json").read_text())
        meta["environment"]["governor"] = {"powersave": "0-15"}
        meta["client"] = {"tool": "oha"}
        write_json(run_dir / "run.json", meta)
        add_step(run_dir, 1, legacy=True)
        status, out, _ = run_main(str(run_dir))
        self.assertEqual(status, 0)
        self.assertIn("NOT USABLE FOR MEASUREMENT: CPU governor not 'performance' everywhere: powersave on 0-15", out)
        self.assertIn("note: run.json predates usable_for_measurement", out)
        (step,) = read_csv(run_dir / "steps.csv")
        self.assertEqual(step["client"], "oha")
        self.assertIn("unchecked", step["excluded"])
        self.assertEqual(step["count"], "4")  # analysed, but not in the curves

    def test_load_run_flags(self):
        run_dir = make_run(self.root, "r", legacy=True)
        meta = json.loads((run_dir / "run.json").read_text())
        del meta["environment"]["governor"]
        meta.update(status="failed", error="wrk2 latency distribution has no p50")
        write_json(run_dir / "run.json", meta)
        info = analyze.load_run(run_dir)
        self.assertFalse(info.usable)
        self.assertEqual(info.not_usable_reasons, ["CPU governor not recorded"])
        self.assertIn("run status 'failed': wrk2 latency distribution has no p50", info.notes)
        (run_dir / "run.json").write_text("{")
        with self.assertRaisesRegex(analyze.AnalysisError, "cannot read run.json"):
            analyze.load_run(run_dir)
        self.assertEqual(run_main(str(run_dir))[0], 1)

    def test_rows_disagreeing_with_step_json_exclude_the_step(self):
        run_dir = make_run(self.root, "r")
        step_dir = add_step(run_dir, 1)
        meta = json.loads((step_dir / "step.json").read_text())
        meta["requests"]["rows_window"] = 5
        write_json(step_dir / "step.json", meta)
        add_step(run_dir, 2, rate=200)
        (step_dir.parent / "003-broken").mkdir()
        (step_dir.parent / "003-broken" / "step.json").write_text("{")
        self.assertEqual(run_main(str(run_dir))[0], 0)
        steps = {r["step"]: r for r in read_csv(run_dir / "steps.csv")}
        self.assertEqual(steps[step_dir.name]["excluded"], "not analysed: 4 rows in the window (csv), step.json says 5")
        self.assertIn("unreadable step.json", steps["003-broken"]["excluded"])

    def test_damaged_inputs_exclude_the_step_not_the_run(self):
        run_dir = make_run(self.root, "r")
        damaged = add_step(run_dir, 1)
        data = bytearray(gzip.compress(b"".join(csv_lines([(1.0 + i / 1000, 0.0001, 0.0002) for i in range(2000)]))))
        data[10] = 0b111  # the first deflate block, after the 10-byte gzip header: reserved type 3, zlib.error
        (damaged / "oha.csv.gz").write_bytes(bytes(data))
        nulled = add_step(run_dir, 2, csv_rows=False, compare={"rows_window": None, "latency_ms": {"p50": 0.2}})
        listed = add_step(run_dir, 3, csv_rows=False, compare=[1, 2])
        add_step(run_dir, 4, rate=200)
        (run_dir / "steps" / "005-list").mkdir()
        write_json(run_dir / "steps" / "005-list" / "step.json", [1, 2])
        later = make_run(self.root, "later")
        add_step(later, 1)
        status, out, err = run_main(str(run_dir), str(later))
        self.assertEqual(status, 0, err)
        self.assertEqual(out.count(" steps, "), 2)  # the run after it is analysed too
        steps = {r["step"]: r for r in read_csv(run_dir / "steps.csv")}
        self.assertIn("not analysed: error(", steps[damaged.name]["excluded"])
        self.assertIn("not analysed: TypeError(", steps[nulled.name]["excluded"])
        self.assertIn("not analysed: TypeError(", steps[listed.name]["excluded"])
        self.assertEqual(steps["004-baseline-1kib-c64-q200-oha"]["excluded"], "")
        self.assertIn("unreadable step.json", steps["005-list"]["excluded"])
        self.assertIn("not an object", steps["005-list"]["excluded"])

    def test_directory_of_runs_and_out(self):
        holder = self.root / "server"
        for name in ("20260101T000000Z-a", "20260101T000100Z-b"):
            add_step(make_run(holder, name), 1)
        (holder / "report.txt").write_text("not a run")
        out_dir = self.root / "out"
        status, out, _ = run_main("--out", str(out_dir), str(holder))
        self.assertEqual(status, 0)
        self.assertEqual(out.count(" steps, "), 2)
        for name in ("20260101T000000Z-a", "20260101T000100Z-b"):
            self.assertTrue((out_dir / name / "summary.csv").exists())

    def test_errors(self):
        status, _, err = run_main(str(self.root))
        self.assertEqual(status, 2)
        self.assertIn("no run.json, and no run directory in it", err)
        make_run(self.root, "empty")
        status, _, err = run_main(str(self.root / "empty"))
        self.assertEqual(status, 1)
        self.assertIn("no steps", err)


if __name__ == "__main__":
    unittest.main()


# The latency trace: a worker started 500 s before it dumped, at wall clock
# 1,000 s; oha launched at its tick 100 s, was seen 0.5 s later.
TICK_NS, WALL_NS = 500 * 10**9, 1000 * 10**9
LAUNCHED_TICK, SEEN_TICK = 100 * 10**9, 100 * 10**9 + 5 * 10**8


def to_wall(tick: int) -> int:
    return WALL_NS - TICK_NS + tick


def traced_marks(start: int, cells: Sequence[int] = (1, 2, 3, 4, 5, 6, 7, 8, 9, 10), wait: int = 1) -> list[int]:
    """The twelve marks of a request whose first epoll_wait returned at ``start``, with these cells (ns)."""
    marks = [start - wait, start]
    for value in cells:
        marks.append(marks[-1] + value)
    return marks


def dump_bytes(records: Sequence[tuple[int, Sequence[int]]], **header: object) -> bytes:
    """A dump as Sōzu writes it, from (session, marks) records."""
    fields = {
        "format": 1, "record_words": 15, "marks": list(analyze.TRACE_MARKS), "records": len(records), "dropped": 0,
        "activities": ["idle", "dispatch", "other", "metrics"], "loop_ns": [4000, 2000, 600, 400],
        "busy_buckets": [0] * 10 + [len(records) * 2] + [0] * 53, "tick_ns": TICK_NS, "wall_ns": WALL_NS,
        **header,
    }  # fmt: skip
    words = array("Q")
    for session, marks in records:
        words.extend([session, 7, 9, *marks])
    if sys.byteorder == "big":
        words.byteswap()
    return json.dumps(fields).encode() + b"\n" + words.tobytes()


def window_of_cells(cells: dict[str, array]) -> analyze.TraceWindow:
    """A trace window from its cells: the aggregates' spans are their sums, record i's ids are (i, 0, i)."""
    n = len(cells[analyze.CELL_NAMES[0]])
    total = array("q", (sum(cells[name][i] for name in analyze.CELL_NAMES) for i in range(n)))
    waiting = array("q", (cells["upstream/running"][i] + cells["upstream/sleeping"][i] for i in range(n)))
    return analyze.TraceWindow(cells, total, waiting, array("Q", [w for i in range(n) for w in (i, 0, i)]))


class TraceTest(unittest.TestCase):
    WINDOW = (to_wall(SEEN_TICK + 10**9), to_wall(SEEN_TICK + 3 * 10**9))

    def dump(self, records, **header) -> analyze.TraceDump:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "latency-1.bin"
            path.write_bytes(dump_bytes(records, **header))
            return analyze.read_trace_dump(path)

    def test_read_dump(self):
        dump = self.dump([(1, traced_marks(10**9))])
        self.assertEqual((dump.records, dump.words[0], list(dump.words[3:6])), (1, 1, [10**9 - 1, 10**9, 10**9 + 1]))
        self.assertEqual(dump.positions, tuple(range(3, 15)))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "latency-1.bin"
            cases = {
                "marks": (dump_bytes([], marks=["a"]), "analyze.py needs"),
                "words": (dump_bytes([], record_words=16), "in 16 words"),
                "format": (dump_bytes([], format=2), "format 2"),
                "truncated": (dump_bytes([(1, traced_marks(10**9))])[:-8], "112 bytes of records"),
                "header": (b"{}", "no header line"),
            }
            for name, (data, message) in cases.items():
                with self.subTest(case=name):
                    path.write_bytes(data)
                    with self.assertRaisesRegex(analyze.AnalysisError, message):
                        analyze.read_trace_dump(path)

    def test_marks_are_found_by_name(self):
        # A later format's extra mark, outside the fixed order, moves the others.
        marks = list(analyze.TRACE_MARKS)
        names = [*marks[:1], "request_arrival", *marks[1:]]
        record = traced_marks(SEEN_TICK + 2 * 10**9)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "latency-1.bin"
            header = {"format": 1, "record_words": 16, "marks": names, "records": 1, "dropped": 0,
                      "tick_ns": TICK_NS, "wall_ns": WALL_NS}  # fmt: skip
            words = array("Q", [5, 7, 9, record[0], 42, *record[1:]])
            if sys.byteorder == "big":
                words.byteswap()
            path.write_bytes(json.dumps(header).encode() + b"\n" + words.tobytes())
            dump = analyze.read_trace_dump(path)
        self.assertEqual(dump.positions, (3, *range(5, 16)))
        counts, window = analyze.trace_window(dump, to_wall(LAUNCHED_TICK), self.WINDOW)
        self.assertEqual((counts.window_records, list(window.cells["forward"])), (1, [10]))

    def test_records_are_counted_and_cut(self):
        in_window = SEEN_TICK + 2 * 10**9
        regular = traced_marks(in_window)
        records = [
            (1, traced_marks(LAUNCHED_TICK - 10**6)),  # a route check: before the step
            (2, traced_marks(SEEN_TICK + 10**8)),  # the warm-up: in the step, not the window
            (3, regular[:6] + [0] * 6),  # incomplete
            (4, regular[:5] + [regular[4] - 1] + regular[6:]),  # out of order
            (5, regular),
            (5, traced_marks(in_window + 100)),  # the same session: ``Ti`` is 45 ns
            (6, traced_marks(in_window + 1000)),
            (6, traced_marks(in_window + 1000 + 30)),  # ``Ti`` is negative: before the previous response_sent
            (7, traced_marks(SEEN_TICK + 3 * 10**9)),  # after the window
        ]
        counts, window = analyze.trace_window(self.dump(records), to_wall(LAUNCHED_TICK), self.WINDOW)
        self.assertEqual(counts, analyze.TraceCounts(before_step=1, step_records=8, incomplete=1, out_of_order=1,
                                                     window_records=4, negative_ti=1))  # fmt: skip
        self.assertEqual([list(window.cells[name]) for name in analyze.CELL_NAMES], [[k] * 4 for k in range(1, 11)])
        # The aggregates' spans are the cells' sums: 55 in all, 13 waiting on peers.
        self.assertEqual((list(window.total), list(window.waiting)), ([55] * 4, [13] * 4))
        self.assertEqual(list(window.ids[:3]), [5, 7, 9])

    def test_distribution(self):
        row = analyze.trace_distribution(list(range(1000, 101_000, 1000)))
        self.assertEqual((row["count"], row["mean_us"], row["p50_us"], row["p99_us"], row["max_us"]),
                         (100, 50.5, 50.0, 99.0, 100.0))  # fmt: skip
        self.assertNotIn("p99.9_us", row)  # 100 values: the tail is withheld, as in steps.csv
        self.assertIn("p99.9 needs 100000", row["withheld"])
        self.assertEqual(analyze.trace_distribution([]), {"count": 0, "withheld": ""})

    def test_quantities_carry_haproxy_names(self):
        cells = {name: array("q", [1000 * (k + 1)]) for k, name in enumerate(analyze.CELL_NAMES)}
        rows = {row["quantity"]: row for row in analyze.trace_quantities(window_of_cells(cells))}
        self.assertEqual(list(rows), [*analyze.CELL_NAMES, *analyze.TRACE_AGGREGATES, "TR", "Tr"])
        self.assertEqual({name: row["haproxy"] for name, row in rows.items() if row["haproxy"]},
                         {"route": "Tw", "connect": "Tc", "forward": "Td", "total": "Ta", "TR": "TR", "Tr": "Tr"})
        self.assertEqual((rows["total"]["mean_us"], rows["sozu_own"]["mean_us"], rows["waiting_on_peers"]["mean_us"]),
                         (55.0, 42.0, 13.0))  # fmt: skip
        # TR is the receive cells (1 + 2), Tr from send to the response head (5 + ... + 9).
        self.assertEqual((rows["TR"]["mean_us"], rows["Tr"]["mean_us"]), (3.0, 35.0))

    def slow_tail(self) -> analyze.TraceWindow:
        """1,000 records whose forward grows with their rank, the slowest 1% waiting on the backend."""
        cells = {name: array("q") for name in analyze.CELL_NAMES}
        for i in range(1000):
            slow = i >= 990
            for name in analyze.CELL_NAMES:
                cells[name].append(5000 if slow and name == "upstream/running" else 100 + (name == "forward") * i)
        return window_of_cells(cells)

    def test_bands_add_up_and_name_the_dominant_cell(self):
        window = self.slow_tail()
        order, ranges = analyze.band_ranges(window.total)
        bands = analyze.trace_bands(window, order, ranges)
        self.assertEqual([band["band"] for band in bands], ["<=p50", "p50-p90", "p90-p99", "p99-p99.9", ">p99.9"])
        self.assertEqual([band["count"] for band in bands], [500, 400, 90, 9, 1])
        for band in bands:
            parts = sum(band[f"{name}_us"] for name in analyze.CELL_NAMES)
            self.assertAlmostEqual(parts, band["total_mean_us"], places=2)
        self.assertEqual([band["dominant"] for band in bands],
                         ["forward", "forward", "forward", "upstream/running", "upstream/running"])
        # Ties of totals stay together, which can leave a band empty.
        flat = window_of_cells({name: array("q", [100] * 10) for name in analyze.CELL_NAMES})
        bands = analyze.trace_bands(flat, *analyze.band_ranges(flat.total))
        self.assertEqual([band["count"] for band in bands], [10, 0, 0, 0, 0])
        self.assertNotIn("dominant", bands[1])

    def test_exemplars(self):
        window = self.slow_tail()
        exemplars = analyze.trace_exemplars(window, *analyze.band_ranges(window.total))
        kinds = [row["kind"] for row in exemplars]
        # Three per band, but the one record above p99.9 only once; then the ten slowest.
        self.assertEqual(kinds, ["<=p50"] * 3 + ["p50-p90"] * 3 + ["p90-p99"] * 3 + ["p99-p99.9"] * 3
                         + [">p99.9"] + ["slowest"] * 10)  # fmt: skip
        slowest = [row["total_us"] for row in exemplars if row["kind"] == "slowest"]
        self.assertEqual(slowest, sorted(slowest, reverse=True))
        self.assertEqual(exemplars[-10]["request_id"], analyze.ulid(999))  # record i's request id is i
        self.assertEqual(exemplars[-10]["session"], f"{999:016x}")
        self.assertEqual(exemplars[0]["total_us"], analyze.us(window.total[83]))  # rank 83 of the lowest 500

    def test_ulid(self):
        self.assertEqual(analyze.ulid(0), "0" * 26)
        self.assertEqual(analyze.ulid(2**128 - 1), "7" + "Z" * 25)
        # Base 32, most significant digit first, in Crockford's alphabet.
        value = 0x0123_4567_89AB_CDEF_0011_2233_4455_6677
        text = analyze.ulid(value)
        self.assertEqual(len(text), 26)
        decoded = 0
        for char in text:
            decoded = decoded * 32 + "0123456789ABCDEFGHJKMNPQRSTVWXYZ".index(char)
        self.assertEqual(decoded, value)

    def test_queueing(self):
        cells = {"upstream/running": array("q", [30_000, 30_000, 50_000, 20_000]),
                 "upstream/sleeping": array("q", [9000, 6000, 1000, 1000])}
        self.assertEqual(analyze.trace_queueing(cells), {
            # The slept records' running + sleeping is the backend's time (and the wake-up): 37.5 µs.
            "slept_share": 0.5, "backend_slept_mean_us": 37.5, "waiting_awake_mean_us": 36.0,
            # Only the awake records' excess over it counts: 13.5 µs over four requests.
            "queueing_lower_bound_us": 3.375,
        })  # fmt: skip
        nobody_slept = {"upstream/running": array("q", [1]), "upstream/sleeping": array("q", [1])}
        self.assertNotIn("queueing_lower_bound_us", analyze.trace_queueing(nobody_slept))

    def test_forward(self):
        self.assertEqual(analyze.forward_slow_share([10] * 98 + [40, 41]), 0.01)
        self.assertEqual(analyze.forward_slow_share([10] * 90 + [400] * 10), 0.1)  # two passes for 10%
        self.assertIsNone(analyze.forward_slow_share([]))
        bins = analyze.forward_histogram([0, 1000, 1000, 1100, 4000])
        self.assertEqual(bins[0], (0, 1, 1))
        for low, high, _ in bins[1:]:
            self.assertLess(low, high)
        self.assertEqual([count for _, _, count in bins], [1, 2, 1, 1])

    def test_loop_per_request(self):
        header = {"records": 4, "activities": ["idle", "dispatch", "other", "metrics"],
                  "loop_ns": [4000, 2000, 600, 400], "busy_buckets": [1, 5, 0, 2]}  # fmt: skip
        self.assertEqual(analyze.loop_per_request([header]), {
            "idle_us_per_request": 1.0, "dispatch_us_per_request": 0.5, "other_us_per_request": 0.15,
            "metrics_us_per_request": 0.1, "turns_per_request": 2.0,
        })  # fmt: skip
        # Several workers: their loops' time and turns over all their records.
        other = {"records": 6, "activities": ["idle", "dispatch", "other", "metrics"],
                 "loop_ns": [6000, 3000, 400, 600], "busy_buckets": [0, 12]}  # fmt: skip
        self.assertEqual(analyze.loop_per_request([header, other]), {
            "idle_us_per_request": 1.0, "dispatch_us_per_request": 0.5, "other_us_per_request": 0.1,
            "metrics_us_per_request": 0.1, "turns_per_request": 2.0,
        })  # fmt: skip
        self.assertEqual(analyze.loop_per_request([{"records": 0, "activities": ["idle"], "loop_ns": [5]}]),
                         {"idle_us_per_request": None, "turns_per_request": None})

    def test_merge_windows(self):
        def window(n: int, value: int) -> analyze.TraceWindow:
            return window_of_cells({name: array("q", [value] * n) for name in analyze.CELL_NAMES})

        one = window(2, 100)
        self.assertIs(analyze.merge_windows([one], ["latency-1"]), one)
        merged = analyze.merge_windows([one, window(3, 200)], ["latency-1", "latency-2"])
        self.assertEqual((len(merged), list(merged.total)), (5, [1000] * 2 + [2000] * 3))
        self.assertEqual(list(merged.cells["forward"]), [100, 100, 200, 200, 200])
        self.assertEqual((list(merged.source), merged.sources), ([0, 0, 1, 1, 1], ("latency-1", "latency-2")))
        # Each record keeps its ids, and its worker names its session in the exemplars.
        self.assertEqual(list(merged.ids[6:9]), [0, 0, 0])
        exemplars = analyze.trace_exemplars(merged, *analyze.band_ranges(merged.total))
        self.assertEqual(exemplars[-1]["session"], f"latency-1:{0:016x}")  # the slowest last: the fastest
        self.assertEqual(exemplars[-5]["session"], f"latency-2:{2:016x}")
        counts = analyze.add_counts([analyze.TraceCounts(1, 2, 3, 4, 5, 6),
                                     analyze.TraceCounts(10, 20, 30, 40, 50, 60)])  # fmt: skip
        self.assertEqual(counts, analyze.TraceCounts(11, 22, 33, 44, 55, 66))
        self.assertEqual(analyze.trace_dump_paths({"dump": "p/latency-1.bin"}), ["p/latency-1.bin"])
        self.assertEqual(analyze.trace_dump_paths({"dumps": [{"dump": "p/a.bin"}, {"dump": "p/b.bin"}]}),
                         ["p/a.bin", "p/b.bin"])
        self.assertEqual(analyze.trace_dump_paths({"path": "latency-1.bin", "problems": ["no dump"]}), [])

    def test_trace_workers(self):
        # A worker that served nothing in the window: no share of it, no mean.
        empty = window_of_cells({name: array("q") for name in analyze.CELL_NAMES})
        busy = window_of_cells({name: array("q", [100, 300]) for name in analyze.CELL_NAMES})
        headers = [{"records": 3, "busy_buckets": [6]}, {"records": 0}]
        rows = analyze.trace_workers({"step": "s"}, ["p/latency-1.bin", "p/latency-2.bin"], headers,
                                     [analyze.TraceCounts(step_records=2), analyze.TraceCounts()], [busy, empty])
        self.assertEqual(rows, [
            {"step": "s", "dump": "p/latency-1.bin", "records": 3, "step_records": 2, "window_records": 2,
             "window_share": 1.0, "total_mean_us": 2.0, "turns_per_request": 2.0},
            {"step": "s", "dump": "p/latency-2.bin", "records": 0, "step_records": 0, "window_records": 0,
             "window_share": 0.0, "total_mean_us": None, "turns_per_request": None},
        ])  # fmt: skip
        rows = analyze.trace_workers({}, ["a", "b"], headers[1:] * 2, [analyze.TraceCounts()] * 2, [empty, empty])
        self.assertEqual([row["window_share"] for row in rows], [None, None])

    def test_runqueue_per_request(self):
        # 59 s of CPU window against 60 s of rows: 59,000 requests in the CPU window.
        cpu, requests = {"proxy_runqueue_wait_ns": 59_000_000, "window_s": [10, 69]}, {"rows_window": 60_000,
                                                                                       "window_s": [10, 70]}
        self.assertEqual(analyze.runqueue_per_request(cpu, requests), 1.0)
        self.assertIsNone(analyze.runqueue_per_request({**cpu, "proxy_runqueue_wait_ns": None}, requests))

    def test_checks(self):
        counts = analyze.TraceCounts(step_records=1000)
        self.assertEqual(analyze.trace_checks(counts, 1000, 0.0), [])
        for rows in (999, 1001, None):  # exactly one record per row
            self.assertEqual(analyze.trace_checks(counts, rows, None), ["record_count"])
        bad = analyze.TraceCounts(step_records=1000, incomplete=1, negative_ti=2)
        self.assertEqual(analyze.trace_checks(bad, 1000, 0.02),
                         ["irregular_records", "negative_ti", "forward_one_mode"])

    def traced_run(self, root: Path, dumps: dict[str, bytes], trace: dict, rows: int) -> tuple[Path, Path, dict]:
        """A run of a baseline step and a traced Sōzu step with these dumps (by name) and step.json trace record."""
        run_dir = make_run(root, "r")
        add_step(run_dir, 1, proxy="baseline", latencies_ms=[0.1, 0.1, 0.1, 0.1])
        step = add_step(run_dir, 2, proxy="sozu", latencies_ms=[0.2, 0.2, 0.2, 0.2])
        meta = json.loads((step / "step.json").read_text())
        instance = run_dir / "proxies" / "r1-sozu-s002"
        instance.mkdir(parents=True)
        for name, data in dumps.items():
            (instance / name).write_bytes(data)
        meta["requests"].update(rows=rows, window_s=[1, 3])
        meta["traced"] = True
        meta["checks"].update(trace_dump={"passed": True}, trace_page_faults={"passed": True})
        meta.update(client={"client_seen_wall_ns": to_wall(SEEN_TICK)}, client_launched_wall_ns=to_wall(LAUNCHED_TICK),
                    trace=trace)  # fmt: skip
        meta["cpu"].update(proxy_minor_faults=0, proxy_runqueue_wait_ns=3500, proxy_nonvoluntary_switches=1,
                           window_s=[1, 2])  # fmt: skip
        write_json(step / "step.json", meta)
        return run_dir, step, meta

    TRACE_FILES = ("trace.csv", "trace_cells.csv", "trace_bands.csv", "trace_exemplars.csv", "trace_forward.csv")

    def test_one_dump_in_a_list_is_the_same_analysis(self):
        # A step.json listing its one dump in `dumps` reads as one of before multi-worker runs.
        records = [(n, traced_marks(SEEN_TICK + 10**9 + n * 10**8, cells=(1000 + n,) * 10)) for n in range(7)]
        outputs = []
        for trace in ({"path": "latency-9.bin", "records": 7, "dropped": 0, "problems": [],
                       "dump": "proxies/r1-sozu-s002/latency-9.bin"},
                      {"records": 7, "dropped": 0, "problems": [], "dumps": [
                          {"path": "latency-9.bin", "records": 7, "dropped": 0, "problems": [],
                           "dump": "proxies/r1-sozu-s002/latency-9.bin"}]}):  # fmt: skip
            with tempfile.TemporaryDirectory() as tmp:
                run_dir, _, _ = self.traced_run(Path(tmp), {"latency-9.bin": dump_bytes(records)}, trace, 7)
                self.assertEqual(run_main(str(run_dir))[0], 0)
                outputs.append({name: (run_dir / name).read_text() for name in self.TRACE_FILES})
                self.assertFalse((run_dir / "trace_workers.csv").exists())  # one worker: no per-worker table
        self.assertEqual(outputs[0], outputs[1])

    def test_several_workers_dumps_are_merged(self):
        # Worker 9 started at the dump's usual tick; worker 10 50 s later, so its ticks are 50 s lower for the
        # same wall clock. Both number their sessions from 0: worker 10's session 0 starts before worker 9's
        # session 0 has answered, which is no negative `Ti`, since they are different sessions.
        later = 50 * 10**9
        first = [(n, traced_marks(SEEN_TICK + 10**9 + n * 10**8, cells=(1000,) * 10)) for n in range(4)]
        second = [(n, traced_marks(SEEN_TICK + 10**9 + 5000 + n * 10**8 - later, cells=(2000,) * 10))
                  for n in range(3)]  # fmt: skip
        dumps = {"latency-9.bin": dump_bytes(first), "latency-10.bin": dump_bytes(second, tick_ns=TICK_NS - later)}
        trace = {"records": 7, "dropped": 0, "problems": [], "dumps": [
            {"path": name, "records": n, "dropped": 0, "problems": [], "dump": f"proxies/r1-sozu-s002/{name}"}
            for name, n in (("latency-9.bin", 4), ("latency-10.bin", 3))]}  # fmt: skip
        with tempfile.TemporaryDirectory() as tmp:
            run_dir, step, meta = self.traced_run(Path(tmp), dumps, trace, 7)
            meta["cpu"].update(proxy_percent=3.0, proxy_percent_max=2.0)
            write_json(step / "step.json", meta)
            status, _, err = run_main(str(run_dir))
            self.assertEqual(status, 0, err)
            (row,) = read_csv(run_dir / "trace.csv")
            # Every worker's records, once: one per oha row, all in the window, every check passed.
            self.assertEqual((row["records"], row["step_records"], row["window_records"], row["negative_ti"],
                              row["failed_checks"], row["excluded"]), ("7", "7", "7", "0", "", ""))  # fmt: skip
            # Four records of 10 µs and three of 20 µs; 2 and 4 µs of them waiting on peers.
            self.assertEqual((row["total_mean_us"], row["sozu_own_mean_us"], row["waiting_on_peers_mean_us"]),
                             ("14.286", "11.429", "2.857"))  # fmt: skip
            # The loops' time and turns of both workers, over their 7 records: 8,000 ns idle, 14 turns.
            self.assertEqual((row["idle_us_per_request"], row["turns_per_request"]), ("1.143", "2"))
            cells = {r["quantity"]: r for r in read_csv(run_dir / "trace_cells.csv")}
            self.assertEqual((cells["total"]["count"], cells["total"]["p50_us"], cells["total"]["max_us"]),
                             ("7", "10", "20"))  # fmt: skip
            bands = read_csv(run_dir / "trace_bands.csv")
            self.assertEqual(sum(int(band["count"]) for band in bands), 7)
            sessions = {r["session"] for r in read_csv(run_dir / "trace_exemplars.csv")}
            self.assertLessEqual(sessions, {f"latency-{pid}:{n:016x}" for pid in (9, 10) for n in range(4)})
            self.assertIn(f"latency-10:{0:016x}", sessions)
            # One row per worker: how the trace saw the requests spread.
            workers = read_csv(run_dir / "trace_workers.csv")
            self.assertEqual(list(workers[0]), list(analyze.TRACE_WORKER_COLUMNS))
            self.assertEqual([(w["dump"], w["records"], w["step_records"], w["window_records"], w["window_share"],
                               w["total_mean_us"], w["turns_per_request"]) for w in workers], [
                ("proxies/r1-sozu-s002/latency-9.bin", "4", "4", "4", "0.5714", "10", "2"),
                ("proxies/r1-sozu-s002/latency-10.bin", "3", "3", "3", "0.4286", "20", "2"),
            ])  # fmt: skip
            # The proxy's CPU is the workers' sum, beside the busiest one's.
            sozu = [r for r in read_csv(run_dir / "steps.csv") if r["proxy"] == "sozu"]
            self.assertEqual((sozu[0]["proxy_cpu_percent"], sozu[0]["proxy_cpu_percent_max"]), ("3", "2"))
            # One worker's damaged dump excludes the traced step.
            (run_dir / "proxies" / "r1-sozu-s002" / "latency-10.bin").write_bytes(b"{}")
            self.assertEqual(run_main(str(run_dir))[0], 0)
            (row,) = read_csv(run_dir / "trace.csv")
            self.assertRegex(row["excluded"], "^not analysed: .*/latency-10.bin: no header line")

    def test_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            records = [(n, traced_marks(SEEN_TICK + 10**9 + n * 10**8, cells=(1000,) * 10)) for n in range(7)]
            run_dir, step, meta = self.traced_run(
                Path(tmp), {"latency-9.bin": dump_bytes(records)},
                {"path": "latency-9.bin", "records": 7, "dropped": 0, "problems": [],
                 "dump": "proxies/r1-sozu-s002/latency-9.bin"}, 7,
            )  # fmt: skip
            instance = run_dir / "proxies" / "r1-sozu-s002"
            status, out, err = run_main(str(run_dir))
            self.assertEqual(status, 0, err)
            (trace,) = read_csv(run_dir / "trace.csv")
            self.assertEqual((trace["step_records"], trace["window_records"], trace["failed_checks"],
                              trace["excluded"]), ("7", "7", "", ""))  # fmt: skip
            self.assertEqual((trace["total_mean_us"], trace["sozu_own_mean_us"], trace["waiting_on_peers_mean_us"]),
                             ("10", "8", "2"))  # fmt: skip
            # The client saw 100 µs more through Sōzu than direct; the trace accounts for 8 of them.
            self.assertEqual((trace["client_delta_us"], trace["residual_us"]), ("100", "92"))
            # 3.5 µs of run-queue wait over half the window's 4 rows.
            self.assertEqual((trace["turns_per_request"], trace["proxy_runqueue_wait_us_per_request"]), ("2", "1.75"))
            cells = read_csv(run_dir / "trace_cells.csv")
            self.assertEqual([row["quantity"] for row in cells],
                             [*analyze.CELL_NAMES, *analyze.TRACE_AGGREGATES, "TR", "Tr"])
            self.assertEqual(len(read_csv(run_dir / "trace_bands.csv")), 5)
            self.assertEqual(read_csv(run_dir / "trace_exemplars.csv")[-1]["kind"], "slowest")
            chart = (run_dir / "charts" / f"trace-{step.name}.svg").read_text()
            ET.fromstring(chart)  # well-formed
            report = json.loads((run_dir / "analysis.json").read_text())
            self.assertEqual((report["traced_steps"], report["traced_steps_excluded"]), (1, {}))
            # The traced step is diagnostic: never in the aggregates.
            sozu = [row for row in read_csv(run_dir / "steps.csv") if row["proxy"] == "sozu"]
            self.assertIn("traced", sozu[0]["excluded"])
            # A smoke step has no fault check; a failed dump check is reported.
            del meta["checks"]["trace_page_faults"]
            meta["checks"]["trace_dump"] = {"passed": False}
            write_json(step / "step.json", meta)
            self.assertEqual(run_main(str(run_dir))[0], 0)
            (trace,) = read_csv(run_dir / "trace.csv")
            self.assertEqual(trace["failed_checks"], "trace_dump")
            # A damaged dump excludes the traced step, not the run.
            (instance / "latency-9.bin").write_bytes(b"{}")
            status, _, err = run_main(str(run_dir))
            self.assertEqual(status, 0, err)
            (trace,) = read_csv(run_dir / "trace.csv")
            self.assertIn("not analysed", trace["excluded"])
