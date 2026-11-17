"""Unit tests of run.py's logic. Run from bench/latency: ``python3 -I -m unittest``."""

from __future__ import annotations

import contextlib
import datetime
import gzip
import hashlib
import io
import json
import os
import resource
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest import mock

import run
from run import BenchError, Core

# `lscpu -e` on the test bed of PLAN.md §3 (Ryzen 7 5800X3D, siblings n and
# n + 8), with the default columns and a locale that writes "3401,0000".
LSCPU_5800X3D = """\
CPU NODE SOCKET CORE L1d:L1i:L2:L3 ONLINE    MAXMHZ   MINMHZ       MHZ
  0    0      0    0 0:0:0:0          yes 3401,0000 553,1750 3284,7410
  1    0      0    1 1:1:1:0          yes 3401,0000 553,1750 3292,6060
  2    0      0    2 2:2:2:0          yes 3401,0000 553,1750 3299,8000
  3    0      0    3 3:3:3:0          yes 3401,0000 553,1750 3299,8560
  4    0      0    4 4:4:4:0          yes 3401,0000 553,1750 3297,3411
  5    0      0    5 5:5:5:0          yes 3401,0000 553,1750 3236,7600
  6    0      0    6 6:6:6:0          yes 3401,0000 553,1750 3295,2991
  7    0      0    7 7:7:7:0          yes 3401,0000 553,1750 3294,3220
  8    0      0    0 0:0:0:0          yes 3401,0000 553,1750 3289,3999
  9    0      0    1 1:1:1:0          yes 3401,0000 553,1750 3294,5991
 10    0      0    2 2:2:2:0          yes 3401,0000 553,1750 3296,2759
 11    0      0    3 3:3:3:0          yes 3401,0000 553,1750 3298,4341
 12    0      0    4 4:4:4:0          yes 3401,0000 553,1750 3298,2820
 13    0      0    5 5:5:5:0          yes 3401,0000 553,1750 3298,7910
 14    0      0    6 6:6:6:0          yes 3401,0000 553,1750 3299,8450
 15    0      0    7 7:7:7:0          yes 3401,0000 553,1750 3297,9709
"""


def lscpu(rows: list[tuple[int, int, int, str]], header: str = "CPU CORE SOCKET ONLINE") -> str:
    """``lscpu -e=CPU,CORE,SOCKET,ONLINE``-style text from (cpu, core, socket, online)."""
    return header + "\n" + "".join(f"{cpu} {core} {sock} {online}\n" for cpu, core, sock, online in rows)


def adjacent_siblings(cores: int) -> str:
    """A common Intel layout: CPUs 2n and 2n + 1 share core n."""
    return lscpu([(cpu, cpu // 2, 0, "yes") for cpu in range(2 * cores)])


def no_smt(cores: int) -> str:
    return lscpu([(cpu, cpu, 0, "yes") for cpu in range(cores)])


class ParseLscpuTest(unittest.TestCase):
    def test_test_bed(self):
        cores = run.parse_lscpu_e(LSCPU_5800X3D)
        self.assertEqual(cores, [Core(0, n, (n, n + 8)) for n in range(8)])

    def test_explicit_columns_in_any_order(self):
        text = "ONLINE CPU SOCKET CORE\nyes 0 0 0\nyes 1 0 0\nyes 2 0 1\nyes 3 0 1\n"
        self.assertEqual(run.parse_lscpu_e(text), [Core(0, 0, (0, 1)), Core(0, 1, (2, 3))])

    def test_adjacent_siblings(self):
        cores = run.parse_lscpu_e(adjacent_siblings(4))
        self.assertEqual([c.cpus for c in cores], [(0, 1), (2, 3), (4, 5), (6, 7)])

    def test_no_smt(self):
        self.assertEqual([c.cpus for c in run.parse_lscpu_e(no_smt(3))], [(0,), (1,), (2,)])

    def test_four_threads_per_core(self):
        text = lscpu([(cpu, cpu % 2, 0, "yes") for cpu in range(8)])
        self.assertEqual([c.cpus for c in run.parse_lscpu_e(text)], [(0, 2, 4, 6), (1, 3, 5, 7)])

    def test_core_ids_repeat_per_socket(self):
        # Two sockets, each numbering its cores from 0: (socket, core) is the key.
        text = lscpu([(0, 0, 0, "yes"), (1, 1, 0, "yes"), (2, 0, 1, "yes"), (3, 1, 1, "yes"),
                      (4, 0, 0, "yes"), (5, 1, 0, "yes"), (6, 0, 1, "yes"), (7, 1, 1, "yes")])
        self.assertEqual(
            run.parse_lscpu_e(text),
            [Core(0, 0, (0, 4)), Core(0, 1, (1, 5)), Core(1, 0, (2, 6)), Core(1, 1, (3, 7))],
        )

    def test_sparse_core_ids(self):
        text = lscpu([(0, 0, 0, "yes"), (1, 4, 0, "yes"), (2, 9, 0, "yes"), (3, 0, 0, "yes")])
        self.assertEqual(run.parse_lscpu_e(text), [Core(0, 0, (0, 3)), Core(0, 4, (1,)), Core(0, 9, (2,))])

    def test_offline_cpus_are_skipped(self):
        # CPU 3 (sibling of 1) is offline but still placed; CPUs 4 and 5 are
        # offline with no topology, as lscpu prints them.
        text = textwrap.dedent("""\
            CPU CORE SOCKET ONLINE
            0 0 0 yes
            1 1 0 yes
            2 0 0 yes
            3 1 0 no
            4 - - no
            5 - - no
            """)
        self.assertEqual(run.parse_lscpu_e(text), [Core(0, 0, (0, 2)), Core(0, 1, (1,))])

    def test_without_online_and_socket_columns(self):
        self.assertEqual(run.parse_lscpu_e("CPU CORE\n0 0\n1 0\n"), [Core(0, 0, (0, 1))])
        # Without an ONLINE column, an offline CPU shows only as "-".
        self.assertEqual(run.parse_lscpu_e("CPU CORE\n0 0\n1 -\n"), [Core(0, 0, (0,))])

    def test_cores_ordered_by_lowest_cpu(self):
        text = lscpu([(0, 5, 0, "yes"), (1, 2, 0, "yes"), (2, 5, 0, "yes"), (3, 2, 0, "yes")])
        self.assertEqual([c.core for c in run.parse_lscpu_e(text)], [5, 2])

    def test_errors(self):
        cases = {
            "": "printed nothing",
            "CPU SOCKET\n0 0\n": "no CORE column",
            "CORE SOCKET\n0 0\n": "no CPU column",
            "CPU CORE\n0\n": "unexpected lscpu -e row",
            "CPU CORE\n0 x\n": "unexpected lscpu -e row",
            "CPU CORE\n0 0\n0 1\n": "more than once",
            "CPU CORE ONLINE\n0 0 no\n": "no online CPU",
        }
        for text, message in cases.items():
            with self.subTest(text=text), self.assertRaisesRegex(BenchError, message):
                run.parse_lscpu_e(text)


class AllocateTest(unittest.TestCase):
    def test_test_bed(self):
        allocation = run.allocate(run.parse_lscpu_e(LSCPU_5800X3D))
        self.assertEqual(allocation.proxy, (1,))
        self.assertEqual(allocation.backend, (2, 3))
        self.assertEqual(allocation.client, (4, 5, 6))
        self.assertEqual(allocation.os, (0, 7, 8, 15))
        self.assertEqual(allocation.idle, (9, 10, 11, 12, 13, 14))
        self.assertEqual(
            allocation.as_dict(),
            {"proxy": "1", "backend": "2,3", "client": "4-6", "os": "0,7,8,15", "idle": "9-14"},
        )

    def test_every_cpu_has_exactly_one_role(self):
        layouts = [LSCPU_5800X3D, adjacent_siblings(8), no_smt(7), no_smt(12), adjacent_siblings(16)]
        for text in layouts:
            with self.subTest(text=text.splitlines()[1:3]):
                cores = run.parse_lscpu_e(text)
                allocation = run.allocate(cores)
                roles = [allocation.proxy, allocation.backend, allocation.client, allocation.os, allocation.idle]
                assigned = sorted(cpu for role in roles for cpu in role)
                self.assertEqual(assigned, sorted(cpu for c in cores for cpu in c.cpus))
                # A measured component never shares a core with anything busy.
                measured = set(allocation.proxy + allocation.backend + allocation.client)
                for core in cores:
                    if measured & set(core.cpus):
                        self.assertEqual(len(measured & set(core.cpus)), 1)
                        self.assertFalse(set(core.cpus) & set(allocation.os))

    def test_adjacent_siblings(self):
        allocation = run.allocate(run.parse_lscpu_e(adjacent_siblings(8)))
        self.assertEqual(allocation.proxy, (2,))
        self.assertEqual(allocation.backend, (4, 6))
        self.assertEqual(allocation.client, (8, 10, 12))
        self.assertEqual(allocation.os, (0, 1, 14, 15))
        self.assertEqual(allocation.idle, (3, 5, 7, 9, 11, 13))

    def test_no_smt_leaves_nothing_idle(self):
        allocation = run.allocate(run.parse_lscpu_e(no_smt(8)))
        self.assertEqual(allocation.idle, ())
        self.assertEqual(allocation.os, (0, 7))

    def test_minimum_and_too_few_cores(self):
        allocation = run.allocate(run.parse_lscpu_e(no_smt(7)))
        self.assertEqual(allocation.os, (0,))
        with self.assertRaisesRegex(BenchError, "6 physical cores online; PLAN.md §3 needs at least 7"):
            run.allocate(run.parse_lscpu_e(adjacent_siblings(6)))


class FormatCpuListTest(unittest.TestCase):
    def test_formats(self):
        cases = {
            (): "",
            (3,): "3",
            (2, 3): "2,3",
            (4, 5, 6): "4-6",
            (15, 0, 8, 7): "0,7,8,15",
            (1, 2, 3, 3, 5, 9, 10, 11, 12): "1-3,5,9-12",
        }
        for cpus, expected in cases.items():
            with self.subTest(cpus=cpus):
                self.assertEqual(run.format_cpu_list(cpus), expected)


def fake_sysfs(root: Path, files: dict[str, str]) -> Path:
    for rel, content in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content + "\n")
    return root


class FrequencyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_read_and_check_governors(self):
        sysfs = fake_sysfs(self.root, {
            "cpu0/cpufreq/scaling_governor": "performance",
            "cpu1/cpufreq/scaling_governor": "powersave",
        })
        governors = run.read_cpufreq(sysfs, [0, 1, 2], "scaling_governor")
        self.assertEqual(governors, {0: "performance", 1: "powersave", 2: None})
        self.assertEqual(
            run.check_governors(governors),
            ["cpu1: governor 'powersave', expected 'performance'",
             "cpu2: governor unreadable (no cpufreq?)"],
        )
        self.assertEqual(run.check_governors({0: "performance", 1: "performance"}), [])

    def test_summarize(self):
        self.assertEqual(run.summarize({0: "performance", 1: "performance"}), {"performance": "0,1"})
        self.assertEqual(
            run.summarize({0: "a", 1: "b", 2: "a", 3: None}), {"a": "0,2", "b": "1", "None": "3"}
        )

    def test_boost_global(self):
        for value, state in (("0", "off"), ("1", "on"), ("2", "unknown")):
            with self.subTest(value=value):
                sources = run.read_boost(fake_sysfs(self.root, {"cpufreq/boost": value}))
                self.assertEqual(sources, {"cpufreq/boost": value})
                self.assertEqual(run.boost_state(sources).state, state)

    def test_boost_per_policy_takes_precedence(self):
        sysfs = fake_sysfs(self.root, {
            "cpufreq/boost": "1",
            "cpufreq/policy0/boost": "0",
            "cpufreq/policy1/boost": "0",
        })
        boost = run.boost_state(run.read_boost(sysfs))
        self.assertEqual(boost.state, "off")
        self.assertEqual(set(boost.sources), {"cpufreq/boost", "cpufreq/policy0/boost", "cpufreq/policy1/boost"})

    def test_boost_mixed(self):
        sysfs = fake_sysfs(self.root, {"cpufreq/policy0/boost": "0", "cpufreq/policy1/boost": "1"})
        self.assertEqual(run.boost_state(run.read_boost(sysfs)).state, "mixed")

    def test_boost_intel_no_turbo_is_inverted(self):
        for value, state in (("1", "off"), ("0", "on"), ("x", "unknown")):
            with self.subTest(value=value):
                sysfs = fake_sysfs(self.root, {"intel_pstate/no_turbo": value})
                self.assertEqual(run.boost_state(run.read_boost(sysfs)).state, state)

    def test_boost_unknown(self):
        self.assertEqual(run.read_boost(self.root / "missing"), {})
        self.assertEqual(run.boost_state({}).state, "unknown")


class ParsersTest(unittest.TestCase):
    DIGEST = "sha256:" + "ab" * 32

    def test_images_lock(self):
        text = f"# comment\n\noha ghcr.io/hatoo/oha:1.17.0@{self.DIGEST}  # trailing\nx y@{self.DIGEST}\n"
        self.assertEqual(
            run.parse_images_lock(text),
            {"oha": f"ghcr.io/hatoo/oha:1.17.0@{self.DIGEST}", "x": f"y@{self.DIGEST}"},
        )

    def test_images_lock_errors(self):
        cases = {
            "oha ghcr.io/hatoo/oha:1.17.0\n": "not pinned",
            "oha ghcr.io/hatoo/oha@sha256:abc\n": "not pinned",
            "oha\n": "expected '<name> <reference>'",
            f"oha a@{self.DIGEST} extra\n": "expected",
            f"oha a@{self.DIGEST}\noha b@{self.DIGEST}\n": "line 2: 'oha' listed twice",
        }
        for text, message in cases.items():
            with self.subTest(text=text), self.assertRaisesRegex(BenchError, message):
                run.parse_images_lock(text)

    def test_repository_images_lock(self):
        images = run.parse_images_lock(run.IMAGES_LOCK.read_text())
        self.assertTrue(images["oha"].startswith("ghcr.io/hatoo/oha:1.17.0@sha256:"))

    def test_cpu_model(self):
        cpuinfo = "processor\t: 0\nmodel name\t: AMD Ryzen 7 5800X3D 8-Core Processor\nmodel name\t: other\n"
        self.assertEqual(run.parse_cpu_model(cpuinfo), "AMD Ryzen 7 5800X3D 8-Core Processor")
        self.assertIsNone(run.parse_cpu_model("processor : 0\n"))

    def test_listening(self):
        self.assertEqual(run.parse_listening("listening on 127.0.0.1:41233\n"), ("127.0.0.1", 41233))
        self.assertEqual(run.parse_listening("noise\nlistening on [::1]:8080\n"), ("::1", 8080))
        self.assertIsNone(run.parse_listening("listening on 127.0.0.1:"))  # line not complete yet
        self.assertIsNone(run.parse_listening(""))

    def test_plan_nofile(self):
        inf = resource.RLIM_INFINITY
        self.assertEqual(run.plan_nofile(1024, 524288, 17408), 17408)
        self.assertEqual(run.plan_nofile(1024, inf, 17408), 17408)
        self.assertEqual(run.plan_nofile(524288, 524288, 17408), 524288)
        self.assertEqual(run.plan_nofile(inf, inf, 17408), inf)
        with self.assertRaisesRegex(BenchError, "hard limit is 4096"):
            run.plan_nofile(1024, 4096, 17408)


class CpuAccountingTest(unittest.TestCase):
    CPU_STAT = textwrap.dedent("""\
        usage_usec 23355
        user_usec 12739
        system_usec 10615
        nice_usec 0
        core_sched.force_idle_usec 0
        nr_periods 0
        """)

    def test_cgroup_cpu_stat(self):
        stat = run.parse_cgroup_cpu_stat(self.CPU_STAT)
        self.assertEqual((stat["usage_usec"], stat["user_usec"], stat["system_usec"]), (23355, 12739, 10615))
        self.assertEqual(stat["core_sched.force_idle_usec"], 0)
        with self.assertRaisesRegex(BenchError, "no usage_usec"):
            run.parse_cgroup_cpu_stat("user_usec 1\nsystem_usec 2\n")

    def test_proc_cgroup(self):
        self.assertEqual(
            run.parse_proc_cgroup("0::/system.slice/docker-76a9.scope\n"), "/system.slice/docker-76a9.scope"
        )
        # Hybrid hierarchy: the v1 lines come first.
        self.assertEqual(run.parse_proc_cgroup("12:cpu,cpuacct:/docker/x\n1:name=systemd:/x\n0::/x.scope\n"),
                         "/x.scope")
        with self.assertRaisesRegex(BenchError, "no cgroup v2 entry"):
            run.parse_proc_cgroup("12:cpu,cpuacct:/docker/x\n")

    def test_proc_pid_stat(self):
        # A command name can hold spaces and parentheses; utime 250 and
        # stime 50 ticks at 100 Hz are 3 s.
        rest = " ".join(["S"] + ["0"] * 10 + ["250", "50"] + ["0"] * 30)
        self.assertEqual(run.parse_proc_pid_stat(f"1234 (a) b (c)) {rest}", 100), 3_000_000)
        self.assertEqual(run.parse_proc_pid_stat(f"1 (x) {rest}", 250), 1_200_000)
        for bad in ("", "1 (x) S 1 2", "1 x S"):
            with self.subTest(bad=bad), self.assertRaisesRegex(BenchError, "unexpected /proc/<pid>/stat"):
                run.parse_proc_pid_stat(bad, 100)

    def test_proc_pid_stat_of_this_process(self):
        text = Path("/proc/self/stat").read_text()
        self.assertGreaterEqual(run.parse_proc_pid_stat(text, os.sysconf("SC_CLK_TCK")), 0)

    def test_proc_stat_cpus_and_busy(self):
        before = run.parse_proc_stat_cpus(
            "cpu  9 9 9 9 9 0 0 0 0 0\n"
            "cpu0 100 0 50 800 50 0 0 0 0 0\n"
            "cpu1 10 0 0 990 0 0 0 0 0 0\n"
            "intr 1 2 3\nctxt 5\n"
        )
        self.assertEqual(before, {0: (150, 1000), 1: (10, 1000)})
        after = run.parse_proc_stat_cpus(
            "cpu0 150 0 75 1200 75 0 0 0 0 0\n"   # +75 busy of +500
            "cpu1 10 0 0 990 0 0 0 0 0 0\n"       # no tick at all
            "cpu2 1 0 0 1 0 0 0 0 0 0\n"          # only in one snapshot
        )
        self.assertEqual(run.host_cpu_busy(before, after), {"0": 15.0, "1": None})
        self.assertIn(0, run.parse_proc_stat_cpus(Path("/proc/stat").read_text()))
        with self.assertRaisesRegex(BenchError, "unexpected /proc/stat line"):
            run.parse_proc_stat_cpus("cpu0 1 2 3\n")

    def test_nofile_limit(self):
        limits = textwrap.dedent("""\
            Limit                     Soft Limit           Hard Limit           Units
            Max processes             unlimited            unlimited            processes
            Max open files            17408                17408                files
            """)
        self.assertEqual(run.parse_nofile_limit(limits), {"soft": "17408", "hard": "17408"})
        self.assertIsNone(run.parse_nofile_limit("Limit Soft Hard\n"))

    @staticmethod
    def samples(*rows: tuple) -> list[dict]:
        return [{"k": k, "t": t, "client_usage_usec": usage} for k, t, usage in rows]

    def test_window_cpu_percent(self):
        samples = self.samples((0, 0.0, 0), (10, 10.02, 1_000_000), (11, 11.0, 2_000_000),
                               (69, 69.03, 117_000_000))
        # 116 s of CPU over 59.01 s between the samples at 10 and 69.
        self.assertEqual(run.window_cpu_percent(samples, "client_usage_usec", 10, 69), 196.6)
        self.assertEqual(run.window_cpu_percent(samples, "client_usage_usec", 10, 11), 102.0)

    def test_window_cpu_percent_missing(self):
        samples = self.samples((10, 10.0, 0), (69, 69.0, 59_000_000))
        cases = {
            "end sample missing (oha exited early)": (samples[:1], "client_usage_usec", 10, 69),
            "start sample missing": (samples[1:], "client_usage_usec", 10, 69),
            "unknown key": (samples, "backend_usec", 10, 69),
            "empty window": (samples, "client_usage_usec", 69, 69),
            "backwards window": (samples, "client_usage_usec", 69, 10),
            "no time between the samples": (self.samples((10, 5.0, 0), (69, 5.0, 1)), "client_usage_usec", 10, 69),
            "unreadable value": (self.samples((10, 10.0, None), (69, 69.0, 1)), "client_usage_usec", 10, 69),
        }
        for label, args in cases.items():
            with self.subTest(label):
                self.assertIsNone(run.window_cpu_percent(*args))
        self.assertEqual(run.window_cpu_percent(samples, "client_usage_usec", 10, 69), 100.0)

    def test_cpu_window(self):
        self.assertEqual(run.cpu_window(10, 70), (10, 69))
        self.assertEqual(run.cpu_window(0, 2), (0, 1))
        self.assertEqual(run.cpu_window(0, 1), (0, 0))  # empty: nothing measurable

    def test_cpu_summary(self):
        record = {"samples": [
            {"k": 10, "t": 10.0, "client_usage_usec": 0, "client_user_usec": 0, "client_system_usec": 0,
             "backend_usec": 0},
            {"k": 69, "t": 69.0, "client_usage_usec": 118_000_000, "client_user_usec": 59_000_000,
             "client_system_usec": 59_000_000, "backend_usec": None},
        ], "host_cpu_busy_percent": {"4": 99.0}}
        self.assertEqual(run.cpu_summary(record, 10, 70), {
            "window_s": [10, 69], "client_percent": 200.0, "client_user_percent": 100.0,
            "client_system_percent": 100.0, "backend_percent": None, "host_cpu_busy_percent": {"4": 99.0},
        })


def csv_text(starts: list[float], status: str = "200", size: str = "1024") -> bytes:
    rows = "".join(f"{s},0.00001,0.0001,0.0002,0.0003,{size},{status}\n" for s in starts)
    return (run.OHA_CSV_HEADER + "\n" + rows).encode()


class CsvSummaryTest(unittest.TestCase):
    def test_counts_by_window(self):
        data = csv_text([0.5, 9.999, 10.0, 30.0, 69.9999, 70.0, 71.2])
        summary = run.summarize_csv([data], 10, 70)
        self.assertEqual(
            (summary.rows, summary.rows_warmup, summary.rows_window, summary.rows_after), (7, 2, 3, 2)
        )
        self.assertEqual((summary.status, summary.bytes), ({"200": 3}, {"1024": 3}))
        self.assertEqual((summary.first_start_s, summary.last_start_s), (0.5, 71.2))

    def test_chunks_split_anywhere(self):
        # oha's rows are counted the same whichever byte a chunk ends on,
        # CRLF line ends and a missing final newline included.
        data = csv_text([1.0, 11.0, 12.5]).replace(b"\n", b"\r\n").rstrip(b"\r\n")
        expected = run.summarize_csv([data], 10, 70)
        self.assertEqual((expected.rows, expected.rows_window), (3, 2))
        for cut in range(len(data) + 1):
            with self.subTest(cut=cut):
                self.assertEqual(run.summarize_csv([data[:cut], data[cut:]], 10, 70), expected)
        self.assertEqual(run.summarize_csv([bytes([b]) for b in data], 10, 70), expected)

    def test_status_and_size_are_counted_in_the_window_only(self):
        data = csv_text([1.0], "502", "0") + csv_text([20.0, 21.0], "200", "1024")[len(run.OHA_CSV_HEADER) + 1:]
        data += b"22.0,0,0,0,0,0,503\n"
        summary = run.summarize_csv([data], 10, 70)
        self.assertEqual(summary.status, {"200": 2, "503": 1})
        self.assertEqual(summary.bytes, {"1024": 2, "0": 1})

    def test_header_only(self):
        summary = run.summarize_csv([run.OHA_CSV_HEADER.encode() + b"\n"], 10, 70)
        self.assertEqual((summary.rows, summary.first_start_s, summary.last_start_s), (0, None, None))
        self.assertEqual(run.summarize_csv([run.OHA_CSV_HEADER.encode()], 10, 70).rows, 0)

    def test_errors(self):
        header = run.OHA_CSV_HEADER.encode() + b"\n"
        cases = {
            b"": "empty: no header",
            b"start,status\n1,200\n": "header is",
            b"request-start,DNS": "header is",
            header + b"1,2,3\n": "row 1 has 3 fields",
            header + b"0.1,0,0,0,0,1024,200\nx,0,0,0,0,1024,200\n": "row 2: bad request-start",
        }
        for data, message in cases.items():
            with self.subTest(data=data), self.assertRaisesRegex(BenchError, message):
                run.summarize_csv([data], 10, 70)

    def test_header_matches_the_pinned_oha(self):
        # oha 1.17.0, src/printer.rs `print_csv`; confirmed against the
        # pinned image in milestone 3 (CLIENT.md).
        self.assertEqual(run.OHA_CSV_HEADER.split(","), [
            "request-start", "DNS", "DNS+dialup", "Response-delay", "request-duration", "bytes", "status",
        ])


class RequestAccountingTest(unittest.TestCase):
    def summary(self, warmup: int, window: int, after: int = 0) -> run.CsvSummary:
        return run.CsvSummary(rows=warmup + window + after, rows_warmup=warmup, rows_window=window,
                              rows_after=after, status={"200": window}, bytes={"1024": window},
                              first_start_s=0.0, last_start_s=70.0)

    def test_on_target(self):
        acc = run.request_accounting(self.summary(200_000, 1_200_000), 20_000, 10, 70)
        self.assertEqual((acc["scheduled"], acc["shortfall"], acc["achieved_rate"]), (1_200_000, 0, 20_000.0))
        self.assertEqual((acc["window_s"], acc["rows"], acc["status"]), ([10, 70], 1_400_000, {"200": 1_200_000}))

    def test_shortfall(self):
        # Failed requests and requests never sent both lack a row.
        acc = run.request_accounting(self.summary(10, 1_188_000, 5), 20_000, 10, 70)
        self.assertEqual((acc["shortfall"], acc["achieved_rate"], acc["rows_after"]), (12_000, 19_800.0, 5))

    def test_catch_up_makes_a_negative_shortfall(self):
        acc = run.request_accounting(self.summary(0, 1_200_060), 20_000, 10, 70)
        self.assertEqual((acc["shortfall"], acc["achieved_rate"]), (-60, 20_001.0))

    def test_empty_window(self):
        with self.assertRaisesRegex(BenchError, "empty measured window"):
            run.request_accounting(self.summary(0, 0), 1, 10, 10)


class ClientChecksTest(unittest.TestCase):
    def verdicts(self, rate: int, achieved: float, cpu: float | None, cpus: int = 3) -> dict[str, bool]:
        return {name: check["passed"] for name, check in run.client_checks(rate, achieved, cpu, cpus).items()}

    def test_limits_of_plan_section_6(self):
        checks = run.client_checks(100_000, 99_000.0, 150.0, 3)
        self.assertEqual((checks["client_cpu"]["limit"], checks["achieved_rate"]["limit"]), (210.0, 99_000.0))
        self.assertEqual(run.client_checks(1, 1.0, 1.0, 4)["client_cpu"]["limit"], 280.0)
        self.assertEqual(checks["client_cpu"]["value"], 150.0)

    def test_boundaries(self):
        self.assertEqual(self.verdicts(100_000, 99_000.0, 209.9), {"client_cpu": True, "achieved_rate": True})
        # CPU must stay under the limit; the rate may sit exactly on it.
        self.assertEqual(self.verdicts(100_000, 98_999.9, 210.0), {"client_cpu": False, "achieved_rate": False})
        self.assertEqual(self.verdicts(100_000, 120_000.0, 0.0), {"client_cpu": True, "achieved_rate": True})

    def test_unmeasured_cpu_fails(self):
        self.assertEqual(self.verdicts(1000, 1000.0, None)["client_cpu"], False)

    def test_validity(self):
        self.assertEqual(run.validity(run.client_checks(1000, 1000.0, 10.0, 3)), (True, []))
        self.assertEqual(run.validity(run.client_checks(1000, 1.0, 10.0, 3)), (False, ["achieved_rate"]))
        self.assertEqual(run.validity(run.client_checks(1000, 1.0, None, 3)), (False, ["client_cpu", "achieved_rate"]))


class GzipCsvTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raw = Path(self.tmp.name) / "oha.csv"

    def test_gzips_counts_and_removes_the_raw_csv(self):
        # More than one read chunk, so the tee and the line split meet.
        data = csv_text([10 + i / 1000 for i in range(30_000)])
        self.assertGreater(len(data), 1 << 20)
        self.raw.write_bytes(data)
        packed, summary = run.gzip_and_summarize(self.raw, 10, 70)
        self.assertEqual(packed, self.raw.with_name("oha.csv.gz"))
        self.assertEqual(gzip.decompress(packed.read_bytes()), data)
        self.assertEqual((summary.rows, summary.rows_window), (30_000, 30_000))
        self.assertEqual(os.listdir(self.tmp.name), ["oha.csv.gz"])

    def test_unreadable_csv_is_kept(self):
        self.raw.write_bytes(b"not oha\n")
        with self.assertRaisesRegex(BenchError, "header is"):
            run.gzip_and_summarize(self.raw, 10, 70)
        self.assertEqual(os.listdir(self.tmp.name), ["oha.csv"])


class SampleStepTest(unittest.TestCase):
    def test_container_never_seen(self):
        proc = subprocess.Popen([sys.executable, "-I", "-c", "pass"])
        with mock.patch.object(run, "container_pid", return_value=None) as pid:
            record = run.sample_step(proc, "c", None, 0, 2, time.monotonic() + 30)
        self.assertEqual(record["error"], "the client container was never seen running")
        self.assertEqual((record["samples"], record["client_pid"]), ([], None))
        self.assertGreaterEqual(pid.call_count, 1)

    def test_sampling_stops_at_the_deadline(self):
        proc = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(30)"])
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        started = time.monotonic()
        with tempfile.TemporaryDirectory() as cgroups, \
                mock.patch.object(run, "CGROUP_ROOT", Path(cgroups)), \
                mock.patch.object(run, "container_pid", return_value=proc.pid):
            record = run.sample_step(proc, "c", proc.pid, 10, 70, time.monotonic() + 1.5)
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual([s["k"] for s in record["samples"]], [0, 1])
        self.assertIsNone(record["host_cpu_busy_percent"])  # the window was never reached
        self.assertIsNotNone(record["samples"][0]["backend_usec"])

    def test_host_busy_covers_the_window_not_the_warmup(self):
        # warm-up 1 s, duration 3 s: the window is [1, 2] s after the start.
        self.assertEqual(run.cpu_window(1, 3), (1, 2))
        proc = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(30)"])
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        seen: list[float] = []
        reads: list[float] = []
        snapshots = iter([{0: (100, 1000)}, {0: (150, 1100)}, {0: (0, 0)}])

        def container_pid(_name):
            seen.append(time.monotonic())
            return proc.pid

        def proc_stat(_text):
            reads.append(time.monotonic())
            return next(snapshots)

        with tempfile.TemporaryDirectory() as cgroups, \
                mock.patch.object(run, "CGROUP_ROOT", Path(cgroups)), \
                mock.patch.object(run, "container_pid", side_effect=container_pid), \
                mock.patch.object(run, "parse_proc_stat_cpus", side_effect=proc_stat):
            record = run.sample_step(proc, "c", None, 1, 3, time.monotonic() + 30)
        self.assertEqual([s["k"] for s in record["samples"]], [0, 1, 2])
        # Read at the window's two ends only: the first a second after the
        # start, not at the start (which would fold the warm-up in).
        self.assertEqual(len(reads), 2)
        self.assertGreaterEqual(reads[0] - seen[-1], 0.9)
        self.assertGreaterEqual(reads[1] - reads[0], 0.9)
        self.assertEqual(record["host_cpu_busy_percent"], {"0": 50.0})

    def test_without_backend_and_with_unreadable_files(self):
        proc = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(30)"])
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        with tempfile.TemporaryDirectory() as tmp:
            # A cpu.stat that is there but not one: recorded as missing.
            stat = Path(tmp) / run.parse_proc_cgroup(Path(f"/proc/{proc.pid}/cgroup").read_text()).lstrip("/")
            stat.mkdir(parents=True)
            (stat / "cpu.stat").write_text("garbage\n")
            with mock.patch.object(run, "CGROUP_ROOT", Path(tmp)), \
                    mock.patch.object(run, "container_pid", return_value=proc.pid):
                record = run.sample_step(proc, "c", None, 0, 2, time.monotonic() + 0.5)
        self.assertEqual(record["samples"], [{"k": 0, "t": record["samples"][0]["t"], "client_usage_usec": None,
                                             "client_user_usec": None, "client_system_usec": None,
                                             "backend_usec": None}])
        self.assertEqual(record["client_cgroup"], str(stat))

    def test_read_parsed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cpu.stat"
            self.assertIsNone(run.read_parsed(path, run.parse_cgroup_cpu_stat))  # missing
            path.write_text("usage_usec 1\n")
            self.assertIsNone(run.read_parsed(path, run.parse_cgroup_cpu_stat))  # unexpected
            path.write_text("usage_usec 1\nuser_usec 1\nsystem_usec 0\n")
            self.assertEqual(run.read_parsed(path, run.parse_cgroup_cpu_stat)["usage_usec"], 1)

    def test_container_pid(self):
        def inspect(stdout: str, code: int = 0):
            return mock.patch.object(run.subprocess, "run", return_value=subprocess.CompletedProcess([], code, stdout))

        for stdout, code, expected in (("1234\n", 0, 1234), ("0\n", 0, None), ("", 1, None), ("x", 0, None)):
            with self.subTest(stdout=stdout, code=code), inspect(stdout, code):
                self.assertEqual(run.container_pid("c"), expected)
        with mock.patch.object(run.subprocess, "run", side_effect=OSError("no docker")):
            self.assertIsNone(run.container_pid("c"))


class ResultDirTest(unittest.TestCase):
    MOMENT = datetime.datetime(2026, 11, 17, 10, 30, 5, 123, tzinfo=datetime.timezone.utc)

    def test_run_id(self):
        sha = "e18de53f0123456789abcdef0123456789abcdef"
        self.assertEqual(run.make_run_id(self.MOMENT, sha, False), "20261117T103005Z-e18de53f")
        self.assertEqual(run.make_run_id(self.MOMENT, sha, True), "20261117T103005Z-e18de53f-dirty")
        local = self.MOMENT.astimezone(datetime.timezone(datetime.timedelta(hours=2)))
        self.assertEqual(run.make_run_id(local, sha, False), "20261117T103005Z-e18de53f")

    def test_create_run_dir_never_reuses_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "results"
            made = [run.create_run_dir(root, "id").name for _ in range(3)]
            self.assertEqual(made, ["id", "id-2", "id-3"])

    def test_step_dir_name(self):
        self.assertEqual(run.step_dir_name(1, "baseline", "/1kib", 64, 20000), "001-baseline-1kib-c64-q20000")
        self.assertEqual(run.step_dir_name(120, "sozu", "/", 16384, 5), "120-sozu-root-c16384-q5")

    def test_write_json_leaves_no_temporary(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "run.json"
            run.write_json(path, {"a": 1})
            run.write_json(path, {"a": 2})
            self.assertEqual(json.loads(path.read_text()), {"a": 2})
            self.assertEqual(os.listdir(tmp), ["run.json"])


class CommandsTest(unittest.TestCase):
    def test_oha_args_follow_plan_section_4(self):
        self.assertEqual(
            run.oha_args("http://127.0.0.1:1/1kib", 20000, 64, 70, 3),
            "-z 70s -w -c 64 -q 20000 --latency-correction --worker-threads 3 --no-tui --output-format csv"
            " http://127.0.0.1:1/1kib".split(),
        )
        self.assertEqual(run.oha_args("u", 1, 2, 3, 4, keepalive=False)[-2:], ["--disable-keepalive", "u"])

    def test_docker_run(self):
        self.assertEqual(
            run.docker_run_command("img@sha256:x", [6, 4, 5], "n", ["-z", "1s"]),
            "docker run --rm --name n --log-driver none --network host --cpuset-cpus 4-6"
            " --ulimit nofile=17408:17408 img@sha256:x -z 1s".split(),
        )
        # Enough descriptors for S2's largest step (PLAN.md §4).
        self.assertGreater(run.NOFILE_REQUIRED, 16_384)

    def test_backend(self):
        self.assertEqual(
            run.backend_command(Path("/b"), [2, 3], 2),
            "taskset -c 2,3 /b --listen 127.0.0.1:0 --threads 2".split(),
        )

    def test_recorder_output(self):
        recorder = run.Recorder()
        self.assertEqual(recorder.output([sys.executable, "-c", "print('hi')"], "probe"), "hi\n")
        self.assertEqual(recorder.commands[0]["purpose"], "probe")
        self.assertEqual(recorder.commands[0]["argv"][-1], "print('hi')")
        with self.assertRaisesRegex(BenchError, r"failed \(3\): oops"):
            recorder.output([sys.executable, "-c", "import sys; sys.stderr.write('oops'); sys.exit(3)"], "x")
        with self.assertRaisesRegex(BenchError, "no-such-binary"):
            recorder.output(["/no-such-binary"], "x")
        with self.assertRaisesRegex(BenchError, "no-such-binary"):
            recorder.popen(["/no-such-binary"], "x")
        self.assertEqual(recorder.commands[-1]["argv"], ["/no-such-binary"])

    def test_parse_args(self):
        args = run.parse_args(["--rate", "20000"])
        self.assertEqual((args.proxy, args.rate, args.connections, args.path, args.duration, args.warmup),
                         ("baseline", [20000], 64, "/1kib", 70, 10))
        args = run.parse_args(["--rate", "1000", "2000", "--duration", "20", "--warmup", "0"])
        self.assertEqual((args.rate, args.duration, args.warmup), ([1000, 2000], 20, 0))
        bads = (
            ["--rate", "0"], [], ["--rate"], ["--rate", "1", "--proxy", "sozu"], ["--rate", "1", "--path", "/x"],
            ["--rate", "1", "--duration", "10"],  # no measured window after the 10 s warm-up
            ["--rate", "1", "--duration", "5", "--warmup", "5"],
            ["--rate", "1", "--warmup", "-1"],
        )
        with mock.patch("sys.stderr"):
            for bad in bads:
                with self.subTest(argv=bad), self.assertRaises(SystemExit):
                    run.parse_args(bad)


class SignalsTest(unittest.TestCase):
    def test_signals_deferred_until_cleanup_is_done(self):
        done = []
        with self.assertRaises(KeyboardInterrupt):
            with run.signals_deferred():
                os.kill(os.getpid(), signal.SIGINT)
                done.append("cleanup")
        self.assertEqual(done, ["cleanup"])

    def test_children_spawned_while_deferred_get_the_signals_back(self):
        # A blocked mask survives exec: without the child's unblock, the
        # backend would ignore the SIGTERM that stops it.
        with run.signals_deferred():
            proc = run.Recorder().popen(
                [sys.executable, "-I", "-c", "print(open('/proc/self/status').read())"],
                "x", stdout=subprocess.PIPE, text=True,
            )
        out, _ = proc.communicate(timeout=10)
        mask = int(next(line.split()[1] for line in out.splitlines() if line.startswith("SigBlk:")), 16)
        for signum in run.HELD_SIGNALS:
            self.assertFalse(mask & (1 << (signum - 1)), signal.Signals(signum).name)


@contextlib.contextmanager
def interrupt_after_first_spawn():
    """Delivers SIGINT right after the first fork, before Popen returns."""
    real_popen = subprocess.Popen
    fired = []

    def popen(*args, **kwargs):
        proc = real_popen(*args, **kwargs)
        if not fired:
            fired.append(proc)
            os.kill(os.getpid(), signal.SIGINT)
        return proc

    with mock.patch.object(subprocess, "Popen", popen):
        yield fired


def write_script(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable} -I\n" + textwrap.dedent(body))
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


FAKE_BACKEND = """\
import socket, sys, time
mode = sys.argv[0].rsplit("-", 1)[-1]
if mode == "crash":
    print("cannot listen", file=sys.stderr)
    sys.exit(1)
if mode == "silent":
    time.sleep(60)
server = socket.create_server(("127.0.0.1", 0))
print(f"listening on 127.0.0.1:{server.getsockname()[1]}", flush=True)
if mode == "dies":
    time.sleep(0.2)
    sys.exit(3)
while True:
    server.accept()[0].close()
"""


class BackendTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.cpus = sorted(os.sched_getaffinity(0))[:1]

    def backend(self, mode: str) -> run.Backend:
        binary = write_script(self.dir / f"backend-{mode}", FAKE_BACKEND)
        return run.Backend(run.Recorder(), binary, self.cpus, self.dir / f"{mode}.log")

    def test_start_wait_and_stop(self):
        backend = self.backend("ok")
        with backend:
            host, port = backend.address
            self.assertEqual(host, "127.0.0.1")
            self.assertGreater(port, 0)
            backend.check_alive()
            self.assertEqual(backend.recorder.commands[0]["argv"][:3], ["taskset", "-c", str(self.cpus[0])])
        self.assertEqual(backend.exit_status, -signal.SIGTERM)
        backend.stop()  # idempotent
        self.assertEqual(backend.exit_status, -signal.SIGTERM)

    def test_crash_at_startup_reports_its_log(self):
        backend = self.backend("crash")
        with self.assertRaisesRegex(BenchError, "backend exited with status 1: cannot listen"):
            with backend:
                self.fail("must not be reached")
        self.assertEqual(backend.exit_status, 1)

    def test_never_ready_times_out_and_is_stopped(self):
        backend = self.backend("silent")
        with mock.patch.object(run, "BACKEND_READY_TIMEOUT_S", 0.3):
            with self.assertRaisesRegex(BenchError, "not listening after"):
                backend.__enter__()
        self.assertEqual(backend.exit_status, -signal.SIGTERM)

    def test_death_during_the_run_is_reported(self):
        backend = self.backend("dies")
        with backend:
            backend.proc.wait(5)
            with self.assertRaisesRegex(BenchError, r"backend died during the run \(status 3\)"):
                backend.check_alive()
        self.assertEqual(backend.exit_status, 3)

    def test_interrupt_during_the_spawn_still_stops_the_backend(self):
        backend = self.backend("ok")
        with interrupt_after_first_spawn() as spawned, self.assertRaises(KeyboardInterrupt):
            backend.__enter__()
        self.assertIs(backend.proc, spawned[0])
        self.assertEqual(backend.exit_status, -signal.SIGTERM)

    def test_stop_kills_what_ignores_sigterm(self):
        binary = write_script(self.dir / "stubborn", """\
            import signal, sys, time
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            print("listening on 127.0.0.1:1", flush=True)
            time.sleep(60)
            """)
        proc = run.Recorder().popen([str(binary)], "x", stdout=subprocess.DEVNULL)
        time.sleep(0.2)
        self.assertEqual(run.stop_process(proc, 0.2), -signal.SIGKILL)


# A container is a detached process, registered in <log>.<name>.pid once
# "created"; `rm -f` kills it and `inspect` prints its pid. Like the real
# client, `run` ignores SIGTERM and exits once its container is gone. In "ok"
# mode the client is its own container for FAKE_DOCKER_RUN_S seconds, writing
# a cpu.stat that grows by FAKE_CPU_RATE CPUs (to FAKE_CPU_STAT, if set), then
# prints a csv with one row per start in FAKE_DOCKER_STARTS.
FAKE_DOCKER = """\
import json, os, signal, subprocess, sys, time
log = os.environ["FAKE_DOCKER_LOG"]
if sys.argv[1] == "inspect":  # polled; not logged, to keep the log readable
    try:
        with open(f"{log}.{sys.argv[-1]}.pid") as f:
            sys.exit(print(f.read()))
    except FileNotFoundError:
        sys.exit(f"No such object: {sys.argv[-1]}")
with open(log, "a") as f:
    f.write(" ".join(sys.argv[1:]) + "\\n")
if sys.argv[1] == "rm":
    try:
        with open(f"{log}.{sys.argv[-1]}.pid") as f:
            pid = int(f.read())
    except FileNotFoundError:
        sys.exit(f"No such container: {sys.argv[-1]}")
    os.kill(pid, signal.SIGKILL)
    os.remove(f"{log}.{sys.argv[-1]}.pid")
    with open(log, "a") as f:
        f.write(f"removed {sys.argv[-1]}\\n")
    sys.exit(0)
if sys.argv[1] == "version":
    sys.exit(print("27.3.1"))
if sys.argv[1:3] == ["image", "inspect"]:
    if os.environ.get("FAKE_DOCKER_PULLED") != "1" and os.path.exists(log + ".absent"):
        sys.exit("No such image")
    sys.exit(print(json.dumps({"Id": "sha256:id", "RepoDigests": [sys.argv[-1]]})))
if sys.argv[1] == "pull":
    os.remove(log + ".absent")
    sys.exit(0)
mode = os.environ["FAKE_DOCKER_MODE"]
if mode == "fail":
    print("connection refused", file=sys.stderr)
    sys.exit(1)
if mode in ("hang", "late"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if mode == "late":
        time.sleep(0.5)  # the daemon has not created the container yet
    name = sys.argv[sys.argv.index("--name") + 1]
    container = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(60)"],
                                 start_new_session=True)
    with open(f"{log}.{name}.pid", "w") as f:
        f.write(str(container.pid))
    sys.exit(137 if container.wait() else 0)
name = sys.argv[sys.argv.index("--name") + 1]
pidfile = f"{log}.{name}.pid"
with open(pidfile, "w") as f:
    f.write(str(os.getpid()))
started = time.monotonic()
stat, cpus = os.environ.get("FAKE_CPU_STAT"), float(os.environ.get("FAKE_CPU_RATE", "0"))
while time.monotonic() - started < float(os.environ.get("FAKE_DOCKER_RUN_S", "0")):
    if stat:
        usage = int((time.monotonic() - started) * cpus * 1e6)
        with open(stat + ".tmp", "w") as f:
            f.write(f"usage_usec {usage}\\nuser_usec {usage // 4}\\nsystem_usec {usage - usage // 4}\\n")
        os.replace(stat + ".tmp", stat)
    time.sleep(0.02)
os.remove(pidfile)
print("request-start,DNS,DNS+dialup,Response-delay,request-duration,bytes,status")
for start in os.environ.get("FAKE_DOCKER_STARTS", "0.001").split(","):
    print(f"{start},0,0.0001,0.0002,0.0003,1024,200")
"""


# Runs the rest of its command line unpinned, so tests pass on any machine.
FAKE_TASKSET = """\
import os, sys
assert sys.argv[1] == "-c", sys.argv
os.execv(sys.argv[3], sys.argv[3:])
"""


class FakeToolsTest(unittest.TestCase):
    """Puts a fake ``docker`` and ``taskset`` first in PATH."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        bindir = self.dir / "bin"
        bindir.mkdir()
        write_script(bindir / "docker", FAKE_DOCKER)
        write_script(bindir / "taskset", FAKE_TASKSET)
        self.log = self.dir / "docker.log"
        # The fake client runs in this process's cgroup; its cpu.stat is
        # faked under a private cgroup root.
        cgroup_root = self.dir / "cgroup"
        own_cgroup = run.parse_proc_cgroup(Path("/proc/self/cgroup").read_text())
        self.cpu_stat = cgroup_root / own_cgroup.lstrip("/") / "cpu.stat"
        self.cpu_stat.parent.mkdir(parents=True)
        for patch in (
            mock.patch.dict(os.environ, {
                "PATH": f"{bindir}{os.pathsep}{os.environ['PATH']}",
                "FAKE_DOCKER_LOG": str(self.log),
                "FAKE_DOCKER_MODE": "ok",
                "FAKE_CPU_STAT": str(self.cpu_stat),
            }),
            mock.patch.object(run, "CGROUP_ROOT", cgroup_root),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(self.kill_left_containers)

    def left_containers(self) -> list[str]:
        return sorted(p.name.split(".")[-2] for p in self.dir.glob("docker.log.*.pid"))

    def kill_left_containers(self) -> None:
        for pidfile in self.dir.glob("docker.log.*.pid"):
            with contextlib.suppress(OSError, ValueError):
                os.kill(int(pidfile.read_text()), signal.SIGKILL)


class RunStepTest(FakeToolsTest):
    def setUp(self):
        super().setUp()
        self.spec = run.StepSpec("baseline", "/1kib", 64, 20000, duration_s=1, warmup_s=0)
        self.run_dir = self.dir / "20261117T000000Z-abc"
        self.step_dir = self.run_dir / "steps" / "001-baseline-1kib-c64-q20000"

    def run_step(self, mode: str, spec: run.StepSpec | None = None, **env: str) -> dict:
        os.environ.update(FAKE_DOCKER_MODE=mode, **env)
        with contextlib.redirect_stdout(io.StringIO()):
            return run.run_step(
                run.Recorder(), self.run_dir, self.step_dir.name, 1, spec or self.spec,
                "http://127.0.0.1:9", "img@sha256:x", [4, 5, 6], backend_pid=os.getpid(),
            )

    def step_json(self) -> dict:
        return json.loads((self.step_dir / "step.json").read_text())

    # 2 s at 2 req/s, measured from 0 s: the window holds 4 scheduled
    # requests, and the CPU window runs from 0 s to 1 s.
    MEASURED = run.StepSpec("baseline", "/1kib", 64, 2, duration_s=2, warmup_s=0)

    def test_completed_step(self):
        meta = self.run_step("ok", self.MEASURED, FAKE_DOCKER_RUN_S="1.4", FAKE_CPU_RATE="1",
                             FAKE_DOCKER_STARTS="0.1,0.6,1.1,1.6,2.1")
        self.assertEqual(meta, self.step_json())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["exit_code"], 0)
        self.assertEqual(
            {k: meta[k] for k in ("proxy", "target_rate", "connections", "url", "duration_s", "warmup_s")},
            {"proxy": "baseline", "target_rate": 2, "connections": 64,
             "url": "http://127.0.0.1:9/1kib", "duration_s": 2, "warmup_s": 0},
        )
        self.assertLessEqual(meta["started"], meta["finished"])
        self.assertEqual(meta["command"][:2], ["docker", "run"])
        command = " ".join(meta["command"])
        self.assertIn("--cpuset-cpus 4-6", command)
        self.assertIn(f"--ulimit nofile={run.NOFILE_REQUIRED}:{run.NOFILE_REQUIRED}", command)
        self.assertIn("--worker-threads 3", command)
        self.assertEqual(meta["container"], "latency-oha-20261117T000000Z-abc-001")
        # The csv is gzipped, and the raw one removed.
        self.assertEqual(sorted(os.listdir(self.step_dir)), ["oha.csv.gz", "oha.stderr", "step.json"])
        with gzip.open(self.step_dir / "oha.csv.gz", "rt") as f:
            csv = f.read()
        self.assertTrue(csv.startswith(run.OHA_CSV_HEADER + "\n"))
        self.assertEqual(meta["csv"], "oha.csv.gz")
        self.assertEqual(meta["csv_raw_bytes"], len(csv))
        self.assertEqual(meta["csv_bytes"], (self.step_dir / "oha.csv.gz").stat().st_size)
        # The row after the window is not counted.
        requests = meta["requests"]
        self.assertEqual(
            {k: requests[k] for k in ("window_s", "scheduled", "rows", "rows_window", "rows_after",
                                      "shortfall", "achieved_rate", "status", "bytes")},
            {"window_s": [0, 2], "scheduled": 4, "rows": 5, "rows_window": 4, "rows_after": 1,
             "shortfall": 0, "achieved_rate": 2.0, "status": {"200": 4}, "bytes": {"1024": 4}},
        )
        # About one CPU, of which a quarter in user space; the backend
        # (this test process) is measured too.
        cpu = meta["cpu"]
        self.assertEqual(cpu["window_s"], [0, 1])
        self.assertAlmostEqual(cpu["client_percent"], 100, delta=15)
        self.assertAlmostEqual(cpu["client_user_percent"], 25, delta=5)
        self.assertIsNotNone(cpu["backend_percent"])
        self.assertLessEqual({str(c) for c in os.sched_getaffinity(0)}, set(cpu["host_cpu_busy_percent"]))
        self.assertEqual([s["k"] for s in meta["cpu_samples"]], [0, 1])
        self.assertEqual(meta["client"]["client_cgroup"], str(self.cpu_stat.parent))
        self.assertEqual(set(meta["client"]["client_nofile"]), {"soft", "hard"})
        self.assertEqual(meta["checks"]["client_cpu"]["limit"], 210.0)
        self.assertEqual(meta["checks"]["achieved_rate"]["limit"], 1.98)
        self.assertEqual((meta["valid"], meta["invalid_reasons"]), (True, []))
        self.assertEqual(len(meta["loadavg_start"]), 3)

    def test_failed_checks_mark_the_step_invalid_without_aborting(self):
        # 2.5 CPUs is over 70% of 3, and 1 row of 4 is under 99% of the rate.
        meta = self.run_step("ok", self.MEASURED, FAKE_DOCKER_RUN_S="1.4", FAKE_CPU_RATE="2.5",
                             FAKE_DOCKER_STARTS="0.5")
        self.assertEqual(meta["status"], "completed")
        self.assertGreater(meta["cpu"]["client_percent"], 210)
        self.assertEqual(meta["requests"]["shortfall"], 3)
        self.assertEqual((meta["valid"], meta["invalid_reasons"]), (False, ["client_cpu", "achieved_rate"]))
        self.assertEqual(self.step_json()["valid"], False)

    def test_unmeasured_client_cpu_fails_its_check(self):
        # oha exits before the end of the CPU window: no CPU average.
        meta = self.run_step("ok", self.MEASURED, FAKE_DOCKER_STARTS="0.1,0.6,1.1,1.6")
        self.assertEqual(meta["status"], "completed")
        self.assertIsNone(meta["cpu"]["client_percent"])
        self.assertEqual(meta["checks"]["achieved_rate"]["passed"], True)
        self.assertEqual((meta["valid"], meta["invalid_reasons"]), (False, ["client_cpu"]))

    def test_bad_csv_fails_the_step_and_keeps_it(self):
        meta_dir = self.step_dir
        with self.assertRaisesRegex(BenchError, "csv row 1 has 1 fields"):
            self.run_step("ok", FAKE_DOCKER_STARTS="0.1\nnot-a-row")
        meta = self.step_json()
        self.assertEqual(meta["status"], "failed")
        self.assertEqual(sorted(os.listdir(meta_dir)), ["oha.csv", "oha.stderr", "step.json"])
        self.assertEqual(meta["csv_bytes"], (meta_dir / "oha.csv").stat().st_size)

    def test_failed_oha_is_recorded(self):
        with self.assertRaisesRegex(BenchError, "oha exited with status 1: connection refused"):
            self.run_step("fail")
        meta = self.step_json()
        self.assertEqual((meta["status"], meta["exit_code"]), ("failed", 1))
        self.assertIn("finished", meta)
        # The container is removed in case it is still there.
        self.assertIn("rm -f latency-oha-", self.log.read_text())

    def test_hung_oha_is_aborted(self):
        with mock.patch.object(run, "STEP_GRACE_S", 0.5):
            with self.assertRaisesRegex(BenchError, "oha still running"):
                self.run_step("hang")
        self.assertEqual(self.step_json()["status"], "failed")
        self.assertIn("rm -f latency-oha-20261117T000000Z-abc-001", self.log.read_text())
        self.assertEqual(self.left_containers(), [])

    def test_interrupted_step(self):
        # Ctrl-C lands while the runner waits for oha; the cleanup's own
        # waits must still work.
        real_wait = subprocess.Popen.wait
        calls = []

        def wait(proc, timeout=None):
            calls.append(timeout)
            if len(calls) == 1:
                raise KeyboardInterrupt
            return real_wait(proc, timeout)

        with mock.patch.object(subprocess.Popen, "wait", wait):
            with self.assertRaises(KeyboardInterrupt):
                self.run_step("hang")
        meta = self.step_json()
        self.assertEqual((meta["status"], meta["error"]), ("interrupted", "KeyboardInterrupt"))
        self.assertNotIn("exit_code", meta)
        self.assertIn("rm -f latency-oha-", self.log.read_text())
        self.assertEqual(self.left_containers(), [])

    def test_interrupt_before_the_container_exists(self):
        # The first removal finds nothing, then the client creates the
        # container anyway: it must still be gone when the step returns.
        real_wait = subprocess.Popen.wait
        calls = []

        def wait(proc, timeout=None):
            calls.append(timeout)
            if len(calls) == 1:
                raise KeyboardInterrupt
            return real_wait(proc, timeout)

        started = time.monotonic()
        with mock.patch.object(subprocess.Popen, "wait", wait):
            with self.assertRaises(KeyboardInterrupt):
                self.run_step("late")
        self.assertLess(time.monotonic() - started, run.CONTAINER_STOP_TIMEOUT_S)
        self.assertEqual(self.step_json()["status"], "interrupted")
        self.assertEqual(self.left_containers(), [])
        # The container was created after the first removal, and removed.
        lines = self.log.read_text().splitlines()
        removed = lines.index("removed latency-oha-20261117T000000Z-abc-001")
        self.assertEqual(lines[removed - 2], "rm -f latency-oha-20261117T000000Z-abc-001")

    def test_interrupt_during_the_spawn(self):
        with interrupt_after_first_spawn() as spawned, self.assertRaises(KeyboardInterrupt):
            self.run_step("late")
        # Should the step lose the client, kill it before it creates a container.
        self.addCleanup(lambda: spawned[0].poll() is None and spawned[0].kill())
        self.assertEqual(self.step_json()["status"], "interrupted")
        # The step kept the client and waited it out: the container it created
        # 0.5 s later was removed. Lost, the client would still be running and
        # the only removal would have found nothing.
        self.assertIsNotNone(spawned[0].poll())
        self.assertIn("removed latency-oha-20261117T000000Z-abc-001", self.log.read_text().splitlines())
        self.assertEqual(self.left_containers(), [])

    def test_stop_container(self):
        self.assertIsNone(run.stop_container("gone", None))
        self.assertEqual(self.log.read_text(), "rm -f gone\n")
        # A client that outlives the timeout is killed.
        os.environ["FAKE_DOCKER_MODE"] = "late"
        proc = run.Recorder().popen(["docker", "run", "--name", "slow", "img"], "x")
        time.sleep(0.2)
        self.assertEqual(run.stop_container("slow", proc, timeout=0.1), -signal.SIGKILL)
        self.assertEqual(self.log.read_text().splitlines()[-1], "rm -f slow")



class MainChecksTest(unittest.TestCase):
    """The checks main() makes before it starts anything (``--dry-run``)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sysfs = Path(self.tmp.name)
        for patch in (
            mock.patch.object(run, "SYSFS_CPU", self.sysfs),
            mock.patch.object(run.shutil, "which", return_value="/usr/bin/true"),
            mock.patch.object(run.Recorder, "output", return_value=LSCPU_5800X3D),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def dry_run(self, governors: dict[int, str], boost: str) -> str:
        files = {f"cpu{cpu}/cpufreq/scaling_governor": g for cpu, g in governors.items()}
        fake_sysfs(self.sysfs, {**files, "cpufreq/boost": boost})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run.main(["--rate", "1", "--dry-run"]), 0)
        return out.getvalue()

    def test_ready_test_bed(self):
        out = self.dry_run({cpu: "performance" for cpu in range(16)}, "0")
        self.assertIn("cpus: proxy 1, backend 2,3, client 4-6, os 0,7,8,15, idle 9-14", out)
        self.assertNotIn("warning", out)

    def test_boost_on_only_warns(self):
        out = self.dry_run({cpu: "performance" for cpu in range(16)}, "1")
        self.assertIn("warning: boost is on", out)

    def test_wrong_governor_refuses_to_start(self):
        governors = {cpu: "performance" for cpu in range(16)} | {9: "powersave"}
        with self.assertRaisesRegex(BenchError, "cpu9: governor 'powersave'"):
            self.dry_run(governors, "0")

    def test_missing_cpufreq_refuses_to_start(self):
        governors = {cpu: "performance" for cpu in range(15)}
        with self.assertRaisesRegex(BenchError, "cpu15: governor unreadable"):
            self.dry_run(governors, "0")

    def test_missing_tool(self):
        run.shutil.which.side_effect = lambda tool: None if tool == "taskset" else "/usr/bin/true"
        with self.assertRaisesRegex(BenchError, "taskset not found"):
            run.main(["--rate", "1", "--dry-run"])


class EnvironmentTest(FakeToolsTest):
    def test_docker_image_is_pulled_when_absent(self):
        recorder = run.Recorder()
        self.assertEqual(run.docker_image(recorder, "img@sha256:x")["id"], "sha256:id")
        (self.dir / "docker.log.absent").touch()
        image = run.docker_image(recorder, "img@sha256:x")
        self.assertEqual(image, {"reference": "img@sha256:x", "id": "sha256:id", "repo_digests": ["img@sha256:x"]})
        self.assertEqual([c["purpose"] for c in recorder.commands],
                         ["inspect image", "inspect image", "pull image", "inspect image"])

    def test_given_backend_binary(self):
        binary = write_script(self.dir / "latency-backend", "print('hi')\n")
        path, info = run.backend_binary(run.Recorder(), binary)
        self.assertEqual(path, binary.resolve())
        self.assertEqual(info["sha256"], hashlib.sha256(binary.read_bytes()).hexdigest())
        self.assertEqual(info["crate_version"], "0.1.0")
        self.assertFalse(info["built_here"])
        binary.chmod(0o644)
        with self.assertRaisesRegex(BenchError, "missing or not executable"):
            run.backend_binary(run.Recorder(), binary)

    def test_git_state(self):
        recorder = run.Recorder()
        outputs = {"rev-parse HEAD": "abc\n", "rev-parse --abbrev-ref HEAD": "main\n", "status --porcelain": ""}
        with mock.patch.object(recorder, "output", side_effect=lambda argv, *a: outputs[" ".join(argv[1:])]):
            self.assertEqual(run.git_state(recorder), {"sha": "abc", "branch": "main", "dirty": False, "changed": []})
            outputs["status --porcelain"] = " M run.py\n?? x\n"
            self.assertEqual(run.git_state(recorder)["changed"], [" M run.py", "?? x"])
            self.assertTrue(run.git_state(recorder)["dirty"])

    def test_raise_nofile(self):
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        with mock.patch.object(run.resource, "setrlimit") as setrlimit, \
                mock.patch.object(run.resource, "getrlimit", return_value=(1024, 1 << 20)):
            self.assertEqual(run.raise_nofile(), {"soft_before": 1024, "soft": run.NOFILE_REQUIRED, "hard": 1 << 20})
            setrlimit.assert_called_once_with(run.resource.RLIMIT_NOFILE, (run.NOFILE_REQUIRED, 1 << 20))
        self.assertEqual(resource.getrlimit(resource.RLIMIT_NOFILE), (soft, hard))

    def test_sigterm_is_an_interruption(self):
        old = signal.signal(signal.SIGTERM, run.on_signal)
        self.addCleanup(signal.signal, signal.SIGTERM, old)
        with self.assertRaisesRegex(run.Interrupted, "SIGTERM"):
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(1)


class MainRunTest(FakeToolsTest):
    """A whole baseline run with a fake backend, docker and taskset."""

    def setUp(self):
        super().setUp()
        self.results = self.dir / "results"
        self.backend = write_script(self.dir / "backend-ok", FAKE_BACKEND)
        fake_sysfs(self.dir / "sys", {f"cpu{cpu}/cpufreq/scaling_governor": "performance" for cpu in range(16)})
        real_output = run.Recorder.output

        def output(recorder, argv, purpose, cwd=None, env=None):
            if argv[0] == "lscpu":
                recorder.note(argv, cwd, purpose)
                return LSCPU_5800X3D
            return real_output(recorder, argv, purpose, cwd, env)

        for patch in (
            mock.patch.object(run, "SYSFS_CPU", self.dir / "sys"),
            mock.patch.object(run.Recorder, "output", output),
            mock.patch.object(run.os, "sched_setaffinity"),
            mock.patch.object(run.resource, "setrlimit"),
            mock.patch.object(run, "STEP_GRACE_S", 5),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def main(self, *rates: str) -> Path:
        argv = ["--rate", *(rates or ["20000"]), "--duration", "1", "--warmup", "0",
                "--backend-bin", str(self.backend), "--results-dir", str(self.results)]
        with contextlib.redirect_stdout(io.StringIO()):
            try:
                self.assertEqual(run.main(argv), 0)
            finally:
                (run_dir,) = self.results.iterdir()
        return run_dir

    def test_complete_result_directory(self):
        run_dir = self.main()
        step = "steps/001-baseline-1kib-c64-q20000"
        self.assertEqual(
            sorted(str(p.relative_to(run_dir)) for p in run_dir.rglob("*") if p.is_file()),
            ["backend.log", "lscpu-e.txt", "run.json",
             f"{step}/oha.csv.gz", f"{step}/oha.stderr", f"{step}/step.json"],
        )
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["steps"], [step])
        self.assertEqual(meta["cpus"]["client"], "4-6")
        self.assertEqual(meta["environment"]["governor"], {"performance": "0-15"})
        self.assertEqual(meta["environment"]["boost"], "unknown")
        self.assertEqual(meta["backend"]["exit_status"], -signal.SIGTERM)
        self.assertTrue(meta["backend"]["address"].startswith("127.0.0.1:"))
        self.assertRegex(meta["git"]["sha"], "^[0-9a-f]{40}$")
        self.assertTrue(run_dir.name.startswith(meta["run_id"]))
        purposes = [c["purpose"] for c in meta["commands"]]
        self.assertEqual(purposes[0], "cpu topology")
        self.assertEqual(purposes[-2:], ["backend", f"oha step {Path(step).name}"])
        step_meta = json.loads((run_dir / step / "step.json").read_text())
        self.assertEqual(step_meta["status"], "completed")
        # One row of 20,000 scheduled: invalid, recorded, and the run goes on.
        self.assertEqual((step_meta["valid"], step_meta["requests"]["shortfall"]), (False, 19_999))
        self.assertIn("achieved_rate", step_meta["invalid_reasons"])
        self.assertEqual((run_dir / "lscpu-e.txt").read_text(), LSCPU_5800X3D)

    def test_several_rates_run_one_step_each_on_one_backend(self):
        run_dir = self.main("1000", "2000")
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["steps"], ["steps/001-baseline-1kib-c64-q1000", "steps/002-baseline-1kib-c64-q2000"])
        purposes = [c["purpose"] for c in meta["commands"]]
        self.assertEqual(purposes.count("backend"), 1)
        for index, step in enumerate(meta["steps"], 1):
            step_meta = json.loads((run_dir / step / "step.json").read_text())
            self.assertEqual((step_meta["index"], step_meta["status"]), (index, "completed"))
            self.assertEqual(step_meta["container"], f"latency-oha-{run_dir.name}-{index:03d}")

    def test_failed_step_still_stops_the_backend_and_records_why(self):
        os.environ["FAKE_DOCKER_MODE"] = "fail"
        with self.assertRaisesRegex(BenchError, "oha exited with status 1"):
            self.main()
        (run_dir,) = self.results.iterdir()
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual((meta["status"], meta["backend"]["exit_status"]), ("failed", -signal.SIGTERM))
        self.assertIn("oha exited with status 1", meta["error"])
        self.assertEqual(meta["steps"], ["steps/001-baseline-1kib-c64-q20000"])


if __name__ == "__main__":
    unittest.main()
