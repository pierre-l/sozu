"""Unit tests of run.py's logic. Run from bench/latency: ``python3 -I -m unittest``."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
import gzip
import hashlib
import io
import itertools
import json
import os
import re
import resource
import shlex
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import tomllib
import unittest
from pathlib import Path
from typing import Sequence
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


def siblings_apart(cores: int) -> str:
    """The AMD layout of the test beds: CPUs n and n + cores share core n."""
    return lscpu([(cpu, cpu % cores, 0, "yes") for cpu in range(2 * cores)])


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
        layouts = [LSCPU_5800X3D, adjacent_siblings(8), no_smt(7), no_smt(12), adjacent_siblings(16),
                   siblings_apart(16)]
        for text, split in itertools.product(layouts, [(1, 2, 3), (2, 2, 3), (4, 3, 6), (1, 1, 1)]):
            cores = run.parse_lscpu_e(text)
            if len(cores) < 1 + sum(split):
                continue
            with self.subTest(text=text.splitlines()[1:3], split=split):
                allocation = run.allocate(cores, *split)
                self.assertEqual((len(allocation.proxy), len(allocation.backend), len(allocation.client)), split)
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

    def test_multi_worker_layout(self):
        # A Ryzen 9 9950X (16 cores in two CCDs, 0-7 and 8-15; siblings n and
        # n + 16): Sōzu's four workers and the backend on the first CCD, oha
        # alone on the second, the OS on cores 0, 14 and 15.
        allocation = run.allocate(run.parse_lscpu_e(siblings_apart(16)), 4, 3, 6)
        self.assertEqual(allocation.as_dict(), {"proxy": "1-4", "backend": "5-7", "client": "8-13",
                                                "os": "0,14-16,30,31", "idle": "17-29"})
        self.assertEqual(allocation.idle, tuple(cpu + 16 for cpu in range(1, 14)))
        # The defaults are the split of PLAN.md §3 on any machine.
        self.assertEqual(run.allocate(run.parse_lscpu_e(siblings_apart(16))).as_dict(),
                         {"proxy": "1", "backend": "2,3", "client": "4-6", "os": "0,7-16,23-31", "idle": "17-22"})

    def test_a_split_too_large_for_the_machine(self):
        cores = run.parse_lscpu_e(siblings_apart(16))
        self.assertEqual(run.allocate(cores, 4, 3, 8).os, (0, 16))  # every core but the OS's first one
        with self.assertRaisesRegex(BenchError, r"16 physical cores online; PLAN.md §3 needs at least 17"
                                                r" \(1 OS, 4 proxy, 3 backend, 9 client\)"):
            run.allocate(cores, 4, 3, 9)
        with self.assertRaisesRegex(BenchError, "6 physical cores online; PLAN.md §3 needs at least 8"):
            run.allocate(run.parse_lscpu_e(no_smt(6)), 2, 2, 3)
        for split in ((0, 2, 3), (1, 0, 3), (1, 2, 0)):
            with self.subTest(split=split), self.assertRaisesRegex(BenchError, "every component needs a core"):
                run.allocate(cores, *split)


class WorkerCpusTest(unittest.TestCase):
    def test_one_cpu_per_worker_in_pid_order(self):
        self.assertEqual(run.worker_cpus([42], [1]), [(42, 1)])
        self.assertEqual(run.worker_cpus([70, 12, 31, 45], [1, 2, 3, 4]), [(12, 1), (31, 2), (45, 3), (70, 4)])
        for workers, cpus in (([1, 2], [1]), ([1], [1, 2]), ([], [1]), ([5, 5], [1, 2])):
            with self.subTest(workers=workers, cpus=cpus), self.assertRaisesRegex(BenchError, "workers"):
                run.worker_cpus(workers, cpus)


class TcpListenersTest(unittest.TestCase):
    # 127.0.0.1 as /proc/net/tcp prints it: its 32-bit word in host byte order.
    LOOPBACK = "0100007F" if sys.byteorder == "little" else "7F000001"

    def table(self, *rows: tuple[str, str]) -> str:
        header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
        return header + "".join(
            f"   {i}: {local} 00000000:0000 {state} 00000000:00000000 00:00000000 00000000  1000        0 {100 + i} 1\n"
            for i, (local, state) in enumerate(rows)
        )

    def test_counts_the_listeners_on_the_address(self):
        lo = self.LOOPBACK
        text = self.table(
            (f"{lo}:1F90", "0A"), (f"{lo}:1F90", "0A"),  # two workers on 127.0.0.1:8080
            (f"{lo}:1F90", "01"),  # a connection to it, not a listener
            (f"{lo}:1F91", "0A"), ("00000000:1F90", "0A"),  # another port, another address
        )
        self.assertEqual(run.parse_tcp_listeners(text, ("127.0.0.1", 8080)), 2)
        self.assertEqual(run.parse_tcp_listeners(text, ("127.0.0.1", 8081)), 1)
        self.assertEqual(run.parse_tcp_listeners(text, ("127.0.0.1", 9000)), 0)
        self.assertEqual(run.parse_tcp_listeners(self.table(), ("127.0.0.1", 8080)), 0)

    def test_a_listener_here_is_counted(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            address = listener.getsockname()
            text = Path("/proc/net/tcp").read_text()
            self.assertEqual(run.parse_tcp_listeners(text, address), 0)
            listener.listen()
            self.assertEqual(run.parse_tcp_listeners(Path("/proc/net/tcp").read_text(), address), 1)

    def test_a_damaged_table_is_refused(self):
        with self.assertRaisesRegex(BenchError, "unexpected /proc/net/tcp line"):
            run.parse_tcp_listeners(self.table() + "   0: 0100007F:1F90\n", ("127.0.0.1", 8080))


class IsolationTest(unittest.TestCase):
    """The split against the CPUs setup-host.sh isolated (its rcu_nocbs=)."""

    LAYOUT = run.allocate(run.parse_lscpu_e(siblings_apart(16)), 4, 3, 6)

    def test_parse_cpu_list(self):
        for text, cpus in {"3": [3], "1-13,17-29": [*range(1, 14), *range(17, 30)], "0,7,8,15": [0, 7, 8, 15],
                           "5,1-2": [1, 2, 5], "4-4": [4]}.items():
            with self.subTest(text=text):
                self.assertEqual(run.parse_cpu_list(text), cpus)
                self.assertEqual(run.parse_cpu_list(run.format_cpu_list(cpus)), cpus)
        for bad in ("", "all", "1-", "-3", "3-1", "1-13:2/4", "a", "1,,2", "N"):
            with self.subTest(bad=bad), self.assertRaisesRegex(BenchError, "not a CPU list"):
                run.parse_cpu_list(bad)

    def test_kernel_cmdline(self):
        self.assertEqual(run.kernel_cmdline(), Path("/proc/cmdline").read_text().strip())

    def test_isolated_cpus(self):
        cmdline = "BOOT_IMAGE=/vmlinuz ro quiet irqaffinity=0,14-16,30-31 rcu_nocbs=1-13,17-29"
        self.assertEqual(run.isolated_cpus(cmdline), [*range(1, 14), *range(17, 30)])
        self.assertEqual(run.isolated_cpus("rcu_nocbs=1-6 rcu_nocbs=1-3"), [1, 2, 3])  # the last one counts
        for cmdline in (None, "", "ro quiet", "rcu_nocbs=all", "rcu_nocbs=", "xrcu_nocbs=1-3"):
            with self.subTest(cmdline=cmdline):
                self.assertIsNone(run.isolated_cpus(cmdline))

    def test_isolation_problem(self):
        # setup-host.sh --bench-cores 13 isolates cores 1-13, both threads of each.
        self.assertIsNone(run.isolation_problem(self.LAYOUT, [*range(1, 14), *range(17, 30)]))
        self.assertIsNone(run.isolation_problem(self.LAYOUT, None))  # not set up: not checked
        # The default --bench-cores 6: the backend's last core and the client's are not isolated.
        problem = run.isolation_problem(self.LAYOUT, [*range(1, 7), *range(17, 23)])
        self.assertEqual(problem, "CPUs 7-13 of the split are not among those setup-host.sh isolated"
                                  " (rcu_nocbs=1-6,17-22): run setup-host.sh --bench-cores 13 and reboot, or give"
                                  " fewer --proxy-cores, --backend-cores or --client-cores")
        # A smaller split than the isolation is fine.
        default = run.allocate(run.parse_lscpu_e(siblings_apart(16)))
        self.assertIsNone(run.isolation_problem(default, [*range(1, 14), *range(17, 30)]))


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
    ID = "sha256:" + "cd" * 32

    def test_images_lock(self):
        text = f"# comment\n\noha ghcr.io/hatoo/oha:1.17.0@{self.DIGEST}  # trailing\nx y@{self.DIGEST}\n"
        images = run.parse_images_lock(text)
        self.assertEqual(
            images,
            {"oha": run.LockedImage("oha", f"ghcr.io/hatoo/oha:1.17.0@{self.DIGEST}"),
             "x": run.LockedImage("x", f"y@{self.DIGEST}")},
        )
        self.assertEqual(images["oha"].run_reference, f"ghcr.io/hatoo/oha:1.17.0@{self.DIGEST}")

    def test_images_lock_local_image(self):
        text = (f"p oha-bench:1  id={self.ID}  source=https://x/oha@abc dockerfile=Dockerfile"
                f" base=debian@{self.DIGEST}  # built here\n"
                f"o oha:p id={self.ID} source=hatoo/oha@a77950e\n"
                f"d d:1 id={self.ID} dockerfile=Dockerfile\n")
        images = run.parse_images_lock(text)
        self.assertEqual(
            images["p"],
            run.LockedImage("p", "oha-bench:1", self.ID,
                            {"source": "https://x/oha@abc", "dockerfile": "Dockerfile",
                             "base": f"debian@{self.DIGEST}"}),
        )
        # A local image runs by its id, never by its tag.
        self.assertEqual(images["p"].run_reference, self.ID)
        self.assertEqual(images["o"].build, {"source": "hatoo/oha@a77950e"})
        self.assertEqual(images["d"].build, {"dockerfile": "Dockerfile"})

    def test_images_lock_errors(self):
        cases = {
            "oha ghcr.io/hatoo/oha:1.17.0\n": "not pinned",
            "oha ghcr.io/hatoo/oha@sha256:abc\n": "not pinned",
            "oha\n": "expected '<name> <reference>",
            f"oha a@{self.DIGEST} extra\n": "a registry image takes no key=value fields",
            f"oha a@{self.DIGEST} id={self.ID}\n": "a registry image takes no",
            f"oha a@{self.DIGEST}\noha b@{self.DIGEST}\n": "line 2: 'oha' listed twice",
            # Local images.
            "w a:1 source=x@1\n": "'a:1' is not pinned",
            "w a:1 id=sha256:abc source=x@1\n": "id=sha256:abc is not sha256:<64 hex digits>",
            f"w a:1 id={self.ID.upper()} source=x@1\n": "is not sha256:<64 hex",
            f"w a:1 id={self.ID}\n": "needs source= or dockerfile=",
            f"w a:1 id={self.ID} base=b@{self.DIGEST}\n": "needs source= or dockerfile=",
            f"w a:1 id={self.ID} source=x@1 sourc=y\n": "'sourc=y' is not one of id=..., source=...",
            f"w a:1 id={self.ID} source=x@1 extra\n": "'extra' is not one of",
            f"w a:1 id={self.ID} source=\n": "'source=' is not one of",
            f"w a:1 id={self.ID} source=x@1 source=y@2\n": "source= given twice",
            f"w a:1 id={self.ID} id={self.ID} source=x@1\n": "id= given twice",
        }
        for text, message in cases.items():
            with self.subTest(text=text), self.assertRaisesRegex(BenchError, message):
                run.parse_images_lock(text)

    def test_repository_images_lock(self):
        images = run.parse_images_lock(run.IMAGES_LOCK.read_text())
        self.assertTrue(images["oha"].reference.startswith("ghcr.io/hatoo/oha:1.17.0@sha256:"))
        self.assertIsNone(images["oha"].image_id)
        prealloc = images["oha-prealloc"]
        self.assertRegex(prealloc.image_id, r"^sha256:[0-9a-f]{64}$")
        self.assertIn("source", prealloc.build)
        for base in prealloc.build["base"].split(","):
            self.assertRegex(base, r"@sha256:[0-9a-f]{64}$")
        # Every client and every containerized proxy has its image pinned.
        self.assertLessEqual({client.image for client in run.CLIENTS.values()}, set(images))
        proxy_images = {proxy.image for proxy in run.PROXIES.values() if proxy.image}
        self.assertEqual(proxy_images, {"haproxy", "nginx", "traefik"})
        self.assertLessEqual(proxy_images, set(images))
        # The official images: HAProxy's 3.4 LTS, nginx's stable line, a
        # Traefik v3 from 3.4 on (PLAN.md §3: disableSessionTickets).
        self.assertRegex(images["haproxy"].reference, r"^docker\.io/library/haproxy:3\.4\.\d+@sha256:[0-9a-f]{64}$")
        self.assertRegex(images["nginx"].reference, r"^docker\.io/library/nginx:1\.30\.\d+@sha256:[0-9a-f]{64}$")
        traefik = re.fullmatch(r"docker\.io/library/traefik:v3\.(\d+)\.\d+@sha256:[0-9a-f]{64}",
                               images["traefik"].reference)
        self.assertIsNotNone(traefik, images["traefik"].reference)
        self.assertGreaterEqual(int(traefik[1]), 4)
        for name in proxy_images:
            self.assertIsNone(images[name].image_id)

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
            "client_system_percent": 100.0, "backend_percent": None, "proxy_percent": None,
            "proxy_percent_max": None, "proxy_rss_max_kib": None, "proxy_minor_faults": None,
            "proxy_runqueue_wait_ns": None, "proxy_nonvoluntary_switches": None, "host_cpu_busy_percent": {"4": 99.0},
        })
        # The proxy's CPU like the backend's; its largest RSS within the window only.
        record["samples"][0].update(proxy_usec=0, proxy_rss_kib=900)
        record["samples"][1].update(proxy_usec=29_500_000, proxy_rss_kib=1200)
        record["samples"].append({"k": 70, "t": 70.0, "proxy_rss_kib": 5000})
        summary = run.cpu_summary(record, 10, 70)
        self.assertEqual((summary["proxy_percent"], summary["proxy_rss_max_kib"]), (50.0, 1200))
        # One worker is the busiest; no per-worker list (step.json as before multi-worker runs).
        self.assertEqual(summary["proxy_percent_max"], 50.0)
        self.assertNotIn("proxy_workers", summary)
        # The baseline samples no proxy process.
        self.assertIsNone(run.cpu_summary(record, 10, 70, workers=0)["proxy_percent_max"])
        # Page faults, run-queue wait and preemption: their growth over the window.
        record["samples"][0].update(proxy_minflt=100, proxy_runqueue_ns=5_000, proxy_nonvoluntary=3)
        record["samples"][1].update(proxy_minflt=104, proxy_runqueue_ns=9_000, proxy_nonvoluntary=10)
        summary = run.cpu_summary(record, 10, 70)
        self.assertEqual(
            (summary["proxy_minor_faults"], summary["proxy_runqueue_wait_ns"], summary["proxy_nonvoluntary_switches"]),
            (4, 4_000, 7),
        )

    def test_proxy_sample_fields(self):
        one = {"proxy_usec": 10, "proxy_rss_kib": 100, "proxy_minflt": 1, "proxy_runqueue_ns": 5,
               "proxy_nonvoluntary": 2}
        two = {"proxy_usec": 30, "proxy_rss_kib": 200, "proxy_minflt": 3, "proxy_runqueue_ns": 7,
               "proxy_nonvoluntary": None}
        # None, one process (its own keys, nothing else), several (sums, then each).
        self.assertEqual(run.proxy_sample_fields([]), dict.fromkeys(run.PROXY_SAMPLE_KEYS))
        self.assertEqual(run.proxy_sample_fields([one]), one)
        fields = run.proxy_sample_fields([one, two])
        self.assertEqual({key: fields[key] for key in run.PROXY_SAMPLE_KEYS},
                         {"proxy_usec": 40, "proxy_rss_kib": 300, "proxy_minflt": 4, "proxy_runqueue_ns": 12,
                          "proxy_nonvoluntary": None})  # a worker's unread value leaves the sum unread
        self.assertEqual((fields["proxy_usec_w0"], fields["proxy_usec_w1"], fields["proxy_nonvoluntary_w1"]),
                         (10, 30, None))
        self.assertEqual(len(fields), 3 * len(run.PROXY_SAMPLE_KEYS))
        self.assertEqual(run.worker_key("proxy_usec", 0, 1), "proxy_usec")
        self.assertEqual(run.worker_key("proxy_usec", 3, 4), "proxy_usec_w3")
        self.assertEqual((run.sum_or_none([]), run.sum_or_none([1, None]), run.sum_or_none([1, 2.5])),
                         (None, None, 3.5))  # fmt: skip

    def test_cpu_summary_of_several_workers(self):
        # Two workers: 1.5 and 0.5 CPUs over the window; the proxy's CPU is their sum.
        def sample(k: int, t: float, usec: tuple[int, int], rss: tuple[int, int], faults: tuple[int, int]) -> dict:
            readings = [{"proxy_usec": u, "proxy_rss_kib": r, "proxy_minflt": f, "proxy_runqueue_ns": 10 * f,
                         "proxy_nonvoluntary": f} for u, r, f in zip(usec, rss, faults)]
            return {"k": k, "t": t, **run.proxy_sample_fields(readings)}

        record = {"samples": [sample(10, 10.0, (0, 0), (900, 800), (5, 7)),
                              sample(69, 69.0, (88_500_000, 29_500_000), (1000, 1200), (6, 9))]}
        summary = run.cpu_summary(record, 10, 70, workers=2)
        self.assertEqual((summary["proxy_percent"], summary["proxy_percent_max"]), (200.0, 150.0))
        self.assertEqual((summary["proxy_rss_max_kib"], summary["proxy_minor_faults"],
                          summary["proxy_runqueue_wait_ns"], summary["proxy_nonvoluntary_switches"]),
                         (2200, 3, 30, 3))  # fmt: skip
        self.assertEqual(summary["proxy_workers"], [
            {"percent": 150.0, "rss_max_kib": 1000, "minor_faults": 1, "runqueue_wait_ns": 10,
             "nonvoluntary_switches": 1},
            {"percent": 50.0, "rss_max_kib": 1200, "minor_faults": 2, "runqueue_wait_ns": 20,
             "nonvoluntary_switches": 2},
        ])
        # A worker unread at an end of the window: no sum and no busiest.
        record["samples"][1]["proxy_usec_w1"] = record["samples"][1]["proxy_usec"] = None
        summary = run.cpu_summary(record, 10, 70, workers=2)
        self.assertEqual((summary["proxy_percent"], summary["proxy_percent_max"]), (None, None))
        self.assertEqual(summary["proxy_workers"][0]["percent"], 150.0)

    def test_window_max(self):
        samples = [{"k": 0, "x": 9}, {"k": 1, "x": None}, {"k": 2, "x": 3}, {"k": 3}, {"k": 4, "x": 7}]
        self.assertEqual(run.window_max(samples, "x", 1, 3), 3)
        self.assertEqual(run.window_max(samples, "x", 1, 4), 7)
        self.assertIsNone(run.window_max(samples, "x", 1, 1))
        self.assertIsNone(run.window_max([], "x", 0, 10))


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

    def test_proxy_is_sampled_apart_from_the_backend(self):
        client = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(30)"])
        self.addCleanup(client.wait)
        self.addCleanup(client.kill)
        with tempfile.TemporaryDirectory() as cgroups, \
                mock.patch.object(run, "CGROUP_ROOT", Path(cgroups)), \
                mock.patch.object(run, "container_pid", return_value=client.pid):
            # The proxy alone (this process), then the backend alone: each is
            # read from its own pid, never from the other's.
            proxy_only = run.sample_step(client, "c", None, 0, 2, time.monotonic() + 0.5, proxy_pids=[os.getpid()])
            backend_only = run.sample_step(client, "c", os.getpid(), 0, 2, time.monotonic() + 0.5)
            # Two workers (this process and the client): each read, and summed.
            workers = run.sample_step(client, "c", None, 0, 2, time.monotonic() + 0.5,
                                      proxy_pids=[os.getpid(), client.pid])
        (sample,) = proxy_only["samples"]
        self.assertIsNone(sample["backend_usec"])
        self.assertIsNotNone(sample["proxy_usec"])
        self.assertGreater(sample["proxy_rss_kib"], 0)
        self.assertEqual(set(sample) - {"k", "t", "client_usage_usec", "client_user_usec", "client_system_usec",
                                        "backend_usec"}, set(run.PROXY_SAMPLE_KEYS))  # fmt: skip
        (sample,) = backend_only["samples"]
        self.assertIsNotNone(sample["backend_usec"])
        self.assertEqual((sample["proxy_usec"], sample["proxy_rss_kib"]), (None, None))
        (sample,) = workers["samples"]
        self.assertGreater(sample["proxy_rss_kib_w0"], 0)
        self.assertGreater(sample["proxy_rss_kib_w1"], 0)
        for key in run.PROXY_SAMPLE_KEYS:
            self.assertEqual(sample[key], sample[f"{key}_w0"] + sample[f"{key}_w1"], key)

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
                                             "backend_usec": None, "proxy_usec": None, "proxy_rss_kib": None,
                                             "proxy_minflt": None, "proxy_runqueue_ns": None,
                                             "proxy_nonvoluntary": None}])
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
        self.assertEqual(run.step_dir_name(1, "baseline", "/1kib", 64, 20000, "oha"), "001-baseline-1kib-c64-q20000-oha")
        self.assertEqual(run.step_dir_name(120, "sozu", "/", 16384, 5, "oha-prealloc"),
                         "120-sozu-root-c16384-q5-oha-prealloc")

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

    def test_client_args(self):
        spec = run.StepSpec("baseline", "/1kib", 64, 20000)
        url = "http://127.0.0.1:1/1kib"
        oha = run.oha_args(url, 20000, 64, 70, 3)
        self.assertEqual(run.client_args(run.CLIENTS["oha"], url, spec, 3), oha)
        # The prealloc build takes one more option, before the URL.
        self.assertEqual(run.client_args(run.CLIENTS["oha-prealloc"], url, spec, 3),
                         oha[:-1] + ["--prefault-results", url])
        no_keepalive = dataclasses.replace(spec, keepalive=False)
        self.assertEqual(run.client_args(run.CLIENTS["oha-prealloc"], url, no_keepalive, 3)[-3:],
                         ["--disable-keepalive", "--prefault-results", url])

    def test_clients(self):
        self.assertEqual(run.DEFAULT_CLIENT, "oha")
        self.assertEqual({name: (c.image, c.extra_args) for name, c in run.CLIENTS.items()}, {
            "oha": ("oha", ()),
            "oha-prealloc": ("oha-prealloc", ("--prefault-results",)),
        })

    def test_rotated(self):
        self.assertEqual(run.rotated(["a", "b", "c"], 0), ["a", "b", "c"])
        self.assertEqual(run.rotated(["a", "b", "c"], 1), ["b", "c", "a"])
        self.assertEqual(run.rotated(["a", "b", "c"], 4), ["b", "c", "a"])
        self.assertEqual(run.rotated([], 2), [])

    def test_plan_steps(self):
        specs = run.plan_steps([10, 20], ["oha", "oha-prealloc"], 3, ["baseline"], ["/1kib"], 64, 70, 10)
        self.assertEqual(
            [(s.repetition, s.rate, s.client) for s in specs],
            [(1, 10, "oha"), (1, 10, "oha-prealloc"), (1, 20, "oha"), (1, 20, "oha-prealloc"),
             (2, 10, "oha-prealloc"), (2, 10, "oha"), (2, 20, "oha-prealloc"), (2, 20, "oha"),
             (3, 10, "oha"), (3, 10, "oha-prealloc"), (3, 20, "oha"), (3, 20, "oha-prealloc")],
        )
        self.assertEqual(specs[0], run.StepSpec("baseline", "/1kib", 64, 10, 70, warmup_s=10, client="oha"))
        # The default: one oha step per rate, as before milestone 4.
        self.assertEqual(run.plan_steps([5, 5], ["oha"], 1, ["baseline"], ["/0b"], 16, 20, 0),
                         [run.StepSpec("baseline", "/0b", 16, 5, 20, warmup_s=0)] * 2)
        with self.assertRaisesRegex(BenchError, "a client is listed twice: oha oha-prealloc oha"):
            run.plan_steps([1], ["oha", "oha-prealloc", "oha"], 1, ["baseline"], ["/0b"], 16, 20, 0)
        with self.assertRaisesRegex(BenchError, "a proxy is listed twice: sozu baseline sozu"):
            run.plan_steps([1], ["oha"], 1, ["sozu", "baseline", "sozu"], ["/0b"], 16, 20, 0)

    def test_plan_steps_with_proxies_and_paths(self):
        # A block of steps per proxy, rotated per repetition like the
        # clients; in a block, every path, then every rate, then the clients.
        specs = run.plan_steps([10, 20], ["oha", "oha-prealloc"], 2, ["baseline", "sozu", "haproxy"],
                               ["/0b", "/1mib"], 64, 70, 10)
        blocks = [key for key, _ in itertools.groupby(specs, key=lambda s: (s.repetition, s.proxy))]
        self.assertEqual(blocks, [(1, "baseline"), (1, "sozu"), (1, "haproxy"),
                                  (2, "sozu"), (2, "haproxy"), (2, "baseline")])
        self.assertEqual([(s.path, s.rate, s.client) for s in specs[:8]], [
            ("/0b", 10, "oha"), ("/0b", 10, "oha-prealloc"), ("/0b", 20, "oha"), ("/0b", 20, "oha-prealloc"),
            ("/1mib", 10, "oha"), ("/1mib", 10, "oha-prealloc"), ("/1mib", 20, "oha"),
            ("/1mib", 20, "oha-prealloc")])
        self.assertEqual([s.client for s in specs[24:26]], ["oha-prealloc", "oha"])
        self.assertEqual(len(specs), 2 * 3 * 2 * 2 * 2)
        self.assertFalse(any(s.smoke for s in specs))
        smoke = run.plan_steps([100], ["oha"], 1, run.smoke_proxies(["haproxy"]), run.BACKEND_PATHS, 64, 5, 0,
                               smoke=True)
        self.assertEqual([(s.proxy, s.path) for s in smoke],
                         [(proxy, path) for proxy in ("baseline", "haproxy") for path in run.BACKEND_PATHS])
        self.assertTrue(all(s.smoke and (s.rate, s.duration_s, s.warmup_s) == (100, 5, 0) for s in smoke))

    def test_smoke_proxies(self):
        self.assertEqual(run.smoke_proxies(["baseline"]), ["baseline"])
        self.assertEqual(run.smoke_proxies(["haproxy", "sozu"]), ["baseline", "haproxy", "sozu"])
        self.assertEqual(run.smoke_proxies(["sozu", "baseline", "sozu"]), ["baseline", "sozu"])

    def test_docker_run(self):
        self.assertEqual(
            run.docker_run_command("img@sha256:x", [6, 4, 5], "n", ["-z", "1s"]),
            "docker run --rm --name n --log-driver none --network host --cpuset-cpus 4-6"
            " --ulimit nofile=17408:17408 img@sha256:x -z 1s".split(),
        )
        # Enough descriptors for S2's largest step (PLAN.md §4).
        self.assertGreater(run.NOFILE_REQUIRED, 16_384)
        # A proxy: more descriptors, and its config mounted read-only.
        self.assertEqual(
            run.docker_run_command("h@sha256:y", [1], "p", ["-db"], nofile=65536,
                                   mounts=[(Path("/r/h.cfg"), "/etc/h.cfg")]),
            "docker run --rm --name p --log-driver none --network host --cpuset-cpus 1 --ulimit nofile=65536:65536"
            " --mount type=bind,source=/r/h.cfg,target=/etc/h.cfg,readonly h@sha256:y -db".split(),
        )
        # Two descriptors per client connection, for S2's largest step.
        self.assertGreaterEqual(run.PROXY_NOFILE, 2 * run.PROXY_MAX_CONNECTIONS)
        self.assertGreater(run.PROXY_MAX_CONNECTIONS, 16_384)
        # Environment variables and an entrypoint, before the image.
        self.assertEqual(
            run.docker_run_command("t@sha256:z", [1], "p", ["--c"], env=[("A", "1"), ("B", "x y")], entrypoint="/t"),
            ["docker", "run", "--rm", "--name", "p", "--log-driver", "none", "--network", "host", "--cpuset-cpus", "1",
             "--ulimit", "nofile=17408:17408", "--env", "A=1", "--env", "B=x y", "--entrypoint", "/t", "t@sha256:z",
             "--c"],
        )

    def test_proxy_commands(self):
        # Sōzu's main process on the OS CPUs; its worker is moved afterwards.
        self.assertEqual(run.sozu_command(Path("/s"), Path("/r/sozu.toml"), [0, 7, 8, 15]),
                         "taskset -c 0,7,8,15 /s start --config /r/sozu.toml".split())
        docker = "docker run --rm --name n --log-driver none --network host --cpuset-cpus 1 --ulimit nofile=65536:65536"
        mount = "--mount type=bind,source={},target={},readonly"
        # HAProxy without its master process: a path, not `haproxy`, past the entrypoint.
        self.assertEqual(
            run.container_command(run.PROXIES["haproxy"], "h@sha256:x", [1], "n", [Path("/r/haproxy.cfg")]),
            f"{docker} {mount.format('/r/haproxy.cfg', '/usr/local/etc/haproxy/haproxy.cfg')} h@sha256:x"
            " /usr/local/sbin/haproxy -db -f /usr/local/etc/haproxy/haproxy.cfg".split(),
        )
        # nginx's binary instead of the image's script, on its rendered config.
        self.assertEqual(
            run.container_command(run.PROXIES["nginx"], "n@sha256:x", [1], "n", [Path("/r/nginx.conf")]),
            f"{docker} {mount.format('/r/nginx.conf', '/etc/nginx/nginx.conf')} --entrypoint /usr/sbin/nginx"
            " n@sha256:x -c /etc/nginx/nginx.conf".split(),
        )
        # Traefik's binary, both configs mounted, and one thread for Go code.
        self.assertEqual(
            run.container_command(run.PROXIES["traefik"], "t@sha256:x", [1], "n",
                                  [Path("/r/traefik.toml"), Path("/r/traefik-dynamic.toml")]),
            f"{docker} {mount.format('/r/traefik.toml', '/etc/traefik/traefik.toml')}"
            f" {mount.format('/r/traefik-dynamic.toml', '/etc/traefik/traefik-dynamic.toml')} --env GOMAXPROCS=1"
            " --entrypoint /usr/local/bin/traefik t@sha256:x --configFile=/etc/traefik/traefik.toml".split(),
        )
        # A relative config path is mounted by its absolute path.
        command = run.container_command(run.PROXIES["nginx"], "n", [1], "n", [Path("nginx.conf")])
        self.assertIn(mount.format(Path("nginx.conf").resolve(), "/etc/nginx/nginx.conf"), shlex.join(command))
        with self.assertRaisesRegex(BenchError, "sozu does not run in a container"):
            run.container_command(run.PROXIES["sozu"], "x", [1], "n", [])

    def test_proxies(self):
        self.assertEqual(run.DEFAULT_PROXY, "baseline")
        self.assertEqual({name: (p.kind, p.configs, p.image) for name, p in run.PROXIES.items()}, {
            "baseline": ("none", (), None),
            "sozu": ("native", ("sozu.toml",), None),
            "haproxy": ("container", ("haproxy.cfg",), "haproxy"),
            "nginx": ("container", ("nginx.conf",), "nginx"),
            "traefik": ("container", ("traefik.toml", "traefik-dynamic.toml"), "traefik"),
        })
        # Only nginx's container process is a master: its worker is sampled.
        self.assertEqual({name for name, p in run.PROXIES.items() if p.container and p.container.worker}, {"nginx"})
        for proxy in run.PROXIES.values():
            self.assertEqual(proxy.kind == "container", proxy.container is not None, proxy.name)
            self.assertEqual(proxy.kind == "container", proxy.image is not None, proxy.name)
            for config in proxy.configs:
                self.assertTrue((run.CONFIGS_DIR / config).is_file(), config)
            if proxy.container:
                # The container's command reads its first config, where it is mounted.
                main = f"{proxy.container.config_dir}/{proxy.configs[0]}"
                self.assertTrue(any(arg.endswith(main) for arg in proxy.container.args), proxy.name)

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
                         (["baseline"], [20000], 64, "/1kib", 70, 10))
        self.assertEqual((args.client, args.repetitions), (["oha"], 1))
        args = run.parse_args(["--rate", "1000", "2000", "--duration", "20", "--warmup", "0"])
        self.assertEqual((args.rate, args.duration, args.warmup), ([1000, 2000], 20, 0))
        args = run.parse_args(["--rate", "1", "--client", "oha-prealloc", "oha", "--repetitions", "3"])
        self.assertEqual((args.client, args.repetitions), (["oha-prealloc", "oha"], 3))
        # Any warm-up below the duration goes.
        self.assertEqual(run.parse_args(["--rate", "1", "--client", "oha", "--warmup", "20"]).warmup, 20)
        args = run.parse_args(["--rate", "1", "--proxy", "sozu", "haproxy", "--sozu-bin", "/s"])
        self.assertEqual((args.proxy, args.sozu_bin, args.smoke), (["sozu", "haproxy"], Path("/s"), False))
        # The CPU split: PLAN.md §3's by default, Sōzu's workers with the baseline beside them.
        self.assertEqual((args.proxy_cores, args.backend_cores, args.client_cores), (1, 2, 3))
        args = run.parse_args(["--rate", "1", "--proxy", "baseline", "sozu", "--sozu-bin", "/s", "--proxy-cores", "4",
                               "--backend-cores", "3", "--client-cores", "6"])
        self.assertEqual((args.proxy_cores, args.backend_cores, args.client_cores), (4, 3, 6))
        self.assertEqual(run.parse_args(["--rate", "1", "--proxy", "haproxy", "--backend-cores", "3"]).backend_cores, 3)
        # The smoke test: every endpoint, a low rate and short steps, measured from the start.
        args = run.parse_args(["--smoke", "--proxy", "sozu", "haproxy", "nginx", "traefik"])
        self.assertEqual((args.smoke, args.rate, args.duration, args.warmup, args.path, args.proxy),
                         (True, [run.SMOKE_RATE], run.SMOKE_DURATION_S, run.SMOKE_WARMUP_S, None,
                          ["sozu", "haproxy", "nginx", "traefik"]))
        self.assertEqual((run.SMOKE_RATE, run.SMOKE_DURATION_S, run.SMOKE_WARMUP_S), (100, 5, 0))
        args = run.parse_args(["--smoke", "--rate", "50", "--duration", "3", "--warmup", "1",
                               "--client", "oha-prealloc"])
        self.assertEqual((args.rate, args.duration, args.warmup, args.client), ([50], 3, 1, ["oha-prealloc"]))
        bads = (
            ["--rate", "0"], [], ["--rate"], ["--rate", "1", "--path", "/x"], ["--rate", "1", "--proxy", "envoy"],
            ["--smoke", "--path", "/1kib"],  # the smoke test runs every endpoint
            ["--smoke", "--duration", "5", "--warmup", "5"],
            ["--rate", "1", "--proxy"],
            ["--rate", "1", "--duration", "10"],  # no measured window after the 10 s warm-up
            ["--rate", "1", "--duration", "5", "--warmup", "5"],
            ["--rate", "1", "--warmup", "-1"],
            ["--rate", "1", "--client", "ab"], ["--rate", "1", "--client"], ["--rate", "1", "--repetitions", "0"],
            ["--rate", "1", "--proxy-cores", "0"], ["--rate", "1", "--backend-cores", "0"],
            ["--rate", "1", "--client-cores", "-1"],
        )
        with mock.patch("sys.stderr"):
            for bad in bads:
                with self.subTest(argv=bad), self.assertRaises(SystemExit):
                    run.parse_args(bad)


    def test_several_proxy_cores_are_for_sozu_only(self):
        for proxies, single in ((["haproxy"], "haproxy runs"), (["sozu", "nginx"], "nginx runs"),
                                (["traefik", "baseline", "haproxy"], "traefik, haproxy run")):
            err = io.StringIO()
            with self.subTest(proxies=proxies), contextlib.redirect_stderr(err), self.assertRaises(SystemExit):
                run.parse_args(["--rate", "1", "--proxy", *proxies, "--sozu-bin", "/s", "--proxy-cores", "2"])
            self.assertIn(f"--proxy-cores 2: only Sōzu runs one worker per core; {single} on one core",
                          err.getvalue())
        # The smoke test of several Sōzu workers, and the baseline at any split.
        self.assertEqual(run.parse_args(["--smoke", "--proxy", "sozu", "--proxy-cores", "2"]).proxy_cores, 2)
        self.assertEqual(run.parse_args(["--rate", "1", "--proxy-cores", "4"]).proxy_cores, 4)


class LatencyTraceTest(unittest.TestCase):
    """The latency trace's pieces in run.py: the extra /proc reads, the capacity, the dump check, the steps."""

    STAT = "1234 (latency) S 1 1234 1234 0 -1 4194560 17 0 0 0 5 3 0 0 20 0 1 0 100 0 0"

    def test_minor_faults(self):
        self.assertEqual(run.parse_proc_pid_minflt(self.STAT), 17)
        # A command name with spaces and parentheses doesn't shift the fields.
        self.assertEqual(run.parse_proc_pid_minflt(self.STAT.replace("(latency)", "(a ) b)")), 17)
        self.assertGreater(run.parse_proc_pid_minflt(Path("/proc/self/stat").read_text()), 0)
        with self.assertRaises(BenchError):
            run.parse_proc_pid_minflt("1 (x) S")

    def test_runqueue_wait(self):
        self.assertEqual(run.parse_runqueue_wait("12345 678 9\n"), 678)
        self.assertGreaterEqual(run.parse_runqueue_wait(Path("/proc/self/schedstat").read_text()), 0)
        for bad in ("", "1 2", "a b c"):
            with self.subTest(text=bad), self.assertRaises(BenchError):
                run.parse_runqueue_wait(bad)

    def test_nonvoluntary_switches(self):
        status = "voluntary_ctxt_switches:\t5\nnonvoluntary_ctxt_switches:\t12\n"
        self.assertEqual(run.parse_nonvoluntary_switches(status), 12)
        self.assertGreaterEqual(run.parse_nonvoluntary_switches(Path("/proc/self/status").read_text()), 0)
        with self.assertRaises(BenchError):
            run.parse_nonvoluntary_switches("voluntary_ctxt_switches:\t5\n")

    def test_window_delta(self):
        samples = [{"k": 10, "x": 3}, {"k": 20, "x": None}, {"k": 30, "x": 10}]
        self.assertEqual(run.window_delta(samples, "x", 10, 30), 7)
        self.assertIsNone(run.window_delta(samples, "x", 10, 20))  # unread
        self.assertIsNone(run.window_delta(samples, "x", 10, 40))  # no sample
        self.assertIsNone(run.window_delta(samples, "x", 30, 10))
        self.assertIsNone(run.window_delta(samples, "y", 10, 30))

    def test_capacity(self):
        # Every request oha may send, with 10% and 10,000 records of margin.
        self.assertEqual(run.trace_capacity(20_000, 70), 1_550_000)
        self.assertEqual(run.trace_capacity(100, 5), 10_550)
        with self.assertRaisesRegex(BenchError, "needs 19260000 records, more than Sōzu's 16000000"):
            run.trace_capacity(250_000, 70)

    def test_feature(self):
        self.assertTrue(run.has_trace_feature("+jemallocator +crypto-ring -tui +latency-trace"))
        self.assertFalse(run.has_trace_feature("+jemallocator +crypto-ring -latency-trace"))
        self.assertFalse(run.has_trace_feature(None))

    def write_dump(self, directory: Path, records: int, extra: bytes = b"", **header: object) -> Path:
        fields = {"format": 1, "record_words": 15, "records": records, "dropped": 0, **header}
        path = directory / "latency-42.bin"
        path.write_bytes(json.dumps(fields).encode() + b"\n" + bytes(records * 15 * 8) + extra)
        return path

    def test_a_good_dump_has_no_problem(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write_dump(Path(tmp), 3)
            header, offset = run.read_trace_header(path)
            self.assertEqual((header["records"], offset), (3, len(path.read_bytes()) - 3 * 15 * 8))
            self.assertEqual(run.check_trace_dump(path, True),
                             {"path": "latency-42.bin", "records": 3, "dropped": 0, "problems": []})

    def test_dump_problems(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            missing = run.check_trace_dump(directory / "latency-1.bin", False)
            self.assertEqual(missing["problems"], ["the worker did not stop by itself", "no dump"])
            cases = {
                "truncated": (dict(records=3, extra=b""), 2, "bytes, the header announces"),
                "longer": (dict(records=1, extra=b"x"), 1, "bytes, the header announces"),
                "dropped": (dict(records=1, dropped=5), 1, "5 records dropped"),
                "format": (dict(records=1, format=2), 1, "format 2 with 15 words per record"),
                "words": (dict(records=1, record_words=13), 1, "with 13 words per record"),
                "count": (dict(records=-1), 0, "bad record count -1"),
            }
            for name, (fields, written, message) in cases.items():
                with self.subTest(case=name):
                    fields = dict(fields)
                    extra = fields.pop("extra", b"")
                    path = self.write_dump(directory, written, extra)
                    header = {"format": 1, "record_words": 15, "dropped": 0, **fields}
                    path.write_bytes(json.dumps(header).encode() + b"\n" + bytes(written * 15 * 8) + extra)
                    problems = run.check_trace_dump(path, True)["problems"]
                    self.assertTrue(any(message in problem for problem in problems), problems)
            for garbage in (b"no newline", b"[1, 2]\n", b"not json\n"):
                with self.subTest(garbage=garbage):
                    path = directory / "latency-42.bin"
                    path.write_bytes(garbage)
                    self.assertEqual(len(run.check_trace_dump(path, True)["problems"]), 1)

    def test_faults_check(self):
        self.assertTrue(run.trace_faults_check([0], 1_000_000)["passed"])
        self.assertTrue(run.trace_faults_check([10_000], 1_000_000)["passed"])
        # A buffer faulting in as it fills: one fault per 34 records.
        self.assertFalse(run.trace_faults_check([1_000_000 // 34], 1_000_000)["passed"])
        self.assertFalse(run.trace_faults_check([None], 1_000_000)["passed"])
        # One worker: its count, as before multi-worker runs.
        self.assertEqual(run.trace_faults_check([7], 1_000_000), {
            "value": 7, "limit": 10_000.0, "unit": "minor page faults of the worker in the CPU window, at most",
            "passed": True})  # fmt: skip
        # Four workers: each held to its even share of the requests.
        check = run.trace_faults_check([0, 2500, 3, 1], 1_000_000)
        self.assertEqual((check["value"], check["limit"], check["passed"]), ([0, 2500, 3, 1], 2500.0, True))
        self.assertIn("each worker", check["unit"])
        # One worker of four whose buffer faults in as it fills, at half its share.
        self.assertFalse(run.trace_faults_check([0, 250_000 // 2 // 34, 0, 0], 1_000_000)["passed"])
        self.assertFalse(run.trace_faults_check([0, 2501, 0, 0], 1_000_000)["passed"])
        self.assertFalse(run.trace_faults_check([0, None], 1_000_000)["passed"])
        with self.assertRaisesRegex(BenchError, "at least one worker"):
            run.trace_faults_check([], 1_000_000)

    def test_one_start_per_step(self):
        specs = run.plan_steps([1000, 2000], ["oha"], 2, ["baseline", "sozu"], ["/1kib"], 64, 70, 10)
        self.assertEqual([len(block) for block in run.proxy_blocks(specs, False)], [2, 2, 2, 2])
        self.assertEqual([len(block) for block in run.proxy_blocks(specs, True)], [1] * 8)
        # A rate given twice still gets two starts.
        specs = run.plan_steps([1000, 1000], ["oha"], 1, ["sozu"], ["/1kib"], 64, 70, 10)
        self.assertEqual([len(block) for block in run.proxy_blocks(specs, True)], [1, 1])
        self.assertEqual(run.instance_name(2, "sozu", None), "proxies/r2-sozu")
        self.assertEqual(run.instance_name(2, "sozu", 7), "proxies/r2-sozu-s007")

    def test_attach_trace(self):
        meta = {"checks": {"client_cpu": {"passed": True}}, "valid": True, "invalid_reasons": []}
        run.attach_trace(meta, {"path": "latency-9.bin", "records": 5, "dropped": 0, "problems": []},
                         "proxies/r1-sozu-s001")
        self.assertEqual(meta["trace"]["dump"], "proxies/r1-sozu-s001/latency-9.bin")
        self.assertEqual((meta["valid"], meta["checks"]["trace_dump"]["passed"]), (True, True))
        run.attach_trace(meta, {"path": "latency-9.bin", "problems": ["no dump"]}, "proxies/r1-sozu-s001")
        self.assertEqual((meta["valid"], meta["invalid_reasons"]), (False, ["trace_dump"]))

    def test_several_workers_dumps(self):
        good = {"path": "latency-9.bin", "records": 5, "dropped": 0, "problems": []}
        other = {"path": "latency-10.bin", "records": 3, "dropped": 0, "problems": []}
        self.assertIs(run.combine_trace_dumps([good]), good)  # one worker: its record, as before
        trace = run.combine_trace_dumps([good, other])
        self.assertEqual(trace, {"records": 8, "dropped": 0, "problems": [], "dumps": [good, other]})
        meta = {"checks": {}, "valid": True, "invalid_reasons": []}
        run.attach_trace(meta, trace, "proxies/r1-sozu-s001")
        self.assertEqual([dump["dump"] for dump in meta["trace"]["dumps"]],
                         ["proxies/r1-sozu-s001/latency-9.bin", "proxies/r1-sozu-s001/latency-10.bin"])
        self.assertNotIn("dump", meta["trace"])
        self.assertEqual((meta["valid"], meta["trace"]["records"]), (True, 8))
        # One worker's missing dump: its problems, named, make the step invalid.
        missing = {"path": "latency-11.bin", "records": None, "dropped": None,
                   "problems": ["the worker did not stop by itself", "no dump"]}
        trace = run.combine_trace_dumps([good, missing])
        self.assertEqual((trace["records"], trace["dropped"]), (None, None))
        self.assertEqual(trace["problems"], ["latency-11.bin: the worker did not stop by itself",
                                             "latency-11.bin: no dump"])
        run.attach_trace(meta, trace, "proxies/r1-sozu-s001")
        self.assertEqual((meta["valid"], meta["invalid_reasons"]), (False, ["trace_dump"]))

    def test_trace_arguments(self):
        args = run.parse_args(["--rate", "1", "--proxy", "baseline", "sozu", "--sozu-bin", "/s", "--trace"])
        self.assertEqual((args.trace, args.restart_per_step), (True, True))
        args = run.parse_args(["--rate", "1", "--proxy", "haproxy", "--restart-per-step"])
        self.assertEqual((args.trace, args.restart_per_step), (False, True))
        self.assertFalse(run.parse_args(["--rate", "1"]).restart_per_step)
        bads = (
            ["--rate", "1", "--proxy", "sozu", "--trace"],  # no --sozu-bin
            ["--rate", "1", "--proxy", "baseline", "--sozu-bin", "/s", "--trace"],  # no Sōzu to trace
            ["--rate", "1", "--proxy", "sozu", "haproxy", "--sozu-bin", "/s", "--trace"],
        )
        with mock.patch("sys.stderr"):
            for bad in bads:
                with self.subTest(argv=bad), self.assertRaises(SystemExit):
                    run.parse_args(bad)


class ConfigTest(unittest.TestCase):
    def test_render_config(self):
        self.assertEqual(run.render_config("a ${x} b $${y} ${x}", {"x": "1"}, "t"), "a 1 b ${y} 1")
        cases = {
            ("${x} ${y}", ("x",)): "t: no value for y",
            ("${x}", ("x", "z")): "t: no placeholder for z",
            ("cost: 5$ ${x}", ("x",)): "t: a '\\$' that is not a \\$\\{placeholder\\}",
        }
        for (text, names), message in cases.items():
            with self.subTest(text=text), self.assertRaisesRegex(BenchError, message):
                run.render_config(text, {name: "v" for name in names}, "t")

    def test_proxy_config_values(self):
        self.assertEqual(run.proxy_config_values("haproxy.cfg", "127.0.0.1:1", "127.0.0.1:2"),
                         {"listen_address": "127.0.0.1:1", "backend_address": "127.0.0.1:2",
                          "max_connections": "20000"})
        self.assertEqual(run.proxy_config_values("sozu.toml", "l", "b", "/t/sozu.sock"),
                         {"listen_address": "l", "backend_address": "b", "max_connections": "20000",
                          "command_socket": "/t/sozu.sock", "max_buffers": "40000", "worker_count": "1"})
        # One Sōzu worker per proxy core.
        self.assertEqual(run.proxy_config_values("sozu.toml", "l", "b", "/s", workers=4)["worker_count"], "4")
        with self.assertRaisesRegex(BenchError, "Sōzu's config needs a command socket"):
            run.proxy_config_values("sozu.toml", "l", "b")
        # The other proxies' configs run on one core.
        for template in ("haproxy.cfg", "nginx.conf", "traefik.toml", "traefik-dynamic.toml"):
            with self.subTest(template=template), self.assertRaisesRegex(BenchError, "runs on one core"):
                run.proxy_config_values(template, "l", "b", workers=2)
        # nginx counts its backend connections in worker_connections.
        self.assertEqual(run.proxy_config_values("nginx.conf", "l", "b"),
                         {"listen_address": "l", "backend_address": "b", "max_connections": "20000",
                          "worker_connections": "40000", "nofile": "65536"})
        # Traefik: the static config listens and names the dynamic one, which has the backend.
        self.assertEqual(run.proxy_config_values("traefik.toml", "l", "b"),
                         {"listen_address": "l", "dynamic_config": "/etc/traefik/traefik-dynamic.toml"})
        self.assertEqual(run.proxy_config_values("traefik-dynamic.toml", "l", "b"),
                         {"backend_address": "b", "max_connections": "20000"})
        # Every template of every proxy renders with exactly its values
        # (render_config refuses a missing or an unused one).
        for proxy in run.PROXIES.values():
            for config in proxy.configs:
                with self.subTest(config=config):
                    self.assertNotIn("${", self.render(config))

    def render(self, template: str) -> str:
        values = run.proxy_config_values(template, "127.0.0.1:8080", "127.0.0.1:9090", "/tmp/x/sozu.sock")
        return run.render_config((run.CONFIGS_DIR / template).read_text(), values, template)

    def directives(self, template: str) -> list[str]:
        """The config's lines without comments and blank lines, stripped."""
        return [line.strip() for line in self.render(template).splitlines()
                if line.strip() and not line.strip().startswith("#")]

    def test_sozu_config_follows_plan_section_3(self):
        config = tomllib.loads(self.render("sozu.toml"))
        self.assertEqual(config["command_socket"], "/tmp/x/sozu.sock")
        self.assertEqual((config["worker_count"], config["worker_automatic_restart"],
                          config["handle_process_affinity"]), (1, False, False))
        values = run.proxy_config_values("sozu.toml", "127.0.0.1:8080", "127.0.0.1:9090", "/s", workers=4)
        rendered = tomllib.loads(run.render_config((run.CONFIGS_DIR / "sozu.toml").read_text(), values, "sozu.toml"))
        self.assertEqual(rendered["worker_count"], 4)
        # Access logs off: a successful request is logged at info.
        self.assertEqual(config["log_level"], "warn")
        self.assertNotIn("access_logs_target", config)
        self.assertGreater(config["max_connections"], 16_384)
        self.assertGreaterEqual(config["max_buffers"], 2 * config["max_connections"])
        self.assertGreaterEqual(config["buffer_size"], 16_393)  # CLAUDE.md: HTTP/2's minimum
        self.assertEqual((config["front_timeout"], config["back_timeout"], config["connect_timeout"],
                          config["request_timeout"]), (60, 30, 3, 10))
        (listener,) = config["listeners"]
        self.assertEqual(listener, {"protocol": "http", "address": "127.0.0.1:8080",
                                    "forwarded_headers": "x_forwarded"})
        (cluster,) = config["clusters"].values()
        self.assertEqual(cluster["frontends"], [{"address": "127.0.0.1:8080", "hostname": "127.0.0.1"}])
        self.assertEqual([b["address"] for b in cluster["backends"]], ["127.0.0.1:9090"])

    def test_haproxy_config_follows_plan_section_3(self):
        lines = self.directives("haproxy.cfg")
        for expected in ("nbthread 1", "mode http", "option http-keep-alive", "http-reuse safe",
                         "bind 127.0.0.1:8080", "server backend 127.0.0.1:9090", "option forwardfor",
                         "timeout connect 3s", "timeout client 60s", "timeout server 30s",
                         "timeout http-request 10s", "timeout http-keep-alive 60s"):
            self.assertIn(expected, lines)
        self.assertEqual(lines.count("maxconn 20000"), 2)  # global and defaults
        # Logging off: no log line anywhere.
        self.assertFalse([line for line in lines if line.split()[0] == "log" or "log global" in line])
        # http-request rules are refused in an unnamed defaults section.
        self.assertLess(lines.index("frontend latency"), lines.index("option forwardfor"))

    def test_nginx_config_follows_plan_section_3(self):
        lines = self.directives("nginx.conf")
        for expected in (
            # One worker, under its master, in the foreground; no access log,
            # errors from `warn` on, to the container's stderr.
            "daemon off;", "worker_processes 1;", "user nginx;", "access_log off;", "error_log stderr warn;",
            # 20,000 client connections and their backend connections.
            "worker_rlimit_nofile 65536;", "worker_connections 40000;",
            "listen 127.0.0.1:8080;", "server 127.0.0.1:9090;", "proxy_pass http://latency_backend;",
            # Backend keep-alive, with a cache that never limits the pool.
            "keepalive 20000;", "proxy_http_version 1.1;", 'proxy_set_header Connection "";',
            # The client's Host and the forwarding headers of the other proxies.
            "proxy_set_header Host $http_host;", "proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;",
            "proxy_set_header X-Forwarded-Proto $scheme;", "proxy_set_header X-Forwarded-Port $server_port;",
            "proxy_pass_header Server;",
            # Streamed through one 16 KiB buffer, like Sōzu's and HAProxy's.
            "proxy_buffering off;", "proxy_buffer_size 16k;", "proxy_buffers 8 16k;",
            # Sōzu's timeouts.
            "client_header_timeout 10s;", "client_body_timeout 60s;", "send_timeout 60s;",
            "proxy_connect_timeout 3s;", "proxy_read_timeout 30s;", "proxy_send_timeout 30s;",
        ):
            self.assertIn(expected, lines)
        # 60 s for an idle connection on both sides, and no request or
        # lifetime limit where nginx's defaults would close a connection after
        # 1,000 requests or 1 h.
        self.assertEqual(lines.count("keepalive_timeout 60s;"), 2)
        self.assertEqual(lines.count("keepalive_requests 1000000000;"), 2)
        self.assertEqual(lines.count("keepalive_time 7d;"), 2)
        # One of them in the upstream block: backend connections live for a
        # whole block of steps, not only for one step.
        upstream = lines.index("upstream latency_backend {")
        self.assertIn("keepalive_time 7d;", lines[upstream:lines.index("server {")])
        # Each connection accepted on its own wake-up, nginx's default
        # (PLAN.md §3, known differences).
        self.assertFalse([line for line in lines if line.split()[0] == "multi_accept"])
        # nginx's production mode (a master), and nothing written to disk.
        self.assertFalse([line for line in lines if line.split()[0] in ("master_process", "proxy_temp_path",
                                                                         "proxy_cache_path", "access_log")
                          and line != "access_log off;"])
        # Directives are where nginx accepts them.
        self.assertLess(lines.index("events {"), lines.index("worker_connections 40000;"))
        self.assertLess(lines.index("upstream latency_backend {"), lines.index("keepalive 20000;"))
        self.assertLess(lines.index("location / {"), lines.index("proxy_buffering off;"))

    def test_traefik_config_follows_plan_section_3(self):
        static = tomllib.loads(self.render("traefik.toml"))
        # No version check, no telemetry, no API, no access log, nothing but
        # one entry point and the file provider.
        self.assertEqual(static["global"], {"checkNewVersion": False, "sendAnonymousUsage": False})
        self.assertEqual(set(static), {"global", "log", "entryPoints", "providers"})
        self.assertEqual(static["log"], {"level": "WARN", "noColor": True})
        (name, entry), = static["entryPoints"].items()
        self.assertEqual(entry["address"], "127.0.0.1:8080")
        self.assertEqual(entry["transport"]["respondingTimeouts"],
                         {"readTimeout": "10s", "writeTimeout": "0s", "idleTimeout": "60s"})
        # The dynamic config, read once from where run.py mounts it.
        traefik = run.PROXIES["traefik"]
        self.assertEqual(static["providers"], {"file": {
            "filename": f"{traefik.container.config_dir}/{traefik.configs[1]}", "watch": False}})

        dynamic = tomllib.loads(self.render("traefik-dynamic.toml"))
        self.assertEqual(set(dynamic), {"http"})
        (router,) = dynamic["http"]["routers"].values()
        self.assertEqual(router["entryPoints"], [name])
        self.assertEqual(router["rule"], "PathPrefix(`/`)")
        service = dynamic["http"]["services"][router["service"]]["loadBalancer"]
        self.assertEqual(service["servers"], [{"url": "http://127.0.0.1:9090"}])
        self.assertIs(service["passHostHeader"], True)
        self.assertNotIn("healthCheck", service)
        # A backend pool that the client connections can never exhaust, and Sōzu's timeouts.
        transport = dynamic["http"]["serversTransports"][service["serversTransport"]]
        self.assertEqual(transport, {"maxIdleConnsPerHost": 20000, "forwardingTimeouts": {
            "dialTimeout": "3s", "responseHeaderTimeout": "30s"}})
        # The X-Forwarded headers the other proxies add, and no others.
        (middleware,) = router["middlewares"]
        self.assertEqual(dynamic["http"]["middlewares"][middleware], {"headers": {"customRequestHeaders": {
            "X-Forwarded-Host": "", "X-Forwarded-Server": "", "X-Real-Ip": ""}}})


class ChecksTest(unittest.TestCase):
    def requests(self, status: dict[str, int], sizes: dict[str, int]) -> dict:
        return {"rows": sum(status.values()), "status_all": status, "bytes_all": sizes}

    def test_correctness(self):
        check = run.correctness_check(self.requests({"200": 10}, {"1024": 10}), 1024)
        self.assertEqual(check["value"], {"rows": 10, "wrong_status": 0, "wrong_size": 0})
        self.assertEqual(check["limit"], {"status": 200, "bytes": 1024})
        self.assertTrue(check["passed"])
        for status, sizes, expected, wrong in (
            ({"200": 9, "502": 1}, {"1024": 10}, 1024, (1, 0)),
            ({"200": 10}, {"1024": 9, "0": 1}, 1024, (0, 1)),
            ({"200": 10}, {"1024": 10}, 0, (0, 10)),
            ({"503": 2}, {"0": 2}, 0, (2, 0)),
        ):
            with self.subTest(status=status, sizes=sizes):
                check = run.correctness_check(self.requests(status, sizes), expected)
                self.assertEqual((check["value"]["wrong_status"], check["value"]["wrong_size"]), wrong)
                self.assertFalse(check["passed"])
        # No row at all is not a correctness failure: the rate checks catch it.
        self.assertTrue(run.correctness_check(self.requests({}, {}), 0)["passed"])

    def test_correctness_counts_every_row_of_the_csv(self):
        # A wrong answer in the warm-up or after the window still fails.
        data = csv_text([1.0], "200", "1") + csv_text([20.0, 75.0], "200", "1024")[len(run.OHA_CSV_HEADER) + 1:]
        summary = run.summarize_csv([data], 10, 70)
        self.assertEqual((summary.status_all, summary.bytes_all), ({"200": 3}, {"1": 1, "1024": 2}))
        self.assertEqual(summary.bytes, {"1024": 1})
        requests = run.request_accounting(summary, 1, 10, 70)
        self.assertEqual((requests["status_all"], requests["bytes_all"]), ({"200": 3}, {"1": 1, "1024": 2}))
        check = run.correctness_check(requests, 1024)
        self.assertEqual((check["value"], check["passed"]), ({"rows": 3, "wrong_status": 0, "wrong_size": 1}, False))

    def test_shortfall(self):
        self.assertTrue(run.shortfall_check(0)["passed"])
        self.assertFalse(run.shortfall_check(1)["passed"])
        # More rows than scheduled is not "every request came back" either.
        self.assertFalse(run.shortfall_check(-1)["passed"])

    def test_measurement_blockers(self):
        governor = {"powersave": "0-15"}
        problems = ["cpu0: governor 'powersave', expected 'performance'"]
        self.assertEqual(run.measurement_blockers([], {"performance": "0-15"}, smoke=False), [])
        with self.assertRaisesRegex(BenchError, "CPU governor must be 'performance' on every CPU:\n  cpu0"):
            run.measurement_blockers(problems, governor, smoke=False)
        # The smoke test runs on any governor, and is never a measurement.
        self.assertEqual(run.measurement_blockers([], {"performance": "0-15"}, smoke=True),
                         ["smoke test: a functional check at a low rate, not a measurement"])
        self.assertEqual(run.measurement_blockers(problems, governor, smoke=True),
                         ["smoke test: a functional check at a low rate, not a measurement",
                          "CPU governor not 'performance' everywhere: powersave on 0-15"])

    def test_smoke_verdict(self):
        self.assertEqual(run.smoke_verdict([("a", {"valid": True}), ("b", {"valid": True})]),
                         {"passed": True, "steps": 2, "failed": {}})
        self.assertEqual(run.smoke_verdict([("a", {"valid": True}), ("b", {"valid": False,
                                                                          "invalid_reasons": ["shortfall"]})]),
                         {"passed": False, "steps": 2, "failed": {"b": ["shortfall"]}})
        self.assertFalse(run.smoke_verdict([])["passed"])


class ProcTest(unittest.TestCase):
    def test_parse_proc_pid_identity(self):
        rest = " ".join(["0"] * 40)
        self.assertEqual(run.parse_proc_pid_identity(f"12 (a) b (c)) S 7 12 12 {rest}"), ("S", 7, 12))
        self.assertEqual(run.parse_proc_pid_identity(Path("/proc/self/stat").read_text())[1], os.getppid())
        for bad in ("", "1 (x) S", "1 (x) S y 2"):
            with self.subTest(bad=bad), self.assertRaisesRegex(BenchError, "unexpected /proc/<pid>/stat"):
                run.parse_proc_pid_identity(bad)

    def test_parse_vm_rss_kib(self):
        self.assertEqual(run.parse_vm_rss_kib("Name:\tx\nVmRSS:\t   15284 kB\nThreads:\t1\n"), 15284)
        self.assertGreater(run.parse_vm_rss_kib(Path("/proc/self/status").read_text()), 0)
        with self.assertRaisesRegex(BenchError, "no VmRSS"):
            run.parse_vm_rss_kib("Name:\tkthread\n")

    def test_children_and_identity(self):
        child = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(30)"])
        self.addCleanup(child.wait)
        self.addCleanup(child.kill)
        self.assertIn(child.pid, run.child_pids(os.getpid()))
        self.assertTrue(run.is_running(run.proc_identity(child.pid)))
        self.assertEqual(run.thread_ids(child.pid), [child.pid])
        self.assertEqual(run.affinity(child.pid), run.format_cpu_list(sorted(os.sched_getaffinity(0))))
        child.kill()
        time.sleep(0.2)
        # A zombie (not reaped yet) is no longer a running child.
        self.assertEqual(run.proc_identity(child.pid)[0], "Z")
        self.assertFalse(run.is_running(run.proc_identity(child.pid)))
        self.assertNotIn(child.pid, run.child_pids(os.getpid()))
        child.wait()
        self.assertIsNone(run.proc_identity(child.pid))
        self.assertFalse(run.is_running(None))
        self.assertEqual(run.thread_ids(child.pid), [])
        self.assertIsNone(run.affinity(None))
        self.assertIsNone(run.affinity(child.pid))  # gone

    def test_pin_threads(self):
        with mock.patch.object(run, "thread_ids", side_effect=[[5, 6], [5, 6, 7], [5, 6, 7]]), \
                mock.patch.object(run.os, "sched_setaffinity") as setaffinity:
            # A thread started while the others were moved is moved too.
            self.assertEqual(run.pin_threads(5, (1,)), [5, 6, 7])
        self.assertEqual([c.args for c in setaffinity.call_args_list], [(5, (1,)), (6, (1,)), (7, (1,))])
        with mock.patch.object(run, "thread_ids", return_value=[]), \
                self.assertRaisesRegex(BenchError, "process 5 is gone"):
            run.pin_threads(5, (1,))
        with mock.patch.object(run, "thread_ids", side_effect=[[n] for n in range(100)]), \
                mock.patch.object(run.os, "sched_setaffinity"), \
                self.assertRaisesRegex(BenchError, "keeps starting threads"):
            run.pin_threads(5, (1,))
        # A thread that exits before it is moved is skipped.
        with mock.patch.object(run, "thread_ids", side_effect=[[5, 6], [5]]), \
                mock.patch.object(run.os, "sched_setaffinity", side_effect=[None, ProcessLookupError]):
            self.assertEqual(run.pin_threads(5, (1,)), [5])

    def test_wait_gone(self):
        child = subprocess.Popen([sys.executable, "-I", "-c", "import time; time.sleep(30)"],
                                 start_new_session=True)
        self.addCleanup(child.wait)
        self.assertEqual(run.proc_identity(child.pid)[2], child.pid)
        # Of another group: never signalled, and taken for gone (a reused pid).
        self.assertTrue(run.wait_gone(child.pid, child.pid + 1, 1))
        self.assertIsNone(child.poll())
        # Still there after the timeout: killed.
        self.assertFalse(run.wait_gone(child.pid, child.pid, 0.2))
        self.assertEqual(child.wait(5), -signal.SIGKILL)
        self.assertTrue(run.wait_gone(child.pid, child.pid, 1))

    def test_log_tail(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.log"
            self.assertEqual(run.log_tail(path), "")
            path.write_text("a" * 10 + "\nend\n")
            self.assertEqual(run.log_tail(path, 5), "a\nend")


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


# The backend's endpoints, as run.BACKEND_BODY_BYTES, with an HTTP/1.1
# server; "-wrong" answers /1mib one byte short.
FAKE_BACKEND = """\
import http.server, sys, time
mode = sys.argv[0].rsplit("-", 1)[-1]
if mode == "crash":
    print("cannot listen", file=sys.stderr)
    sys.exit(1)
if mode == "silent":
    time.sleep(60)
SIZES = {"/0b": 0, "/1kib": 1024, "/100kib": 102400, "/1mib": 1048576 - (mode == "wrong")}
class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_GET(self):
        size = SIZES.get(self.path)
        self.send_response(404 if size is None else 200)
        self.send_header("Content-Length", str(size or 0))
        self.end_headers()
        self.wfile.write(b"x" * (size or 0))
    def log_message(self, *args):
        pass
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
print(f"listening on 127.0.0.1:{server.server_address[1]}", flush=True)
if mode == "dies":
    time.sleep(0.2)
    sys.exit(3)
server.serve_forever()
"""

# A proxy: `FAKE_FORWARDER <listen IP:PORT> <backend IP:PORT>` forwards GETs.
# It listens with SO_REUSEPORT, like a Sōzu worker, so that several can share
# the address.
FAKE_FORWARDER = """\
import http.client, http.server, sys
class Server(http.server.ThreadingHTTPServer):
    allow_reuse_port = True
listen_host, listen_port = sys.argv[1].rsplit(":", 1)
backend_host, backend_port = sys.argv[2].rsplit(":", 1)
class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_GET(self):
        upstream = http.client.HTTPConnection(backend_host, int(backend_port), timeout=5)
        upstream.request("GET", self.path)
        response = upstream.getresponse()
        body = response.read()
        upstream.close()
        self.send_response(response.status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
Server((listen_host, int(listen_port)), Handler).serve_forever()
"""

# Sōzu's main process: reads the rendered config and forks its worker_count
# "workers", each a forwarder with a listener of its own on the address.
# FAKE_SOZU_MODE "crash" exits at once, "no-worker" starts none, "deaf" makes
# every worker but the first one only wait, never listening. SIGTERM stops the
# workers, then the main process; in "orphan" mode it kills the main process
# alone.
FAKE_SOZU = """\
import json, os, signal, subprocess, sys, time, tomllib
if sys.argv[1:] == ["--version"]:
    features = os.environ.get("FAKE_SOZU_FEATURES", "+jemallocator +crypto-ring")
    sys.exit(print(f"sozu 9.9.9 (fake bench/http-latency)\\n{features}"))
assert sys.argv[1:3] == ["start", "--config"], sys.argv
with open(sys.argv[3], "rb") as f:
    config = tomllib.load(f)
mode = os.environ.get("FAKE_SOZU_MODE", "ok")
if mode == "crash":
    sys.exit(print("cannot load the config", flush=True) or 1)
if mode == "no-worker":
    time.sleep(60)
(cluster,) = config["clusters"].values()
forwarder = [sys.executable, "-I", os.environ["FAKE_FORWARDER"], config["listeners"][0]["address"],
             cluster["backends"][0]["address"]]
waiter = [sys.executable, "-I", "-c", "import signal; signal.pause()"]
workers = [subprocess.Popen(forwarder if i == 0 or mode != "deaf" else waiter) for i in range(config["worker_count"])]
def stop(*_):
    for worker in workers:
        worker.terminate()
        worker.wait()
        # A traced worker dumps two empty records when it stops, and says
        # what capacity it was given.
        if os.environ.get("SOZU_LATENCY_TRACE_DIR"):
            header = {"format": 1, "record_words": 15, "records": 2, "dropped": 0,
                      "capacity": os.environ["SOZU_LATENCY_TRACE_CAPACITY"]}
            with open(os.path.join(os.environ["SOZU_LATENCY_TRACE_DIR"], f"latency-{worker.pid}.bin"), "wb") as f:
                f.write(json.dumps(header).encode() + b"\\n" + bytes(2 * 15 * 8))
    sys.exit(0)
if mode != "orphan":
    signal.signal(signal.SIGTERM, stop)
while True:
    signal.pause()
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
if sys.argv[1] in ("rm", "stop"):  # rm -f kills, stop terminates
    try:
        with open(f"{log}.{sys.argv[-1]}.pid") as f:
            pid = int(f.read())
    except FileNotFoundError:
        sys.exit(f"No such container: {sys.argv[-1]}")
    try:
        os.kill(pid, signal.SIGKILL if sys.argv[1] == "rm" else signal.SIGTERM)
    except ProcessLookupError:
        pass
    os.remove(f"{log}.{sys.argv[-1]}.pid")
    with open(log, "a") as f:
        f.write(f"removed {sys.argv[-1]}\\n")
    sys.exit(0)
if sys.argv[1] == "version":
    sys.exit(print("27.3.1"))
if sys.argv[1:3] == ["image", "inspect"]:
    if os.environ.get("FAKE_DOCKER_PULLED") != "1" and os.path.exists(log + ".absent"):
        sys.exit("No such image")
    # An image id is its own id; a tag or digest reference is FAKE_TAG_ID.
    ref = sys.argv[-1]
    image_id = ref if ref.startswith("sha256:") else os.environ.get("FAKE_TAG_ID", "sha256:id")
    sys.exit(print(json.dumps({"Id": image_id, "RepoDigests": [ref], "Config": {"Labels": {"l": "v"}}})))
if sys.argv[1] == "pull":
    os.remove(log + ".absent")
    sys.exit(0)
PROXY = {"/usr/local/sbin/haproxy": "haproxy", "/usr/sbin/nginx": "nginx", "/usr/local/bin/traefik": "traefik"}
proxy = next((PROXY[arg] for arg in sys.argv if arg in PROXY), None)
if proxy:  # a proxy's container: the forwarder, as its process (nginx: as its master's worker)
    if os.environ["FAKE_DOCKER_MODE"] == "fail":
        sys.exit(print("docker: Error response from daemon: no such image", file=sys.stderr) or 125)
    name = sys.argv[sys.argv.index("--name") + 1]
    # Each mounted config: its path in the container -> its file here.
    mounts = {}
    for i, arg in enumerate(sys.argv):
        if arg == "--mount":
            fields = dict(field.partition("=")[::2] for field in sys.argv[i + 1].split(","))
            mounts[fields["target"]] = fields["source"]
    def directives(path):
        with open(path) as f:
            return [line.split() for line in f if line.strip() and not line.lstrip().startswith("#")]
    if proxy == "haproxy":
        lines = directives(mounts[sys.argv[sys.argv.index("-f") + 1]])
        listen = next(line[1] for line in lines if line[0] == "bind")
        server = next(line[2] for line in lines if line[0] == "server")
    elif proxy == "nginx":
        lines = directives(mounts[sys.argv[sys.argv.index("-c") + 1]])
        listen = next(line[1].rstrip(";") for line in lines if line[0] == "listen")
        server = next(line[1].rstrip(";") for line in lines if line[0] == "server" and line[1] != "{")
    else:  # Traefik: the static config names the dynamic one by its path in the container
        import tomllib
        (config,) = [arg.split("=", 1)[1] for arg in sys.argv if arg.startswith("--configFile=")]
        with open(mounts[config], "rb") as f:
            static = tomllib.load(f)
        with open(mounts[static["providers"]["file"]["filename"]], "rb") as f:
            dynamic = tomllib.load(f)
        listen = static["entryPoints"]["web"]["address"]
        (service,) = dynamic["http"]["services"].values()
        server = service["loadBalancer"]["servers"][0]["url"].removeprefix("http://")
    with open(f"{log}.{name}.pid", "w") as f:
        f.write(str(os.getpid()))
    forwarder = [sys.executable, "-I", os.environ["FAKE_FORWARDER"], listen, server]
    if proxy != "nginx":
        os.execv(sys.executable, forwarder)
    # nginx's master forks its worker, and starts another (once) if it dies.
    workers = [subprocess.Popen(forwarder)]
    def stop(*_):
        for worker in workers:
            worker.terminate()
            worker.wait()
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        os.kill(os.getpid(), signal.SIGTERM)
    signal.signal(signal.SIGTERM, stop)
    os.waitpid(workers[0].pid, 0)
    workers[0].returncode = -1
    workers.append(subprocess.Popen(forwarder))
    while True:
        signal.pause()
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
# The body size of the URL's endpoint, one byte off for FAKE_DOCKER_WRONG_PATH.
path = "/" + sys.argv[-1].rsplit("/", 1)[-1]
size = {"/0b": 0, "/1kib": 1024, "/100kib": 102400, "/1mib": 1048576}[path]
size += path == os.environ.get("FAKE_DOCKER_WRONG_PATH")
print("request-start,DNS,DNS+dialup,Response-delay,request-duration,bytes,status")
for start in os.environ.get("FAKE_DOCKER_STARTS", "0.001").split(","):
    print(f"{start},0,0.0001,0.0002,0.0003,{size},200")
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
        self.sozu = write_script(self.dir / "sozu", FAKE_SOZU)
        forwarder = write_script(self.dir / "forwarder", FAKE_FORWARDER)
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
                "FAKE_FORWARDER": str(forwarder),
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
        # Which client and image ran.
        self.assertEqual((meta["client_name"], meta["client_tool"], meta["image"], meta["repetition"]),
                         ("oha", "oha", "img@sha256:x", 1))
        self.assertEqual(meta["client_args"], run.oha_args("http://127.0.0.1:9/1kib", 2, 64, 2, 3))
        self.assertEqual(meta["command"][-len(meta["client_args"]) - 1:], ["img@sha256:x", *meta["client_args"]])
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

    def test_prealloc_step_runs_its_image_with_its_option(self):
        spec = dataclasses.replace(self.MEASURED, client="oha-prealloc", repetition=2)
        meta = self.run_step("ok", spec, FAKE_DOCKER_STARTS="0.1,0.6,1.1,1.6")
        self.assertEqual((meta["client_name"], meta["client_tool"], meta["repetition"]), ("oha-prealloc", "oha", 2))
        self.assertEqual(meta["container"], "latency-oha-prealloc-20261117T000000Z-abc-001")
        self.assertEqual(meta["client_args"][-2:], ["--prefault-results", "http://127.0.0.1:9/1kib"])
        self.assertEqual(meta["requests"]["rows_window"], 4)
        self.assertEqual(sorted(os.listdir(self.step_dir)), ["oha.csv.gz", "oha.stderr", "step.json"])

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



class TargetTest(FakeToolsTest):
    """The baseline and the proxies' lifecycles, with a fake backend, Sōzu and docker."""

    def setUp(self):
        super().setUp()
        # The proxy on this process's first CPU, Sōzu's main process on all
        # of them, so that a worker left on the OS CPUs shows.
        self.os_cpus = sorted(os.sched_getaffinity(0))
        self.cpus = self.os_cpus[:1]
        self.run_dir = self.dir / "run"
        self.run_dir.mkdir()
        self.backend = self.start_backend("ok")

    def start_backend(self, mode: str) -> run.Backend:
        binary = write_script(self.dir / f"backend-{mode}", FAKE_BACKEND)
        backend = run.Backend(run.Recorder(), binary, self.cpus, self.dir / f"backend-{mode}.log")
        backend.__enter__()
        self.addCleanup(backend.stop)
        return backend

    def identity(self, name: str) -> dict:
        identity = {"kind": run.PROXIES[name].kind, "config_templates": [
            {"path": f"configs/{config}", "sha256": run.sha256_file(run.CONFIGS_DIR / config)}
            for config in run.PROXIES[name].configs]}
        if name == "sozu":
            identity["binary"] = {"path": str(self.sozu), "sha256": "ab", "version": "sozu 9.9.9", "extra": 1}
        else:
            identity["image"] = {"reference": "h@sha256:x", "id": "sha256:id", "run": "h@sha256:x"}
        return identity

    def sozu_target(self, cpus: Sequence[int] | None = None, trace_capacity: int | None = None,
                    instance: str = "proxies/r1-sozu") -> run.SozuTarget:  # fmt: skip
        return run.SozuTarget(run.Recorder(), run.PROXIES["sozu"], self.identity("sozu"), self.backend.address,
                              self.run_dir, instance, self.cpus if cpus is None else cpus, binary=self.sozu,
                              os_cpus=self.os_cpus, trace_capacity=trace_capacity)

    def container_target(self, proxy: str, repetition: int = 1) -> run.ContainerTarget:
        return run.ContainerTarget(run.Recorder(), run.PROXIES[proxy], self.identity(proxy),
                                   self.backend.address, self.run_dir, f"proxies/r{repetition}-{proxy}", self.cpus,
                                   image="h@sha256:x", container=f"latency-{proxy}-test-r{repetition}")

    def haproxy_target(self, repetition: int = 1) -> run.ContainerTarget:
        return self.container_target("haproxy", repetition)

    def config_record(self, instance: str, config: str) -> dict:
        """What a rendered config's entry in ``info["configs"]`` must be."""
        return {"path": f"{instance}/{config}", "sha256": run.sha256_file(self.run_dir / instance / config),
                "template": f"configs/{config}", "template_sha256": run.sha256_file(run.CONFIGS_DIR / config)}

    ROUTES = {path: [200, size] for path, size in run.BACKEND_BODY_BYTES.items()}

    def test_baseline_is_the_backend(self):
        target = run.Target(run.PROXIES["baseline"], {"kind": "none"}, self.backend.address, None)
        with target:
            self.assertEqual(target.base_url, "http://%s:%d" % self.backend.address)
            self.assertEqual(target.info["routes"], self.ROUTES)
            target.check_alive()
        self.assertEqual(target.step_record(), {"name": "baseline", "kind": "none", "instance": None,
                                                "address": "%s:%d" % self.backend.address, "cpus": None,
                                                "pid": None})

    def test_wait_routable_checks_every_size(self):
        wrong = self.start_backend("wrong")
        with self.assertRaisesRegex(BenchError, "nothing routes at 127.0.0.1:\\d+ after 0.2 s: GET /1mib: status"
                                                " 200 and 1048575 B, expected 200 and 1048576 B$"):
            run.wait_routable(wrong.address, lambda: None, timeout=0.2)
        routes, problems = run.route_problems(("127.0.0.1", run.free_port("127.0.0.1")))
        self.assertEqual((routes, len(problems)), ({}, 4))
        self.assertIn("Connection refused", problems[0])

    def test_wait_routable_stops_when_its_target_dies(self):
        def dead():
            raise BenchError("it died")

        with self.assertRaisesRegex(BenchError, "it died"):
            run.wait_routable(self.backend.address, dead)

    def test_sozu(self):
        if self.os_cpus == self.cpus:
            self.skipTest("needs two CPUs to tell the proxy CPU from the OS CPUs")
        target = self.sozu_target()
        with target:
            info = target.info
            master, worker = info["main_pid"], info["worker_pid"]
            # The worker is the main process's child, and what is sampled.
            self.assertEqual(run.child_pids(master), [worker])
            self.assertEqual(target.cpu_pid, worker)
            # The fake taskset pins nothing, so the main process keeps this
            # process's CPUs, the OS CPUs here; every thread of the worker
            # was moved to the proxy CPU, and to it alone.
            self.assertEqual(info["affinity"], {"main": run.format_cpu_list(self.os_cpus),
                                                "worker": run.format_cpu_list(self.cpus)})
            self.assertEqual(info["worker_threads"], run.thread_ids(worker))
            for tid in info["worker_threads"]:
                self.assertEqual(sorted(os.sched_getaffinity(tid)), self.cpus)
            self.assertEqual(info["routes"], self.ROUTES)
            self.assertEqual(info["command"], run.sozu_command(self.sozu, self.run_dir / "proxies/r1-sozu/sozu.toml",
                                                               self.os_cpus))
            # The rendered config, in the run directory, with its hash.
            config = self.run_dir / "proxies/r1-sozu/sozu.toml"
            self.assertEqual(info["configs"], [self.config_record("proxies/r1-sozu", "sozu.toml")])
            rendered = tomllib.loads(config.read_text())
            self.assertEqual(rendered["listeners"][0]["address"], info["address"])
            self.assertEqual(rendered["clusters"]["backend"]["backends"][0]["address"],
                             "%s:%d" % self.backend.address)
            socket_dir = Path(info["command_socket"]).parent
            self.assertEqual(rendered["command_socket"], info["command_socket"])
            self.assertTrue(socket_dir.is_dir())
            self.assertFalse(socket_dir.is_relative_to(run.REPO_ROOT))
            target.check_alive()
            record = target.step_record()
            self.assertEqual(record["binary"], {"path": str(self.sozu), "sha256": "ab", "version": "sozu 9.9.9"})
            self.assertEqual((record["pid"], record["cpus"], record["configs"]),
                             (worker, run.format_cpu_list(self.cpus), info["configs"]))
        self.assertEqual((info["exit_status"], info["worker_stopped"]), (0, True))
        # The per-worker record says the same.
        self.assertEqual(info["workers"], [{"pid": worker, "cpu": self.cpus[0], "threads": info["worker_threads"],
                                            "affinity": run.format_cpu_list(self.cpus), "nofile": info["worker_nofile"],
                                            "stopped": True}])  # fmt: skip
        self.assertNotIn("pids", record)
        self.assertFalse(socket_dir.exists())
        self.assertIsNone(run.proc_identity(worker))
        target.stop()  # idempotent
        self.assertEqual(info["exit_status"], 0)

    def test_sozu_with_several_workers(self):
        if len(self.os_cpus) < 3:
            self.skipTest("needs three CPUs: two proxy CPUs, told apart from the OS CPUs")
        cpus = self.os_cpus[:2]
        target = self.sozu_target(cpus, trace_capacity=1000)
        with target:
            info = target.info
            master = info["main_pid"]
            workers = run.child_pids(master)
            self.assertEqual(len(workers), 2)
            self.assertEqual(tomllib.loads((self.run_dir / "proxies/r1-sozu/sozu.toml").read_text())["worker_count"], 2)
            # Every worker is sampled; each is pinned, every thread of it, to its own proxy CPU.
            self.assertEqual((target.cpu_pids, target.worker_pids, target.cpu_pid, target.worker_pid),
                             (tuple(workers), tuple(workers), None, None))
            self.assertEqual([(w["pid"], w["cpu"], w["affinity"]) for w in info["workers"]],
                             [(pid, cpu, str(cpu)) for pid, cpu in zip(workers, cpus)])
            for worker, cpu in zip(info["workers"], cpus):
                self.assertEqual(worker["threads"], run.thread_ids(worker["pid"]))
                for tid in worker["threads"]:
                    self.assertEqual(sorted(os.sched_getaffinity(tid)), [cpu])
                self.assertEqual(set(worker["nofile"]), {"soft", "hard"})
            # The main process stays on the OS CPUs; no single-worker keys.
            self.assertEqual(info["affinity"], {"main": run.format_cpu_list(self.os_cpus)})
            for key in ("worker_pid", "worker_threads", "worker_nofile"):
                self.assertNotIn(key, info)
            target.check_alive()
            record = target.step_record()
            self.assertEqual((record["pid"], record["pids"], record["cpus"]),
                             (None, workers, run.format_cpu_list(cpus)))
        self.assertEqual([worker["stopped"] for worker in info["workers"]], [True, True])
        self.assertNotIn("worker_stopped", info)
        # Each worker wrote its dump; both are checked.
        dumps = [f"latency-{pid}.bin" for pid in workers]
        self.assertEqual(info["trace"], {"records": 4, "dropped": 0, "problems": [], "dumps": [
            {"path": dump, "records": 2, "dropped": 0, "problems": []} for dump in dumps]})
        for pid in workers:
            self.assertIsNone(run.proc_identity(pid))

    def test_sozu_waits_for_every_worker_to_listen(self):
        os.environ["FAKE_SOZU_MODE"] = "deaf"  # the second worker never listens
        target = self.sozu_target(self.os_cpus[:1] * 2)
        with mock.patch.object(run, "PROXY_READY_TIMEOUT_S", 0.5), \
                self.assertRaisesRegex(BenchError, "sozu has 1 listeners for its 2 workers on 127.0.0.1:\\d+"
                                                   " after 0.5 s"):
            target.__enter__()
        self.assertEqual(target.info["exit_status"], 0)
        self.assertNotIn("listeners", target.info)
        self.assertEqual(self.forwarders(), [])

    def test_sozu_refuses_a_listener_that_is_not_a_worker(self):
        host = self.backend.address[0]
        target = self.sozu_target()
        real_free_port = run.free_port
        strangers = []

        def taken_port(host):  # two others listen on the port too, with SO_REUSEPORT
            port = real_free_port(host)
            for _ in range(2):
                stranger = socket.socket()
                self.addCleanup(stranger.close)
                stranger.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                stranger.bind((host, port))
                stranger.listen()
                strangers.append(stranger)
            return port

        # Two or three: the worker may not listen yet.
        with mock.patch.object(run, "free_port", side_effect=taken_port), \
                self.assertRaisesRegex(BenchError, f"[23] sockets listen on {host}:\\d+, for 1 sozu workers"):
            target.__enter__()
        self.assertEqual(len(strangers), 2)
        self.assertEqual(self.forwarders(), [])

    def test_one_of_several_sozu_workers_dying_is_reported(self):
        with self.sozu_target(self.os_cpus[:1] * 2) as target:
            second = target.worker_pids[1]
            os.kill(second, signal.SIGKILL)
            time.sleep(0.3)
            with self.assertRaisesRegex(BenchError, f"sozu worker {second} is gone"):
                target.check_alive()

    def test_sozu_that_starts_too_few_or_too_many_workers(self):
        real_child_pids = run.child_pids
        target = self.sozu_target(self.os_cpus[:1] * 2)
        with mock.patch.object(run, "child_pids", side_effect=lambda parent: real_child_pids(parent)[:1]), \
                mock.patch.object(run, "PROXY_READY_TIMEOUT_S", 0.5), \
                self.assertRaisesRegex(BenchError, "sozu started 1 of its 2 workers in 0.5 s"):
            target.__enter__()
        self.assertEqual(target.info["exit_status"], 0)
        # A third worker once both real ones run (a pid no process has).
        target = self.sozu_target(self.os_cpus[:1] * 2, instance="proxies/r2-sozu")

        def one_too_many(parent):
            real = real_child_pids(parent)
            return real + [99_999_999] if len(real) == 2 else real

        with mock.patch.object(run, "child_pids", side_effect=one_too_many), \
                self.assertRaisesRegex(BenchError, r"sozu started 3 workers \(\[\d+, \d+, 99999999\]\),"
                                                   " configs/sozu.toml asks for 2"):
            target.__enter__()
        self.assertEqual(self.forwarders(), [])

    def test_sozu_worker_death_is_reported(self):
        with self.sozu_target() as target:
            os.kill(target.worker_pid, signal.SIGKILL)
            time.sleep(0.3)
            with self.assertRaisesRegex(BenchError, f"sozu worker {target.worker_pid} is gone"):
                target.check_alive()

    def test_sozu_main_process_death_is_reported(self):
        with self.sozu_target() as target:
            target.proc.kill()
            target.proc.wait(5)
            with self.assertRaisesRegex(BenchError, "sozu main process exited during the run \\(status -9\\)"):
                target.check_alive()

    def test_sozu_with_two_workers_is_refused(self):
        os.environ["FAKE_SOZU_MODE"] = "orphan"  # SIGTERM leaves the worker running
        target = self.sozu_target()
        real_child_pids, calls = run.child_pids, []

        def child_pids(parent):
            # Two workers once the real one runs, then the real ones: the stop must reap it.
            calls.append(parent)
            if len(calls) > 1:
                return real_child_pids(parent)
            deadline = time.monotonic() + 10
            while not real_child_pids(parent) and time.monotonic() < deadline:
                time.sleep(0.01)
            return [7, 8]

        with mock.patch.object(run, "child_pids", side_effect=child_pids), \
                self.assertRaisesRegex(BenchError, "sozu started 2 workers \\(\\[7, 8\\]\\), configs/sozu.toml asks"
                                                   " for one"):
            target.__enter__()
        # Stopped, and its worker with it, though wait_worker never returned it.
        self.assertEqual(target.info["exit_status"], -signal.SIGTERM)
        self.assertNotIn("worker_stopped", target.info)
        self.assertEqual(len(calls), 2)
        self.assertEqual(self.forwarders(), [])

    def forwarders(self) -> list[int]:
        """The fake workers still running (``FAKE_FORWARDER`` processes), wherever they were reparented."""
        forwarder = os.fsencode(os.environ["FAKE_FORWARDER"])
        running = []
        for entry in Path("/proc").iterdir():
            with contextlib.suppress(OSError):
                if entry.name.isdigit() and forwarder in (entry / "cmdline").read_bytes() \
                        and run.is_running(run.proc_identity(int(entry.name))):
                    running.append(int(entry.name))
        return running

    def test_sozu_that_cannot_start(self):
        os.environ["FAKE_SOZU_MODE"] = "crash"
        target = self.sozu_target()
        with self.assertRaisesRegex(BenchError, "sozu exited with status 1: cannot load the config"):
            target.__enter__()
        self.assertEqual(target.info["exit_status"], 1)
        self.assertFalse(Path(target.info["command_socket"]).parent.exists())

    def test_sozu_without_a_worker_is_stopped(self):
        os.environ["FAKE_SOZU_MODE"] = "no-worker"
        target = self.sozu_target()
        with mock.patch.object(run, "PROXY_READY_TIMEOUT_S", 0.3), \
                self.assertRaisesRegex(BenchError, "sozu started no worker in 0.3 s"):
            target.__enter__()
        self.assertEqual(target.info["exit_status"], -signal.SIGTERM)

    def test_interrupt_while_waiting_for_routes_stops_sozu(self):
        target = self.sozu_target()
        with mock.patch.object(run, "route_problems", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            target.__enter__()
        self.assertEqual((target.info["exit_status"], target.info["worker_stopped"]), (0, True))

    def test_sozu_socket_path_too_long(self):
        long_dir = self.dir / ("d" * 120)
        long_dir.mkdir()
        with mock.patch.object(run.tempfile, "mkdtemp", return_value=str(long_dir)), \
                self.assertRaisesRegex(BenchError, "too long for a unix socket: set TMPDIR"):
            self.sozu_target().__enter__()
        self.assertFalse(long_dir.exists())

    def test_haproxy_container(self):
        target = self.haproxy_target()
        with target:
            pid = target.cpu_pid
            self.assertEqual(self.left_containers(), ["latency-haproxy-test-r1"])
            self.assertEqual(target.info["routes"], self.ROUTES)
            command = target.info["command"]
            config = self.run_dir / "proxies/r1-haproxy/haproxy.cfg"
            self.assertEqual(command, run.container_command(
                run.PROXIES["haproxy"], "h@sha256:x", self.cpus, "latency-haproxy-test-r1", [config]))
            # Readable by the container's own user.
            self.assertEqual(stat.S_IMODE(config.stat().st_mode), 0o644)
            self.assertIn(f"bind {target.info['address']}", config.read_text())
            self.assertEqual(target.info["configs"], [self.config_record("proxies/r1-haproxy", "haproxy.cfg")])
            # The container's process is HAProxy, and what is sampled.
            self.assertEqual((target.info["pid"], target.cpu_pid), (pid, pid))
            self.assertNotIn("worker_pid", target.info)
            target.check_alive()
            record = target.step_record()
            self.assertEqual(record["image"], {"reference": "h@sha256:x", "id": "sha256:id"})
            self.assertEqual((record["pid"], record["configs"]), (pid, target.info["configs"]))
        # Stopped with `docker stop` (a soft stop for HAProxy), then gone.
        self.assertIn("stop --time 10 latency-haproxy-test-r1", self.log.read_text())
        self.assertEqual(target.info["exit_status"], -signal.SIGTERM)
        self.assertEqual(self.left_containers(), [])
        self.assertIsNone(run.proc_identity(pid))
        target.stop()  # idempotent: no second `docker stop`
        self.assertEqual(self.log.read_text().count("stop --time"), 1)

    def test_haproxy_container_death_is_reported(self):
        with self.haproxy_target() as target:
            os.kill(target.cpu_pid, signal.SIGKILL)
            target.proc.wait(5)
            with self.assertRaisesRegex(BenchError, "haproxy container exited during the run \\(status -9\\)"):
                target.check_alive()

    def test_haproxy_container_that_vanishes_is_reported(self):
        with self.haproxy_target() as target:
            # Its process exits as the daemon forgets the container.
            os.kill(target.cpu_pid, signal.SIGKILL)
            with mock.patch.object(run, "container_pid", return_value=None), \
                    self.assertRaisesRegex(BenchError, "haproxy container exited during the run \\(status -9\\)"):
                target.check_alive()
        with self.haproxy_target(2) as target:
            # Another process in the container, the client still attached.
            with mock.patch.object(run, "container_pid", return_value=1), \
                    mock.patch.object(run, "PROXY_STOP_TIMEOUT_S", 0.2), \
                    self.assertRaisesRegex(BenchError, f"container latency-haproxy-test-r2 no longer runs pid"
                                                       f" {target.cpu_pid}"):
                target.check_alive()
        self.assertEqual(self.left_containers(), [])

    def test_haproxy_container_that_never_runs(self):
        os.environ["FAKE_DOCKER_MODE"] = "fail"
        with self.assertRaisesRegex(BenchError, "haproxy container exited with status 125: docker: Error response"):
            self.haproxy_target().__enter__()
        os.environ["FAKE_DOCKER_MODE"] = "ok"
        target = self.haproxy_target(2)
        with mock.patch.object(run, "container_pid", return_value=None), \
                mock.patch.object(run, "PROXY_READY_TIMEOUT_S", 0.3), \
                self.assertRaisesRegex(BenchError, "haproxy container not running after 0.3 s"):
            target.__enter__()
        self.assertEqual(self.left_containers(), [])

    def test_nginx_container_samples_its_worker(self):
        target = self.container_target("nginx")
        with target:
            master, worker = target.info["pid"], target.info["worker_pid"]
            # The container's process is the master; its one child, the
            # worker, is what is sampled.
            self.assertEqual(run.child_pids(master), [worker])
            self.assertEqual((target.cpu_pid, target.worker_pid, target.main_pid), (worker, worker, master))
            self.assertEqual(target.info["affinity"], run.format_cpu_list(sorted(os.sched_getaffinity(worker))))
            self.assertIsNotNone(target.info["nofile"])
            self.assertEqual(target.info["routes"], self.ROUTES)
            config = self.run_dir / "proxies/r1-nginx/nginx.conf"
            self.assertEqual(target.info["command"], run.container_command(
                run.PROXIES["nginx"], "h@sha256:x", self.cpus, "latency-nginx-test-r1", [config]))
            self.assertIn(f"listen {target.info['address']};", config.read_text())
            self.assertEqual(target.info["configs"], [self.config_record("proxies/r1-nginx", "nginx.conf")])
            target.check_alive()
            self.assertEqual(target.step_record()["pid"], worker)
        self.assertEqual(target.info["exit_status"], -signal.SIGTERM)
        self.assertEqual(self.left_containers(), [])
        self.assertIsNone(run.proc_identity(worker))

    def test_nginx_worker_restarted_by_its_master_is_reported(self):
        with self.container_target("nginx") as target:
            worker = target.worker_pid
            os.kill(worker, signal.SIGKILL)
            # The master starts another worker, which is not the one sampled.
            deadline = time.monotonic() + 5
            while run.child_pids(target.main_pid) in ([], [worker]) and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertNotIn(worker, run.child_pids(target.main_pid))
            with self.assertRaisesRegex(BenchError, f"nginx worker {worker} is gone"):
                target.check_alive()
        self.assertEqual(self.left_containers(), [])

    def test_nginx_with_two_workers_is_refused(self):
        target = self.container_target("nginx")
        real_child_pids = run.child_pids

        def child_pids(parent):
            deadline = time.monotonic() + 10
            while not real_child_pids(parent) and time.monotonic() < deadline:
                time.sleep(0.01)
            return [7, 8]

        with mock.patch.object(run, "child_pids", side_effect=child_pids), \
                self.assertRaisesRegex(BenchError, "nginx started 2 workers \\(\\[7, 8\\]\\), configs/nginx.conf asks"
                                                   " for one"):
            target.__enter__()
        self.assertEqual(self.left_containers(), [])

    def test_nginx_without_a_worker_is_stopped(self):
        target = self.container_target("nginx")
        with mock.patch.object(run, "child_pids", return_value=[]), \
                mock.patch.object(run, "PROXY_READY_TIMEOUT_S", 0.3), \
                self.assertRaisesRegex(BenchError, "nginx started no worker in 0.3 s"):
            target.__enter__()
        self.assertEqual(self.left_containers(), [])

    def test_nginx_container_that_exits_before_its_worker(self):
        target = self.container_target("nginx")
        real_wait_container = run.ContainerTarget.wait_container

        def wait_container(self):
            pid = real_wait_container(self)
            os.kill(pid, signal.SIGKILL)  # the master, before wait_worker sees a worker
            self.proc.wait(5)
            return pid

        with mock.patch.object(run.ContainerTarget, "wait_container", wait_container), \
                self.assertRaisesRegex(BenchError, "nginx container exited with status -9"):
            target.__enter__()
        self.assertEqual(self.left_containers(), [])
        for pid in self.forwarders():  # the fake's worker, which a real container would not outlive
            os.kill(pid, signal.SIGKILL)

    def test_traefik_container(self):
        target = self.container_target("traefik")
        with target:
            pid = target.cpu_pid
            # One process, the container's, sampled.
            self.assertEqual((target.info["pid"], target.main_pid), (pid, pid))
            self.assertNotIn("worker_pid", target.info)
            self.assertEqual(target.info["routes"], self.ROUTES)
            instance = self.run_dir / "proxies/r1-traefik"
            configs = [instance / "traefik.toml", instance / "traefik-dynamic.toml"]
            self.assertEqual(target.info["command"], run.container_command(
                run.PROXIES["traefik"], "h@sha256:x", self.cpus, "latency-traefik-test-r1", configs))
            self.assertIn("GOMAXPROCS=1", target.info["command"])
            # Both configs rendered and hashed, in their template order.
            self.assertEqual(target.info["configs"], [self.config_record("proxies/r1-traefik", config)
                                                      for config in ("traefik.toml", "traefik-dynamic.toml")])
            self.assertEqual(tomllib.loads(configs[0].read_text())["entryPoints"]["web"]["address"],
                             target.info["address"])
            self.assertIn('url = "http://%s:%d"' % self.backend.address, configs[1].read_text())
            target.check_alive()
            self.assertEqual(target.step_record()["configs"], target.info["configs"])
        self.assertIn("stop --time 10 latency-traefik-test-r1", self.log.read_text())
        self.assertEqual(self.left_containers(), [])

    def test_haproxy_that_cannot_start(self):
        broken = write_script(self.dir / "broken", "import sys\nsys.exit(print('[ALERT] bad config') or 1)\n")
        os.environ["FAKE_FORWARDER"] = str(broken)
        target = self.haproxy_target()
        with self.assertRaisesRegex(BenchError, "haproxy container exited .*status 1.*\\[ALERT\\] bad config"):
            target.__enter__()
        self.assertEqual(self.left_containers(), [])


class MainChecksTest(unittest.TestCase):
    """The checks main() makes before it starts anything (``--dry-run``)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sysfs = Path(self.tmp.name)
        # setup-host.sh's default isolation on the test bed: cores 1-6.
        self.cmdline = mock.MagicMock(return_value="BOOT_IMAGE=/vmlinuz ro irqaffinity=0,7-8,15 rcu_nocbs=1-6,9-14")
        self.lscpu = mock.MagicMock(return_value=LSCPU_5800X3D)
        for patch in (
            mock.patch.object(run, "SYSFS_CPU", self.sysfs),
            mock.patch.object(run.shutil, "which", return_value="/usr/bin/true"),
            mock.patch.object(run.Recorder, "output", self.lscpu),
            mock.patch.object(run, "kernel_cmdline", self.cmdline),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def dry_run(self, governors: dict[int, str], boost: str, *extra: str) -> str:
        files = {f"cpu{cpu}/cpufreq/scaling_governor": g for cpu, g in governors.items()}
        fake_sysfs(self.sysfs, {**files, "cpufreq/boost": boost})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run.main(["--rate", "1", "--dry-run", *extra]), 0)
        return out.getvalue()

    def test_ready_test_bed(self):
        out = self.dry_run({cpu: "performance" for cpu in range(16)}, "0")
        self.assertIn("cores: os_leading 1, proxy 1, backend 2, client 3", out)
        self.assertIn("cpus: proxy 1, backend 2,3, client 4-6, os 0,7,8,15, idle 9-14", out)
        self.assertNotIn("warning", out)

    def test_multi_worker_layout(self):
        # The 9950X of PLAN.md §4's multi-worker S1, set up with setup-host.sh --bench-cores 13.
        self.lscpu.return_value = siblings_apart(16)
        self.cmdline.return_value = "ro quiet irqaffinity=0,14-16,30-31 rcu_nocbs=1-13,17-29"
        out = self.dry_run({cpu: "performance" for cpu in range(32)}, "0", "--proxy", "sozu", "--sozu-bin", "/s",
                           "--proxy-cores", "4", "--backend-cores", "3", "--client-cores", "6")
        self.assertIn("cores: os_leading 1, proxy 4, backend 3, client 6", out)
        self.assertIn("cpus: proxy 1-4, backend 5-7, client 8-13, os 0,14-16,30,31, idle 17-29", out)
        self.assertNotIn("warning", out)
        # The same split on a host isolated for the default one: refused, or a warning for the smoke test.
        self.cmdline.return_value = "ro quiet irqaffinity=0,7-16,23-31 rcu_nocbs=1-6,17-22"
        split = ["--proxy-cores", "4", "--backend-cores", "3", "--client-cores", "6"]
        with self.assertRaisesRegex(BenchError, "CPUs 7-13 of the split are not among those setup-host.sh isolated"
                                                r" \(rcu_nocbs=1-6,17-22\): run setup-host.sh --bench-cores 13"):
            self.dry_run({cpu: "performance" for cpu in range(32)}, "0", *split)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run.main(["--smoke", "--dry-run", *split]), 0)
        self.assertIn("warning: CPUs 7-13 of the split are not among those setup-host.sh isolated", out.getvalue())
        self.assertIn("allowed for the smoke test only", out.getvalue())
        # The default split fits in any isolation setup-host.sh makes.
        self.assertNotIn("warning", self.dry_run({cpu: "performance" for cpu in range(32)}, "0"))

    def test_a_host_setup_host_did_not_set_up_only_warns(self):
        self.cmdline.return_value = "BOOT_IMAGE=/vmlinuz ro quiet splash"
        out = self.dry_run({cpu: "performance" for cpu in range(16)}, "0")
        self.assertIn("warning: no rcu_nocbs= CPU list on the kernel command line", out)
        self.cmdline.return_value = None  # unreadable
        self.assertIn("warning: no rcu_nocbs=", self.dry_run({cpu: "performance" for cpu in range(16)}, "0"))

    def test_split_too_large_for_the_machine(self):
        with self.assertRaisesRegex(BenchError, "8 physical cores online; PLAN.md §3 needs at least 9"):
            self.dry_run({cpu: "performance" for cpu in range(16)}, "0", "--proxy-cores", "2", "--client-cores", "4")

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

    def test_smoke_runs_on_any_governor(self):
        files = {f"cpu{cpu}/cpufreq/scaling_governor": "powersave" for cpu in range(16)}
        fake_sysfs(self.sysfs, {**files, "cpufreq/boost": "1"})
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run.main(["--smoke", "--proxy", "sozu", "haproxy", "--dry-run"]), 0)
        self.assertIn("governor: powersave on 0-15; boost: on", out.getvalue())
        self.assertIn("warning: CPU governor not 'performance' everywhere: powersave on 0-15; allowed for the"
                      " smoke test only", out.getvalue())
        # A measurement still refuses.
        with self.assertRaisesRegex(BenchError, "cpu0: governor 'powersave'"), contextlib.redirect_stdout(out):
            run.main(["--rate", "1", "--proxy", "sozu", "--dry-run"])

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

    ID = "sha256:" + "cd" * 32
    LOCAL = run.LockedImage("w", "oha-bench:1", ID, {"dockerfile": "Dockerfile", "source": "x@1"})

    def test_local_image_is_checked_by_id(self):
        recorder = run.Recorder()
        os.environ["FAKE_TAG_ID"] = self.ID
        image = run.local_image(recorder, self.LOCAL)
        self.assertEqual(image, {"reference": "oha-bench:1", "id": self.ID, "tag_id": self.ID, "created": None,
                                 "labels": {"l": "v"}, "build": {"dockerfile": "Dockerfile", "source": "x@1"}})
        # Inspected by id, then by tag; never pulled.
        self.assertEqual([c["argv"][-1] for c in recorder.commands], [self.ID, "oha-bench:1"])
        self.assertNotIn("pull", self.log.read_text() if self.log.exists() else "")

    def test_local_image_whose_tag_moved_is_refused(self):
        os.environ["FAKE_TAG_ID"] = "sha256:" + "ef" * 32
        with self.assertRaisesRegex(BenchError, f"oha-bench:1 is now sha256:efef.*, images.lock pins {self.ID}"):
            run.local_image(run.Recorder(), self.LOCAL)

    def test_local_image_errors(self):
        recorder = run.Recorder()
        absent = BenchError("No such image")
        with mock.patch.object(run, "inspect_image", side_effect=absent):
            with self.assertRaisesRegex(BenchError, "image w \\(oha-bench:1, sha256:cdcd.*\\) is not present:"
                                                    " build it as images.lock says \\(dockerfile=Dockerfile,"
                                                    " source=x@1\\)"):
                run.local_image(recorder, self.LOCAL)
        # The pinned image is there but its tag is gone: it still runs, by id.
        with mock.patch.object(run, "inspect_image", side_effect=[{"Id": self.ID}, absent]):
            self.assertIsNone(run.local_image(recorder, self.LOCAL)["tag_id"])
        with mock.patch.object(run, "inspect_image", return_value={"Id": "sha256:other"}):
            with self.assertRaisesRegex(BenchError, "docker reports id sha256:other"):
                run.local_image(recorder, self.LOCAL)

    def test_resolve_image(self):
        recorder = run.Recorder()
        os.environ["FAKE_TAG_ID"] = self.ID
        local = run.resolve_image(recorder, self.LOCAL)
        self.assertEqual((local["lock_name"], local["local"], local["run"], local["id"]), ("w", True, self.ID, self.ID))
        registry = run.resolve_image(recorder, run.LockedImage("oha", "img@sha256:x"))
        self.assertEqual(registry, {"lock_name": "oha", "local": False, "run": "img@sha256:x",
                                    "reference": "img@sha256:x", "id": self.ID, "repo_digests": ["img@sha256:x"]})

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

    def test_given_sozu_binary(self):
        path, info = run.sozu_binary(run.Recorder(), self.sozu, {"sha": "abc", "dirty": False})
        self.assertEqual(path, self.sozu.resolve())
        self.assertEqual(info, {"path": str(self.sozu.resolve()), "sha256": run.sha256_file(self.sozu),
                                "version": "sozu 9.9.9 (fake bench/http-latency)",
                                "features": "+jemallocator +crypto-ring", "built_here": False})
        with self.assertRaisesRegex(BenchError, "Sōzu binary .*/nope is missing or not executable"):
            run.sozu_binary(run.Recorder(), self.dir / "nope", {})

    def test_sozu_is_built_from_this_branch(self):
        bindir = self.dir / "bin"
        write_script(bindir / "cargo", """\
            import os, sys
            with open(os.environ["FAKE_DOCKER_LOG"] + ".cargo", "w") as f:
                f.write(os.getcwd() + " " + " ".join(sys.argv[1:]))
            """)
        write_script(bindir / "rustc", "print('rustc 1.93.1 (fake)')\n")
        recorder = run.Recorder()
        with mock.patch.object(run, "SOZU_BIN", self.sozu), contextlib.redirect_stdout(io.StringIO()):
            path, info = run.sozu_binary(recorder, None, {"sha": "abc", "dirty": True})
        self.assertEqual(Path(str(self.log) + ".cargo").read_text(),
                         f"{run.REPO_ROOT} build -p sozu --release --locked")
        self.assertEqual(path, self.sozu)
        self.assertEqual({k: info[k] for k in ("build", "rustc", "git_sha", "git_dirty", "built_here", "version")},
                         {"build": ["cargo", "build", "-p", "sozu", "--release", "--locked"],
                          "rustc": "rustc 1.93.1 (fake)", "git_sha": "abc", "git_dirty": True, "built_here": True,
                          "version": "sozu 9.9.9 (fake bench/http-latency)"})
        self.assertEqual([c["purpose"] for c in recorder.commands], ["build sozu", "rustc version", "sozu version"])

    def test_proxy_identities(self):
        images = run.parse_images_lock(run.IMAGES_LOCK.read_text())
        identities, sozu = run.proxy_identities(run.Recorder(), list(run.PROXIES), images, self.sozu,
                                                {"sha": "abc", "dirty": False})
        self.assertEqual(sozu, self.sozu.resolve())
        self.assertEqual(identities["baseline"], {"kind": "none"})
        templates = {name: [{"path": f"configs/{config}", "sha256": run.sha256_file(run.CONFIGS_DIR / config)}
                            for config in proxy.configs] for name, proxy in run.PROXIES.items() if proxy.configs}
        self.assertEqual({name: identity["config_templates"] for name, identity in identities.items()
                          if "config_templates" in identity}, templates)
        self.assertEqual(len(templates["traefik"]), 2)  # both of Traefik's configs are hashed
        self.assertEqual(identities["sozu"]["binary"]["sha256"], run.sha256_file(self.sozu))
        for name in ("haproxy", "nginx", "traefik"):
            self.assertEqual(identities[name]["image"]["run"], images[name].reference)
            self.assertEqual(identities[name]["image"]["lock_name"], name)
        # Without Sōzu, nothing is built.
        self.assertEqual(run.proxy_identities(run.Recorder(), ["baseline"], images, None, {})[1], None)
        with self.assertRaisesRegex(BenchError, "images.lock has no haproxy image"):
            run.proxy_identities(run.Recorder(), ["haproxy"], {}, None, {})
        # A broken template stops the run before any step.
        configs = self.dir / "configs"
        configs.mkdir()
        (configs / "haproxy.cfg").write_text("bind ${listen_address}\n")
        with mock.patch.object(run, "CONFIGS_DIR", configs), \
                self.assertRaisesRegex(BenchError, "haproxy.cfg: no placeholder for backend_address"):
            run.proxy_identities(run.Recorder(), ["haproxy"], images, None, {})
        # Traefik's second template is checked too.
        (configs / "traefik.toml").write_text((run.CONFIGS_DIR / "traefik.toml").read_text())
        (configs / "traefik-dynamic.toml").write_text("url = 'http://${backend_address}/${oops}'\n")
        with mock.patch.object(run, "CONFIGS_DIR", configs), mock.patch.object(run, "HERE", self.dir), \
                self.assertRaisesRegex(BenchError, "traefik-dynamic.toml: no value for oops"):
            run.proxy_identities(run.Recorder(), ["traefik"], images, None, {})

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

        self.setaffinity = mock.MagicMock()
        for patch in (
            mock.patch.object(run, "SYSFS_CPU", self.dir / "sys"),
            mock.patch.object(run.Recorder, "output", output),
            mock.patch.object(run.os, "sched_setaffinity", self.setaffinity),
            mock.patch.object(run.resource, "setrlimit"),
            mock.patch.object(run, "STEP_GRACE_S", 5),
            # A host setup-host.sh did not set up: the split is not checked.
            mock.patch.object(run, "kernel_cmdline", return_value=None),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def argv(self, *rates: str, extra: Sequence[str] = ()) -> list[str]:
        return ["--rate", *(rates or ["20000"]), "--duration", "1", "--warmup", "0",
                "--backend-bin", str(self.backend), "--results-dir", str(self.results), *extra]

    def main(self, *rates: str, extra: Sequence[str] = (), code: int = 0) -> Path:
        with contextlib.redirect_stdout(io.StringIO()):
            try:
                self.assertEqual(run.main(self.argv(*rates, extra=extra)), code)
            finally:
                (run_dir,) = self.results.iterdir()
        return run_dir

    def test_proxies_run_one_block_each(self):
        # 2 s steps whose client outlives the CPU window's end, so that the
        # window averages exist.
        os.environ["FAKE_DOCKER_RUN_S"] = "1.4"
        run_dir = self.main(extra=["--duration", "2", "--proxy", "sozu", "baseline", "haproxy", "nginx", "traefik",
                                   "--sozu-bin", str(self.sozu)])
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual((meta["mode"], meta["usable_for_measurement"], meta["not_usable_reasons"]),
                         ("measurement", True, []))
        self.assertEqual([Path(step).name for step in meta["steps"]], [
            "001-sozu-1kib-c64-q20000-oha", "002-baseline-1kib-c64-q20000-oha", "003-haproxy-1kib-c64-q20000-oha",
            "004-nginx-1kib-c64-q20000-oha", "005-traefik-1kib-c64-q20000-oha"])
        self.assertEqual(list(meta["proxies"]), ["sozu", "baseline", "haproxy", "nginx", "traefik"])
        self.assertEqual(meta["proxies"]["sozu"]["binary"]["sha256"], run.sha256_file(self.sozu))
        for name in ("haproxy", "nginx", "traefik"):
            self.assertEqual(meta["proxies"][name]["image"]["lock_name"], name)
        self.assertEqual([t["path"] for t in meta["proxies"]["traefik"]["config_templates"]],
                         ["configs/traefik.toml", "configs/traefik-dynamic.toml"])
        instances = meta["proxy_instances"]
        self.assertEqual([(i["proxy"], i["instance"]) for i in instances],
                         [("sozu", "proxies/r1-sozu"), ("baseline", None), ("haproxy", "proxies/r1-haproxy"),
                          ("nginx", "proxies/r1-nginx"), ("traefik", "proxies/r1-traefik")])
        # Each proxy ran on the proxy CPU of PLAN.md §3, was stopped cleanly,
        # and left its rendered config and log in the run directory.
        self.assertEqual((instances[0]["cpus"], instances[0]["exit_status"], instances[0]["worker_stopped"]),
                         ("1", 0, True))
        self.assertIn("taskset -c 0,7,8,15 ", shlex.join(instances[0]["command"]))
        # run.py itself on the OS CPUs, then every thread of Sōzu's worker on
        # the proxy CPU, and nothing else moved.
        self.assertEqual(self.setaffinity.call_args_list,
                         [mock.call(0, (0, 7, 8, 15))]
                         + [mock.call(tid, (1,)) for tid in instances[0]["worker_threads"]])
        for container in instances[2:]:
            self.assertIn("--cpuset-cpus 1 ", shlex.join(container["command"]))
            self.assertEqual(container["exit_status"], -signal.SIGTERM)
        # nginx's worker, its master's child, is what is sampled.
        self.assertNotEqual(instances[3]["worker_pid"], instances[3]["pid"])
        for instance in (instances[0], *instances[2:]):
            self.assertEqual(len(instance["configs"]), len(run.PROXIES[instance["proxy"]].configs))
            for config in instance["configs"]:
                self.assertEqual(run.sha256_file(run_dir / config["path"]), config["sha256"])
            self.assertTrue((run_dir / instance["log"]).is_file())
        self.assertEqual(self.left_containers(), [])
        # Every step targets its proxy and records what ran.
        for step, instance in zip(meta["steps"], instances):
            step_meta = json.loads((run_dir / step / "step.json").read_text())
            self.assertEqual(step_meta["url"], f"http://{instance['address']}/1kib")
            self.assertEqual(step_meta["proxy_identity"]["instance"], instance["instance"])
            self.assertEqual(step_meta["proxy_identity"]["pid"], instance.get("worker_pid", instance.get("pid")))
            self.assertEqual((step_meta["mode"], step_meta["usable_for_measurement"]), ("measurement", True))
            # The proxy's process is sampled, none for the baseline.
            sampled = step_meta["proxy"] != "baseline"
            for key in ("proxy_percent", "proxy_rss_max_kib"):
                self.assertEqual(step_meta["cpu"][key] is not None, sampled, (step_meta["proxy"], key))
            self.assertEqual({s["proxy_usec"] is not None for s in step_meta["cpu_samples"]}, {sampled})
            self.assertIn("correctness", step_meta["checks"])
            self.assertNotIn("shortfall", step_meta["checks"])
        for step, instance in zip(meta["steps"], instances):
            identity = json.loads((run_dir / step / "step.json").read_text())["proxy_identity"]
            self.assertEqual(identity.get("configs"), instance.get("configs"))
            if instance["proxy"] in ("haproxy", "nginx", "traefik"):
                self.assertEqual(identity["image"], {"reference": meta["proxies"][instance["proxy"]]["image"]["run"],
                                                     "id": "sha256:id"})

    def test_traced_steps_each_get_a_sozu_start_and_a_dump(self):
        os.environ.update(FAKE_DOCKER_RUN_S="1.4", FAKE_SOZU_FEATURES="+jemallocator +latency-trace")
        # The same rate twice: still two starts, two dumps.
        run_dir = self.main("20000", "20000", extra=["--duration", "2", "--proxy", "baseline", "sozu",
                                                     "--sozu-bin", str(self.sozu), "--trace"])  # fmt: skip
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual((meta["status"], meta["trace"], meta["restart_per_step"]), ("completed", True, True))
        self.assertFalse(meta["usable_for_measurement"])
        self.assertIn("latency trace", meta["not_usable_reasons"][-1])
        instances = meta["proxy_instances"]
        self.assertEqual([i["instance"] for i in instances],
                         [None, None, "proxies/r1-sozu-s003", "proxies/r1-sozu-s004"])
        for step, instance in zip(meta["steps"], instances):
            step_meta = json.loads((run_dir / step / "step.json").read_text())
            self.assertLessEqual(step_meta["client_launched_wall_ns"], step_meta["client"]["client_seen_wall_ns"])
            if instance["proxy"] == "baseline":
                self.assertNotIn("trace", step_meta)
                self.assertFalse(step_meta["traced"])
                continue
            dump = f"latency-{instance['worker_pid']}.bin"
            self.assertTrue(step_meta["traced"])
            self.assertEqual(step_meta["trace"], {"path": dump, "records": 2, "dropped": 0, "problems": [],
                                                  "dump": f"{instance['instance']}/{dump}"})  # fmt: skip
            self.assertTrue(step_meta["checks"]["trace_dump"]["passed"])
            self.assertIn("trace_page_faults", step_meta["checks"])
            header = json.loads((run_dir / instance["instance"] / dump).read_bytes().split(b"\n")[0])
            self.assertEqual(header["capacity"], str(run.trace_capacity(20000, 2)))
            self.assertEqual(instance["trace_capacity"], run.trace_capacity(20000, 2))

    def test_several_sozu_workers(self):
        os.environ.update(FAKE_DOCKER_RUN_S="1.4", FAKE_SOZU_FEATURES="+jemallocator +latency-trace")
        isolation = mock.patch.object(run, "kernel_cmdline", return_value="ro rcu_nocbs=1-7,9-15")
        isolation.start()
        self.addCleanup(isolation.stop)
        # Two workers on the test bed's cores 1 and 2, the backend's three threads on 3-5,
        # and oha's two on 6-7; traced, so each worker dumps.
        split = ["--proxy-cores", "2", "--backend-cores", "3", "--client-cores", "2"]
        run_dir = self.main(extra=["--duration", "2", "--proxy", "sozu", "--sozu-bin", str(self.sozu), "--trace",
                                   *split])  # fmt: skip
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["cores"], {"os_leading": 1, "proxy": 2, "backend": 3, "client": 2})
        self.assertEqual(meta["cpus"], {"proxy": "1,2", "backend": "3-5", "client": "6,7", "os": "0,8",
                                        "idle": "9-15"})
        self.assertEqual((meta["backend"]["threads"], meta["environment"]["isolated_cpus"]), (3, "1-7,9-15"))
        (instance,) = meta["proxy_instances"]
        workers = [worker["pid"] for worker in instance["workers"]]
        self.assertEqual([(w["cpu"], w["stopped"]) for w in instance["workers"]], [(1, True), (2, True)])
        # run.py on the OS CPUs, then each worker, every thread of it, alone on its proxy CPU.
        self.assertEqual(self.setaffinity.call_args_list,
                         [mock.call(0, (0, 8))] + [mock.call(tid, (w["cpu"],)) for w in instance["workers"]
                                                   for tid in w["threads"]])  # fmt: skip
        rendered = tomllib.loads((run_dir / instance["configs"][0]["path"]).read_text())
        self.assertEqual(rendered["worker_count"], 2)
        (step,) = meta["steps"]
        step_meta = json.loads((run_dir / step / "step.json").read_text())
        self.assertIn("--worker-threads 2", shlex.join(step_meta["client_args"]))
        self.assertEqual(step_meta["checks"]["client_cpu"]["limit"], 140.0)
        self.assertEqual((step_meta["proxy_identity"]["pid"], step_meta["proxy_identity"]["pids"]), (None, workers))
        # Both workers sampled: their sum, the busiest, and each.
        cpu = step_meta["cpu"]
        self.assertEqual(len(cpu["proxy_workers"]), 2)
        self.assertIsNotNone(cpu["proxy_percent"])
        self.assertEqual(cpu["proxy_percent_max"], max(w["percent"] for w in cpu["proxy_workers"]))
        for sample in step_meta["cpu_samples"]:
            self.assertEqual(sample["proxy_usec"], sample["proxy_usec_w0"] + sample["proxy_usec_w1"])
        faults = step_meta["checks"]["trace_page_faults"]
        self.assertEqual(faults["value"], [w["minor_faults"] for w in cpu["proxy_workers"]])
        # One dump per worker, each checked.
        dumps = [f"latency-{pid}.bin" for pid in workers]
        self.assertEqual(step_meta["trace"], {"records": 4, "dropped": 0, "problems": [], "dumps": [
            {"path": dump, "records": 2, "dropped": 0, "problems": [], "dump": f"{instance['instance']}/{dump}"}
            for dump in dumps]})  # fmt: skip
        self.assertTrue(step_meta["checks"]["trace_dump"]["passed"])

    def test_one_of_several_sozu_workers_dying_fails_the_run(self):
        killed = self.kill_proxy_after_first_step()
        with self.assertRaisesRegex(BenchError, "^sozu worker \\d+ is gone"):
            self.main("10", "20", extra=["--proxy", "sozu", "--sozu-bin", str(self.sozu), "--proxy-cores", "2"])
        (run_dir,) = self.results.iterdir()
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(killed, [meta["proxy_instances"][0]["workers"][1]["pid"]])
        self.assertRegex(meta["error"], f"^sozu worker {killed[0]} is gone")
        self.assertEqual(len(meta["steps"]), 1)

    def test_trace_refuses_a_sozu_without_the_feature(self):
        with contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaisesRegex(BenchError, "built without the latency-trace feature"):
            run.main(self.argv(extra=["--proxy", "sozu", "--sozu-bin", str(self.sozu), "--trace"]))
        self.assertFalse(self.results.exists())

    SMOKE = ["--smoke", "--rate", "2", "--duration", "2", "--warmup", "0"]
    # 4 rows of 2 s at 2 req/s, and the client alive past the CPU window's end.
    SMOKE_ENV = {"FAKE_DOCKER_RUN_S": "1.4", "FAKE_CPU_RATE": "0.5", "FAKE_DOCKER_STARTS": "0.1,0.6,1.1,1.6"}

    def smoke(self, *extra: str, code: int, **env: str) -> tuple[Path, dict]:
        os.environ.update({**self.SMOKE_ENV, **env})
        argv = [*self.SMOKE, "--backend-bin", str(self.backend), "--results-dir", str(self.results), *extra]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run.main(argv), code)
        (run_dir,) = self.results.iterdir()
        self.output = out.getvalue()
        return run_dir, json.loads((run_dir / "run.json").read_text())

    def test_smoke_test_passes_on_any_governor(self):
        fake_sysfs(self.dir / "sys", {f"cpu{cpu}/cpufreq/scaling_governor": "powersave" for cpu in range(16)})
        run_dir, meta = self.smoke("--proxy", "sozu", "--sozu-bin", str(self.sozu), code=0)
        self.assertEqual((meta["status"], meta["mode"], meta["usable_for_measurement"]), ("completed", "smoke", False))
        self.assertEqual(meta["not_usable_reasons"],
                         ["smoke test: a functional check at a low rate, not a measurement",
                          "CPU governor not 'performance' everywhere: powersave on 0-15"])
        self.assertEqual(meta["environment"]["governor"], {"powersave": "0-15"})
        self.assertEqual(meta["smoke"], {"passed": True, "steps": 8, "failed": {}})
        self.assertIn("smoke test PASSED: 8 steps, 0 failed (not a measurement)", self.output)
        self.assertEqual([Path(step).name.rsplit("-c", 1)[0] for step in meta["steps"]],
                         [f"{i:03d}-{proxy}-{path.strip('/')}" for i, (proxy, path) in enumerate(
                             ((proxy, path) for proxy in ("baseline", "sozu") for path in run.BACKEND_PATHS), 1)])
        for step in meta["steps"]:
            step_meta = json.loads((run_dir / step / "step.json").read_text())
            self.assertEqual((step_meta["mode"], step_meta["usable_for_measurement"]), ("smoke", False))
            self.assertEqual(step_meta["checks"]["shortfall"]["value"], 0)
            self.assertEqual(step_meta["checks"]["correctness"]["limit"]["bytes"],
                             run.BACKEND_BODY_BYTES[step_meta["path"]])
            self.assertEqual((step_meta["valid"], step_meta["invalid_reasons"]), (True, []))

    def test_smoke_test_failure_exits_with_1(self):
        os.environ["FAKE_DOCKER_WRONG_PATH"] = "/0b"
        run_dir, meta = self.smoke(code=1)
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["smoke"], {"passed": False, "steps": 4,
                                         "failed": {"001-baseline-0b-c64-q2-oha": ["correctness"]}})
        self.assertIn("smoke test FAILED: 4 steps, 1 failed", self.output)
        self.assertIn("  001-baseline-0b-c64-q2-oha: correctness", self.output)
        check = json.loads((run_dir / meta["steps"][0] / "step.json").read_text())["checks"]["correctness"]
        self.assertEqual(check["value"], {"rows": 4, "wrong_status": 0, "wrong_size": 4})

    def test_smoke_test_shortfall_fails_it(self):
        # 99 rows of the 100 scheduled in 2 s at 50 req/s: within the 1% the
        # achieved-rate check allows, not the zero of the smoke test.
        starts = ",".join(str(i / 50) for i in range(99))
        _, meta = self.smoke("--proxy", "baseline", "--rate", "50", code=1, FAKE_DOCKER_STARTS=starts)
        self.assertEqual(list(meta["smoke"]["failed"].values()), [["shortfall"]] * 4)

    def kill_proxy_after_first_step(self) -> list[int]:
        """Patches ``run_step`` to kill the step's proxy process once the first step is done."""
        real_run_step, killed = run.run_step, []

        def run_step(*args, **kwargs):
            meta = real_run_step(*args, **kwargs)
            pid = kwargs["proxy_pids"][-1] if kwargs["proxy_pids"] else None
            if not killed and pid is not None:
                os.kill(pid, signal.SIGKILL)
                killed.append(pid)
                deadline = time.monotonic() + 5
                while run.is_running(run.proc_identity(pid)) and time.monotonic() < deadline:
                    time.sleep(0.01)
            return meta

        patch = mock.patch.object(run, "run_step", side_effect=run_step)
        patch.start()
        self.addCleanup(patch.stop)
        return killed

    def check_proxy_death_fails_the_run(self, proxy: str, message: str) -> None:
        killed = self.kill_proxy_after_first_step()
        with self.assertRaisesRegex(BenchError, "^" + message.format(pid="\\d+")):
            self.main("10", "20", extra=["--proxy", proxy, "--sozu-bin", str(self.sozu)])
        (run_dir,) = self.results.iterdir()
        meta = json.loads((run_dir / "run.json").read_text())
        # The run stops after the first step: the second never runs against
        # the dead proxy.
        self.assertEqual(len(killed), 1)
        self.assertEqual(meta["status"], "failed")
        self.assertRegex(meta["error"], "^" + message.format(pid=killed[0]))
        self.assertEqual([Path(step).name for step in meta["steps"]], [f"001-{proxy}-1kib-c64-q10-oha"])
        self.assertEqual(run.run_step.call_count, 1)
        self.assertEqual(self.left_containers(), [])

    def test_a_sozu_worker_that_dies_during_a_step_fails_the_run(self):
        self.check_proxy_death_fails_the_run("sozu", "sozu worker {pid} is gone")

    def test_a_haproxy_container_that_dies_during_a_step_fails_the_run(self):
        self.check_proxy_death_fails_the_run("haproxy", "haproxy container exited during the run \\(status -9\\)")

    def test_an_nginx_worker_that_dies_during_a_step_fails_the_run(self):
        # Its master starts another one, which is not the worker sampled.
        self.check_proxy_death_fails_the_run("nginx", "nginx worker {pid} is gone")

    def test_a_traefik_container_that_dies_during_a_step_fails_the_run(self):
        self.check_proxy_death_fails_the_run("traefik", "traefik container exited during the run \\(status -9\\)")

    def test_a_proxy_that_cannot_start_fails_the_run(self):
        os.environ["FAKE_SOZU_MODE"] = "crash"
        with self.assertRaisesRegex(BenchError, "sozu exited with status 1: cannot load the config"):
            self.main(extra=["--proxy", "baseline", "sozu", "--sozu-bin", str(self.sozu)])
        (run_dir,) = self.results.iterdir()
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual((meta["status"], meta["backend"]["exit_status"]), ("failed", -signal.SIGTERM))
        self.assertEqual(meta["steps"], ["steps/001-baseline-1kib-c64-q20000-oha"])
        self.assertEqual((meta["proxy_instances"][1]["proxy"], meta["proxy_instances"][1]["exit_status"]),
                         ("sozu", 1))

    def test_complete_result_directory(self):
        run_dir = self.main()
        step = "steps/001-baseline-1kib-c64-q20000-oha"
        self.assertEqual(
            sorted(str(p.relative_to(run_dir)) for p in run_dir.rglob("*") if p.is_file()),
            ["backend.log", "lscpu-e.txt", "run.json",
             f"{step}/oha.csv.gz", f"{step}/oha.stderr", f"{step}/step.json"],
        )
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["steps"], [step])
        self.assertEqual(meta["cpus"]["client"], "4-6")
        # PLAN.md §3's split: two backend threads, three oha worker threads.
        self.assertEqual(meta["cores"], {"os_leading": 1, "proxy": 1, "backend": 2, "client": 3})
        self.assertEqual(meta["backend"]["threads"], 2)
        self.assertIsNone(meta["environment"]["isolated_cpus"])
        # The client and the image it ran, pulled or found by its digest.
        (oha_ref,) = {image.reference for image in run.parse_images_lock(run.IMAGES_LOCK.read_text()).values()
                      if image.name == "oha"}
        self.assertEqual(meta["clients"], {"oha": {"tool": "oha", "extra_args": [], "image": {
            "lock_name": "oha", "local": False, "run": oha_ref, "reference": oha_ref, "id": "sha256:id",
            "repo_digests": [oha_ref]}}})
        self.assertEqual(meta["repetitions"], 1)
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
        self.assertEqual((step_meta["client_name"], step_meta["image"]), ("oha", oha_ref))
        # One row of 20,000 scheduled: invalid, recorded, and the run goes on.
        self.assertEqual((step_meta["valid"], step_meta["requests"]["shortfall"]), (False, 19_999))
        self.assertIn("achieved_rate", step_meta["invalid_reasons"])
        self.assertEqual((run_dir / "lscpu-e.txt").read_text(), LSCPU_5800X3D)

    def test_several_rates_run_one_step_each_on_one_backend(self):
        run_dir = self.main("1000", "2000")
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["steps"], ["steps/001-baseline-1kib-c64-q1000-oha", "steps/002-baseline-1kib-c64-q2000-oha"])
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
        self.assertEqual(meta["steps"], ["steps/001-baseline-1kib-c64-q20000-oha"])

    DIGEST = "sha256:" + "ab" * 32
    LOCAL_ID = "sha256:" + "cd" * 32

    def lock(self) -> None:
        """A private images.lock: oha by digest, oha-prealloc built here."""
        lock = self.dir / "images.lock"
        lock.write_text(f"oha o@{self.DIGEST}\n"
                        f"oha-prealloc op:1 id={self.LOCAL_ID} source=hatoo/oha@a77950e dockerfile=Dockerfile"
                        f" base=d@{self.DIGEST}\n")
        patch = mock.patch.object(run, "IMAGES_LOCK", lock)
        patch.start()
        self.addCleanup(patch.stop)

    def test_two_clients_interleaved_and_rotated(self):
        self.lock()
        # The fake reports this id for the local image's tag.
        os.environ["FAKE_TAG_ID"] = self.LOCAL_ID
        run_dir = self.main("1000", "2000", extra=["--client", "oha-prealloc", "oha", "--repetitions", "2"])
        meta = json.loads((run_dir / "run.json").read_text())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual([Path(step).name for step in meta["steps"]], [
            "001-baseline-1kib-c64-q1000-oha-prealloc", "002-baseline-1kib-c64-q1000-oha",
            "003-baseline-1kib-c64-q2000-oha-prealloc", "004-baseline-1kib-c64-q2000-oha",
            "005-baseline-1kib-c64-q1000-oha", "006-baseline-1kib-c64-q1000-oha-prealloc",
            "007-baseline-1kib-c64-q2000-oha", "008-baseline-1kib-c64-q2000-oha-prealloc",
        ])
        self.assertEqual(meta["repetitions"], 2)
        self.assertEqual(list(meta["clients"]), ["oha-prealloc", "oha"])
        prealloc = meta["clients"]["oha-prealloc"]
        self.assertEqual((prealloc["tool"], prealloc["image"]["local"], prealloc["image"]["run"],
                          prealloc["image"]["tag_id"]), ("oha", True, self.LOCAL_ID, self.LOCAL_ID))
        self.assertEqual(prealloc["image"]["build"], {"source": "hatoo/oha@a77950e", "dockerfile": "Dockerfile",
                                                      "base": f"d@{self.DIGEST}"})
        self.assertEqual(prealloc["extra_args"], ["--prefault-results"])
        self.assertEqual(meta["clients"]["oha"]["image"]["run"], f"o@{self.DIGEST}")
        # Every image is checked before the backend starts, so before any timed step.
        purposes = [c["purpose"] for c in meta["commands"]]
        self.assertLess(max(i for i, p in enumerate(purposes) if p == "inspect image"), purposes.index("backend"))
        for step in meta["steps"]:
            step_meta = json.loads((run_dir / step / "step.json").read_text())
            self.assertEqual(step_meta["status"], "completed")
            self.assertEqual(step_meta["repetition"], 1 if int(Path(step).name[:3]) <= 4 else 2)
            expected_image = f"o@{self.DIGEST}" if step_meta["client_name"] == "oha" else self.LOCAL_ID
            self.assertEqual(step_meta["image"], expected_image)
            self.assertEqual(step_meta["command"][step_meta["command"].index(expected_image) + 1:],
                             step_meta["client_args"])

    def test_a_missing_local_image_stops_the_run_before_it_starts(self):
        self.lock()
        os.environ["FAKE_TAG_ID"] = "sha256:" + "ef" * 32  # the tag moved since the lock was written
        with contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaisesRegex(BenchError, "op:1 is now sha256:efef.*rebuild it or update images.lock"):
            run.main(self.argv(extra=["--client", "oha-prealloc"]))
        self.assertFalse(self.results.exists())

    def test_a_client_missing_from_the_lock_stops_the_run(self):
        lock = self.dir / "images.lock"
        lock.write_text(f"oha o@{self.DIGEST}\n")
        with mock.patch.object(run, "IMAGES_LOCK", lock), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaisesRegex(BenchError, "images.lock has no oha-prealloc image"):
            run.main(self.argv(extra=["--client", "oha", "oha-prealloc"]))
        self.assertFalse(self.results.exists())


if __name__ == "__main__":
    unittest.main()
