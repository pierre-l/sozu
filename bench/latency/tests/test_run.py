"""Unit tests of run.py's logic. Run from bench/latency: ``python3 -I -m unittest``."""

from __future__ import annotations

import contextlib
import datetime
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
            run.oha_args("http://127.0.0.1:1/1kib", 20000, 64, 70),
            "-z 70s -w -c 64 -q 20000 --latency-correction --no-tui --output-format csv"
            " http://127.0.0.1:1/1kib".split(),
        )
        self.assertEqual(run.oha_args("u", 1, 2, 3, keepalive=False)[-2:], ["--disable-keepalive", "u"])

    def test_docker_run(self):
        self.assertEqual(
            run.docker_run_command("img@sha256:x", [6, 4, 5], "n", ["-z", "1s"]),
            "docker run --rm --name n --log-driver none --network host --cpuset-cpus 4-6"
            " img@sha256:x -z 1s".split(),
        )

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
        self.assertEqual((args.proxy, args.rate, args.connections, args.path, args.duration),
                         ("baseline", 20000, 64, "/1kib", 70))
        with mock.patch("sys.stderr"):
            for bad in (["--rate", "0"], [], ["--rate", "1", "--proxy", "sozu"], ["--rate", "1", "--path", "/x"]):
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
# "created"; `rm -f` kills it. Like the real client, `run` ignores SIGTERM and
# exits once its container is gone.
FAKE_DOCKER = """\
import json, os, signal, subprocess, sys, time
log = os.environ["FAKE_DOCKER_LOG"]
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
print("request-start,DNS,DNS+dialup,Response-delay,request-duration,bytes,status")
print("0.001,0,0.0001,0.0002,0.0003,1024,200")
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
        patch = mock.patch.dict(os.environ, {
            "PATH": f"{bindir}{os.pathsep}{os.environ['PATH']}",
            "FAKE_DOCKER_LOG": str(self.log),
            "FAKE_DOCKER_MODE": "ok",
        })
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
        self.spec = run.StepSpec("baseline", "/1kib", 64, 20000, duration_s=1)
        self.run_dir = self.dir / "20261117T000000Z-abc"
        self.step_dir = self.run_dir / "steps" / "001-baseline-1kib-c64-q20000"

    def run_step(self, mode: str) -> dict:
        os.environ["FAKE_DOCKER_MODE"] = mode
        with contextlib.redirect_stdout(io.StringIO()):
            return run.run_step(
                run.Recorder(), self.run_dir, self.step_dir.name, 1, self.spec,
                "http://127.0.0.1:9", "img@sha256:x", [4, 5, 6],
            )

    def step_json(self) -> dict:
        return json.loads((self.step_dir / "step.json").read_text())

    def test_completed_step(self):
        meta = self.run_step("ok")
        self.assertEqual(meta, self.step_json())
        self.assertEqual(meta["status"], "completed")
        self.assertEqual(meta["exit_code"], 0)
        self.assertEqual(
            {k: meta[k] for k in ("proxy", "target_rate", "connections", "url", "duration_s", "warmup_s")},
            {"proxy": "baseline", "target_rate": 20000, "connections": 64,
             "url": "http://127.0.0.1:9/1kib", "duration_s": 1, "warmup_s": 10},
        )
        self.assertLessEqual(meta["started"], meta["finished"])
        self.assertEqual(meta["command"][:2], ["docker", "run"])
        self.assertIn("--cpuset-cpus 4-6", " ".join(meta["command"]))
        self.assertEqual(meta["container"], "latency-oha-20261117T000000Z-abc-001")
        csv = (self.step_dir / "oha.csv").read_text()
        self.assertTrue(csv.startswith("request-start,"))
        self.assertEqual(meta["csv_bytes"], len(csv))
        self.assertEqual(sorted(os.listdir(self.step_dir)), ["oha.csv", "oha.stderr", "step.json"])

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

    def main(self) -> Path:
        argv = ["--rate", "20000", "--duration", "1", "--backend-bin", str(self.backend),
                "--results-dir", str(self.results)]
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
             f"{step}/oha.csv", f"{step}/oha.stderr", f"{step}/step.json"],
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
        self.assertEqual(json.loads((run_dir / step / "step.json").read_text())["status"], "completed")
        self.assertEqual((run_dir / "lscpu-e.txt").read_text(), LSCPU_5800X3D)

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
