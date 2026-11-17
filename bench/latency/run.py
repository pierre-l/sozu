#!/usr/bin/env python3
"""Runner of the latency benchmark (PLAN.md §3, §4, §6).

Milestone 2 skeleton: it checks the test bed, records the environment, starts
the backend pinned to its cores, runs one oha step against it directly (the
baseline) and writes everything to ``results/<run-id>/``. Proxies, scenarios,
the client checks and the analysis come in later milestones.

Standard library only; run it with ``python3 -I run.py``. Every function that
touches the system (sysfs, subprocesses, the clock) is kept small, so the
logic around it can be unit-tested without root, Docker or a backend
(``python3 -I -m unittest`` from this directory).
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import datetime
import hashlib
import json
import os
import platform
import re
import resource
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from typing import Iterator, Sequence

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent.parent
BACKEND_DIR = HERE / "backend"
BACKEND_BIN = BACKEND_DIR / "target" / "release" / "latency-backend"
IMAGES_LOCK = HERE / "images.lock"
RESULTS_DIR = HERE / "results"
SYSFS_CPU = Path("/sys/devices/system/cpu")

# PLAN.md §3: physical cores given to each component. The SMT siblings of
# these cores stay idle, and the remaining cores go to the OS and the runner.
PROXY_CORES = 1
BACKEND_CORES = 2
CLIENT_CORES = 3
# Cores kept for the OS before the benchmark's cores are handed out: core 0
# takes housekeeping work (timers, interrupts that cannot be moved) that the
# measured components should not share.
OS_LEADING_CORES = 1

# One backend worker thread per backend core.
BACKEND_THREADS = BACKEND_CORES
BACKEND_PATHS = ("/0b", "/1kib", "/100kib", "/1mib")
BACKEND_READY_TIMEOUT_S = 10.0
BACKEND_STOP_TIMEOUT_S = 5.0
# backend/README.md: the backend holds one descriptor per connection and does
# not raise its own RLIMIT_NOFILE. PLAN.md §4 S2 goes up to 16,384
# connections; the margin covers the listeners and the proxy's side later.
NOFILE_REQUIRED = 16_384 + 1_024

# PLAN.md §4: one 70 s run per step, of which the first 10 s are warm-up.
STEP_DURATION_S = 70
STEP_WARMUP_S = 10
# How long oha may run past its duration (`-w` waits for in-flight requests)
# before the step is aborted.
STEP_GRACE_S = 120
# Cleanup of a step's container: how long to keep removing it while its
# docker client is still alive, and how often (see stop_container).
CONTAINER_STOP_TIMEOUT_S = 15.0
CONTAINER_STOP_POLL_S = 0.2

GOVERNOR_REQUIRED = "performance"


class BenchError(Exception):
    """A condition that stops the run, with a message for the user."""


class Interrupted(BaseException):
    """SIGTERM or SIGHUP, handled like Ctrl-C (KeyboardInterrupt)."""


# --------------------------------------------------------------------------
# CPU topology and allocation (PLAN.md §3)


@dataclasses.dataclass(frozen=True)
class Core:
    """One physical core and its online hardware threads, lowest first."""

    socket: int
    core: int
    cpus: tuple[int, ...]


def parse_lscpu_e(text: str) -> list[Core]:
    """Groups the online CPUs of ``lscpu -e`` output into physical cores.

    Columns are found by their header, so any column set and order works as
    long as CPU and CORE are present. SOCKET defaults to 0 when absent; a
    core id is only unique within its socket. Offline CPUs (ONLINE "no", or
    "-" in the topology columns) are skipped. Cores are returned in order of
    their lowest CPU number.
    """
    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        raise BenchError("lscpu -e printed nothing")
    header = lines[0].split()
    for required in ("CPU", "CORE"):
        if required not in header:
            raise BenchError(f"lscpu -e output has no {required} column: {lines[0]!r}")
    col = {name: i for i, name in enumerate(header)}
    threads: dict[tuple[int, int], list[int]] = {}
    for line in lines[1:]:
        fields = line.split()
        if len(fields) != len(header):
            raise BenchError(f"unexpected lscpu -e row: {line!r}")
        if "ONLINE" in col and fields[col["ONLINE"]] != "yes":
            continue
        cpu_s = fields[col["CPU"]]
        core_s = fields[col["CORE"]]
        socket_s = fields[col["SOCKET"]] if "SOCKET" in col else "0"
        if "-" in (core_s, socket_s):
            continue
        try:
            cpu, core, sock = int(cpu_s), int(core_s), int(socket_s)
        except ValueError:
            raise BenchError(f"unexpected lscpu -e row: {line!r}") from None
        threads.setdefault((sock, core), []).append(cpu)
    if not threads:
        raise BenchError("lscpu -e lists no online CPU")
    cores = [Core(sock, core, tuple(sorted(cpus))) for (sock, core), cpus in threads.items()]
    cores.sort(key=lambda c: c.cpus[0])
    all_cpus = [cpu for c in cores for cpu in c.cpus]
    if len(all_cpus) != len(set(all_cpus)):
        raise BenchError("lscpu -e lists a CPU more than once")
    return cores


@dataclasses.dataclass(frozen=True)
class Allocation:
    """CPU numbers of each component; see ``allocate``."""

    proxy: tuple[int, ...]
    backend: tuple[int, ...]
    client: tuple[int, ...]
    os: tuple[int, ...]
    idle: tuple[int, ...]

    def as_dict(self) -> dict[str, str]:
        return {
            field.name: format_cpu_list(getattr(self, field.name))
            for field in dataclasses.fields(self)
        }


def allocate(cores: Sequence[Core]) -> Allocation:
    """Splits the physical cores as PLAN.md §3 asks.

    The first ``OS_LEADING_CORES`` cores go to the OS, then the proxy, the
    backend and the client each take their cores in order, using one
    hardware thread per core (its lowest-numbered one). That core's other
    threads are left idle, so nothing shares a core with a measured
    component. Every remaining core, with all its threads, goes to the OS.
    """
    needed = OS_LEADING_CORES + PROXY_CORES + BACKEND_CORES + CLIENT_CORES
    if len(cores) < needed:
        raise BenchError(
            f"{len(cores)} physical cores online; PLAN.md §3 needs at least {needed}"
            f" ({OS_LEADING_CORES} OS, {PROXY_CORES} proxy, {BACKEND_CORES} backend,"
            f" {CLIENT_CORES} client)"
        )
    taken = iter(cores[OS_LEADING_CORES:])
    groups = {
        name: [next(taken) for _ in range(count)]
        for name, count in (
            ("proxy", PROXY_CORES),
            ("backend", BACKEND_CORES),
            ("client", CLIENT_CORES),
        )
    }
    os_cores = list(cores[:OS_LEADING_CORES]) + list(taken)
    return Allocation(
        proxy=tuple(c.cpus[0] for c in groups["proxy"]),
        backend=tuple(c.cpus[0] for c in groups["backend"]),
        client=tuple(c.cpus[0] for c in groups["client"]),
        os=tuple(sorted(cpu for c in os_cores for cpu in c.cpus)),
        idle=tuple(sorted(cpu for cs in groups.values() for c in cs for cpu in c.cpus[1:])),
    )


def format_cpu_list(cpus: Sequence[int]) -> str:
    """Formats CPU numbers as a list ``taskset -c`` and ``--cpuset-cpus`` take."""
    parts: list[str] = []
    ordered = sorted(set(cpus))
    i = 0
    while i < len(ordered):
        j = i
        while j + 1 < len(ordered) and ordered[j + 1] == ordered[j] + 1:
            j += 1
        if j == i:
            parts.append(str(ordered[i]))
        elif j == i + 1:
            parts.extend((str(ordered[i]), str(ordered[j])))
        else:
            parts.append(f"{ordered[i]}-{ordered[j]}")
        i = j + 1
    return ",".join(parts)


# --------------------------------------------------------------------------
# Frequency scaling: governor and boost (PLAN.md §3)


def read_text(path: Path) -> str | None:
    """A sysfs or procfs file's content without the trailing newline, or None."""
    try:
        return path.read_text().strip()
    except OSError:
        return None


def read_cpufreq(sysfs: Path, cpus: Sequence[int], name: str) -> dict[int, str | None]:
    """One ``cpufreq/<name>`` attribute of each CPU (None when unreadable)."""
    return {cpu: read_text(sysfs / f"cpu{cpu}" / "cpufreq" / name) for cpu in cpus}


def check_governors(governors: dict[int, str | None]) -> list[str]:
    """Problems that must stop the run: any CPU not on the required governor."""
    problems = []
    for cpu, governor in sorted(governors.items()):
        if governor is None:
            problems.append(f"cpu{cpu}: governor unreadable (no cpufreq?)")
        elif governor != GOVERNOR_REQUIRED:
            problems.append(f"cpu{cpu}: governor {governor!r}, expected {GOVERNOR_REQUIRED!r}")
    return problems


@dataclasses.dataclass(frozen=True)
class Boost:
    """Where the boost setting was read from, and what it says."""

    state: str  # "on", "off", "mixed" or "unknown"
    sources: dict[str, str]


def read_boost(sysfs: Path) -> dict[str, str]:
    """Every boost knob the kernel exposes, by path relative to ``sysfs``.

    ``cpufreq/boost`` is global (acpi-cpufreq, amd-pstate),
    ``cpufreq/policy*/boost`` per policy (amd-pstate since Linux 6.11), and
    ``intel_pstate/no_turbo`` inverted (1 means boost off).
    """
    candidates = [sysfs / "cpufreq" / "boost", sysfs / "intel_pstate" / "no_turbo"]
    with contextlib.suppress(OSError):
        candidates += sorted((sysfs / "cpufreq").glob("policy*/boost"))
    found = {}
    for path in candidates:
        value = read_text(path)
        if value is not None:
            found[str(path.relative_to(sysfs))] = value
    return found


def boost_state(sources: dict[str, str]) -> Boost:
    """Reduces the boost knobs to one state.

    Per-policy knobs take precedence over the global one, since a policy can
    be set apart from it; with none, the global knob, then intel_pstate.
    """
    per_policy = [v for k, v in sources.items() if k.startswith("cpufreq/policy")]
    if per_policy:
        values = per_policy
    elif "cpufreq/boost" in sources:
        values = [sources["cpufreq/boost"]]
    elif "intel_pstate/no_turbo" in sources:
        values = [{"0": "1", "1": "0"}.get(sources["intel_pstate/no_turbo"], "?")]
    else:
        return Boost("unknown", sources)
    states = {{"1": "on", "0": "off"}.get(v, "unknown") for v in values}
    if len(states) > 1:
        return Boost("mixed", sources)
    return Boost(states.pop(), sources)


# --------------------------------------------------------------------------
# Small parsers


def parse_images_lock(text: str) -> dict[str, str]:
    """``images.lock``: one ``<name> <reference>`` per line, ``#`` comments."""
    images = {}
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        fields = line.split()
        if len(fields) != 2:
            raise BenchError(f"images.lock line {number}: expected '<name> <reference>'")
        name, ref = fields
        if not re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", ref):
            raise BenchError(f"images.lock line {number}: {ref!r} is not pinned by sha256 digest")
        if name in images:
            raise BenchError(f"images.lock line {number}: {name!r} listed twice")
        images[name] = ref
    return images


def parse_cpu_model(cpuinfo: str) -> str | None:
    """The first ``model name`` of ``/proc/cpuinfo``."""
    match = re.search(r"^model name\s*:\s*(.+)$", cpuinfo, re.MULTILINE)
    return match.group(1).strip() if match else None


_LISTENING = re.compile(r"^listening on (\S+):(\d+)$", re.MULTILINE)


def parse_listening(output: str) -> tuple[str, int] | None:
    """The address in the backend's ``listening on <IP:PORT>`` line."""
    match = _LISTENING.search(output)
    if not match:
        return None
    host = match.group(1)
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return host, int(match.group(2))


def plan_nofile(soft: int, hard: int, required: int) -> int:
    """The soft RLIMIT_NOFILE to set: the current one if high enough."""
    if soft == resource.RLIM_INFINITY or soft >= required:
        return soft
    if hard != resource.RLIM_INFINITY and hard < required:
        raise BenchError(
            f"RLIMIT_NOFILE hard limit is {hard}, the backend needs {required}:"
            " raise the hard limit (limits.conf or the systemd unit) and retry"
        )
    return required


# --------------------------------------------------------------------------
# Result directory


def utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def isotime(moment: datetime.datetime) -> str:
    return moment.isoformat(timespec="microseconds")


def make_run_id(moment: datetime.datetime, git_sha: str, dirty: bool) -> str:
    """``<UTC time>-<short sha>[-dirty]``, sortable by time."""
    stamp = moment.astimezone(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{git_sha[:8]}" + ("-dirty" if dirty else "")


def create_run_dir(root: Path, run_id: str) -> Path:
    """Creates ``root/run_id``, or ``run_id-2``, ``-3``... if it exists."""
    root.mkdir(parents=True, exist_ok=True)
    for attempt in range(1, 1000):
        path = root / (run_id if attempt == 1 else f"{run_id}-{attempt}")
        try:
            path.mkdir()
        except FileExistsError:
            continue
        return path
    raise BenchError(f"cannot create a result directory for {run_id} in {root}")


def step_dir_name(index: int, proxy: str, path: str, connections: int, rate: int) -> str:
    """``003-baseline-1kib-c64-q20000``: run order first, then the settings."""
    return f"{index:03d}-{proxy}-{path.strip('/') or 'root'}-c{connections}-q{rate}"


def write_json(path: Path, data: object) -> None:
    """Writes atomically, so a crash never leaves half a metadata file."""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=False) + "\n")
    tmp.replace(path)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


# --------------------------------------------------------------------------
# Commands


def oha_args(url: str, rate: int, connections: int, duration_s: int, keepalive: bool = True) -> list[str]:
    """The oha invocation of PLAN.md §4 (without ``--connect-to`` for now)."""
    args = [
        "-z", f"{duration_s}s",
        "-w",
        "-c", str(connections),
        "-q", str(rate),
        "--latency-correction",
        "--no-tui",
        "--output-format", "csv",
    ]  # fmt: skip
    if not keepalive:
        args.append("--disable-keepalive")
    return args + [url]


def docker_run_command(image: str, cpus: Sequence[int], name: str, args: Sequence[str]) -> list[str]:
    """``docker run`` of a pinned image on host networking (PLAN.md §2).

    The csv comes out on the attached stdout; ``--log-driver none`` keeps
    dockerd from writing a second, JSON-wrapped copy of it to its own disk
    (about 70 MB per 70 s at 20,000 req/s).
    """
    return [
        "docker", "run", "--rm",
        "--name", name,
        "--log-driver", "none",
        "--network", "host",
        "--cpuset-cpus", format_cpu_list(cpus),
        image,
        *args,
    ]  # fmt: skip


def backend_command(binary: Path, cpus: Sequence[int], threads: int) -> list[str]:
    """The backend on a free loopback port, pinned with ``taskset``."""
    return [
        "taskset", "-c", format_cpu_list(cpus),
        str(binary), "--listen", "127.0.0.1:0", "--threads", str(threads),
    ]  # fmt: skip


class Recorder:
    """Runs subprocesses and keeps the exact command lines for the results."""

    def __init__(self) -> None:
        self.commands: list[dict[str, object]] = []

    def note(self, argv: Sequence[str], cwd: Path | None, purpose: str) -> None:
        self.commands.append(
            {
                "purpose": purpose,
                "time": isotime(utc_now()),
                "cwd": str(cwd or Path.cwd()),
                "argv": list(argv),
                "shell": shlex.join(argv),
            }
        )

    def output(
        self, argv: Sequence[str], purpose: str, cwd: Path | None = None, env: dict[str, str] | None = None
    ) -> str:
        """Stdout of a short command; BenchError if it fails."""
        self.note(argv, cwd, purpose)
        try:
            done = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=600)
        except (OSError, subprocess.TimeoutExpired) as err:
            raise BenchError(f"{shlex.join(argv)}: {err}") from err
        if done.returncode != 0:
            raise BenchError(f"{shlex.join(argv)} failed ({done.returncode}): {done.stderr.strip()}")
        return done.stdout

    def popen(self, argv: Sequence[str], purpose: str, **kwargs) -> subprocess.Popen:
        """Starts a long-running command in its own session.

        A Ctrl-C on the terminal then reaches only this runner, which stops
        its children itself, in order, instead of racing them. Callers spawn
        under ``signals_deferred()`` so that an interrupt cannot land between
        the fork and their keeping the handle; the child unblocks those
        signals again, since a blocked mask survives exec.
        """
        self.note(argv, kwargs.get("cwd"), purpose)
        try:
            return subprocess.Popen(argv, start_new_session=True, preexec_fn=unblock_held_signals, **kwargs)
        except OSError as err:
            raise BenchError(f"{shlex.join(argv)}: {err}") from err


HELD_SIGNALS = frozenset({signal.SIGINT, signal.SIGTERM, signal.SIGHUP})


@contextlib.contextmanager
def signals_deferred() -> Iterator[None]:
    """Holds SIGINT, SIGTERM and SIGHUP back while a spawn or a cleanup runs."""
    old = signal.pthread_sigmask(signal.SIG_BLOCK, HELD_SIGNALS)
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)


def unblock_held_signals() -> None:
    """``preexec_fn`` of every child: undoes ``signals_deferred()`` in it."""
    signal.pthread_sigmask(signal.SIG_UNBLOCK, HELD_SIGNALS)


def stop_process(proc: subprocess.Popen, timeout: float) -> int:
    """SIGTERM, then SIGKILL after ``timeout``; returns the exit status."""
    with signals_deferred():
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        return proc.returncode


# --------------------------------------------------------------------------
# Backend


class Backend:
    """The backend process, started on entry and stopped on exit."""

    def __init__(self, recorder: Recorder, binary: Path, cpus: Sequence[int], log_path: Path):
        self.recorder = recorder
        self.command = backend_command(binary, cpus, BACKEND_THREADS)
        self.log_path = log_path
        self.proc: subprocess.Popen | None = None
        self.address: tuple[str, int] | None = None
        self.exit_status: int | None = None

    def __enter__(self) -> Backend:
        try:
            # stdout and stderr go to a file, not a pipe nobody drains. An
            # interrupt during the spawn is raised once self.proc is set, so
            # the stop below still finds the process.
            with self.log_path.open("wb") as log, signals_deferred():
                self.proc = self.recorder.popen(
                    self.command, "backend", stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
                )
            self.address = self._wait_ready()
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def _wait_ready(self) -> tuple[str, int]:
        assert self.proc is not None
        deadline = time.monotonic() + BACKEND_READY_TIMEOUT_S
        while time.monotonic() < deadline:
            log = self.log_path.read_text(errors="replace")
            address = parse_listening(log)
            if address:
                # The line comes after bind/listen; a connect proves it.
                try:
                    with socket.create_connection(address, timeout=1):
                        pass
                except OSError as err:
                    raise BenchError(f"backend says it listens on {address}, but: {err}") from err
                return address
            if self.proc.poll() is not None:
                raise BenchError(f"backend exited with status {self.proc.returncode}: {log.strip()}")
            time.sleep(0.02)
        raise BenchError(f"backend not listening after {BACKEND_READY_TIMEOUT_S} s")

    def check_alive(self) -> None:
        if self.proc is not None and self.proc.poll() is not None:
            log = self.log_path.read_text(errors="replace").strip()
            raise BenchError(f"backend died during the run (status {self.proc.returncode}): {log}")

    def stop(self) -> None:
        if self.proc is not None and self.exit_status is None:
            self.exit_status = stop_process(self.proc, BACKEND_STOP_TIMEOUT_S)


# --------------------------------------------------------------------------
# Steps


@dataclasses.dataclass(frozen=True)
class StepSpec:
    proxy: str
    path: str
    connections: int
    rate: int
    duration_s: int = STEP_DURATION_S
    keepalive: bool = True


def run_step(
    recorder: Recorder,
    run_dir: Path,
    name: str,
    index: int,
    spec: StepSpec,
    base_url: str,
    oha_image: str,
    client_cpus: Sequence[int],
) -> dict[str, object]:
    """Runs one oha step; its csv, stderr and step.json go to ``steps/<name>``."""
    step_dir = run_dir / "steps" / name
    step_dir.mkdir(parents=True)
    url = base_url + spec.path
    args = oha_args(url, spec.rate, spec.connections, spec.duration_s, spec.keepalive)
    # Named after the run, so a container left behind by a killed runner can
    # be traced back to it.
    container = f"latency-oha-{run_dir.name}-{index:03d}"
    command = docker_run_command(oha_image, client_cpus, container, args)
    meta: dict[str, object] = {
        "index": index,
        "proxy": spec.proxy,
        "repetition": 1,
        "target_rate": spec.rate,
        "connections": spec.connections,
        "path": spec.path,
        "url": url,
        "keepalive": spec.keepalive,
        "duration_s": spec.duration_s,
        "warmup_s": STEP_WARMUP_S,
        "client_cpus": format_cpu_list(client_cpus),
        "oha_args": args,
        "command": command,
        "container": container,
        "csv": "oha.csv",
        "stderr": "oha.stderr",
        "status": "running",
        "started": isotime(utc_now()),
    }
    write_json(step_dir / "step.json", meta)
    print(f"step {name}: {shlex.join(command)}", flush=True)
    proc = None
    try:
        with (
            (step_dir / "oha.csv").open("wb") as out,
            (step_dir / "oha.stderr").open("wb") as err,
            signals_deferred(),
        ):
            proc = recorder.popen(
                command, f"oha step {name}", stdin=subprocess.DEVNULL, stdout=out, stderr=err
            )
        try:
            exit_code = proc.wait(spec.duration_s + STEP_GRACE_S)
        except subprocess.TimeoutExpired:
            raise BenchError(f"oha still running {STEP_GRACE_S} s after its {spec.duration_s} s") from None
        meta["exit_code"] = exit_code
        if exit_code != 0:
            stderr = (step_dir / "oha.stderr").read_text(errors="replace").strip()
            raise BenchError(f"oha exited with status {exit_code}: {stderr}")
        meta["status"] = "completed"
    except BaseException as err:
        meta["status"] = "interrupted" if isinstance(err, (KeyboardInterrupt, Interrupted)) else "failed"
        meta["error"] = str(err) or type(err).__name__
        stop_container(container, proc)
        raise
    finally:
        meta["finished"] = isotime(utc_now())
        csv = step_dir / "oha.csv"
        meta["csv_bytes"] = csv.stat().st_size if csv.exists() else 0
        write_json(step_dir / "step.json", meta)
    return meta


def remove_container(name: str) -> None:
    """Kills and removes a container, if it still exists (cleanup path)."""
    with signals_deferred():
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60, check=False)


def stop_container(
    name: str, proc: subprocess.Popen | None, timeout: float = CONTAINER_STOP_TIMEOUT_S
) -> int | None:
    """Removes a step's container and waits for its docker client to exit.

    Signalling the docker client does not stop its container, and a removal
    that lands before the daemon has created the container finds nothing,
    after which the client still creates and starts it. So the container is
    removed again until the client has exited (removing it is what ends the
    client), the client is killed if it outlives ``timeout``, and the
    container is removed once more after that. Returns the client's status.
    """
    with signals_deferred():
        deadline = time.monotonic() + timeout
        while proc is not None and proc.poll() is None:
            if time.monotonic() >= deadline:
                proc.kill()
                proc.wait()
                break
            remove_container(name)
            try:
                proc.wait(CONTAINER_STOP_POLL_S)
            except subprocess.TimeoutExpired:
                pass
        remove_container(name)
        return None if proc is None else proc.returncode


# --------------------------------------------------------------------------
# Environment


def git_state(recorder: Recorder) -> dict[str, object]:
    sha = recorder.output(["git", "rev-parse", "HEAD"], "git sha", REPO_ROOT).strip()
    branch = recorder.output(["git", "rev-parse", "--abbrev-ref", "HEAD"], "git branch", REPO_ROOT).strip()
    status = recorder.output(["git", "status", "--porcelain"], "git dirty state", REPO_ROOT)
    changed = [line for line in status.splitlines() if line.strip()]
    return {"sha": sha, "branch": branch, "dirty": bool(changed), "changed": changed}


def frequency_state(cpus: Sequence[int]) -> tuple[dict[str, object], list[str], Boost]:
    """Governors, drivers, EPP and boost; plus the governor problems."""
    governors = read_cpufreq(SYSFS_CPU, cpus, "scaling_governor")
    boost = boost_state(read_boost(SYSFS_CPU))
    record = {
        "governor": summarize(governors),
        "driver": summarize(read_cpufreq(SYSFS_CPU, cpus, "scaling_driver")),
        "energy_performance_preference": summarize(
            read_cpufreq(SYSFS_CPU, cpus, "energy_performance_preference")
        ),
        "amd_pstate_status": read_text(SYSFS_CPU / "amd_pstate" / "status"),
        "boost": boost.state,
        "boost_sources": boost.sources,
    }
    return record, check_governors(governors), boost


def summarize(per_cpu: dict[int, str | None]) -> dict[str, str | None]:
    """``{value: cpu list}``, compact when every CPU agrees."""
    by_value: dict[str | None, list[int]] = {}
    for cpu, value in per_cpu.items():
        by_value.setdefault(value, []).append(cpu)
    return {str(value): format_cpu_list(cpus) for value, cpus in by_value.items()}


def backend_binary(recorder: Recorder, given: Path | None) -> tuple[Path, dict[str, object]]:
    """The release backend: the given binary, or a ``cargo build`` of it."""
    info: dict[str, object] = {}
    if given is None:
        build = ["cargo", "build", "--release", "--locked"]
        print(f"building the backend: {shlex.join(build)}", flush=True)
        recorder.output(build, "build backend", BACKEND_DIR)
        info["rustc"] = recorder.output(["rustc", "--version"], "rustc version", BACKEND_DIR).strip()
        binary = BACKEND_BIN
    else:
        binary = given.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise BenchError(f"backend binary {binary} is missing or not executable")
    manifest = tomllib.loads((BACKEND_DIR / "Cargo.toml").read_text())
    info.update(
        path=str(binary),
        sha256=sha256_file(binary),
        crate_version=manifest["package"]["version"],
        threads=BACKEND_THREADS,
        built_here=given is None,
    )
    return binary, info


def docker_image(recorder: Recorder, ref: str) -> dict[str, object]:
    """Pulls the image if needed (before any timed step) and records it."""
    inspect = ["docker", "image", "inspect", "--format", "{{json .}}", ref]
    try:
        out = recorder.output(inspect, "inspect image")
    except BenchError:
        recorder.output(["docker", "pull", ref], "pull image")
        out = recorder.output(inspect, "inspect image")
    data = json.loads(out)
    return {"reference": ref, "id": data.get("Id"), "repo_digests": data.get("RepoDigests")}


def raise_nofile() -> dict[str, int]:
    """Raises this process's soft RLIMIT_NOFILE; children inherit it."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    new_soft = plan_nofile(soft, hard, NOFILE_REQUIRED)
    if new_soft != soft:
        resource.setrlimit(resource.RLIMIT_NOFILE, (new_soft, hard))
    return {"soft_before": soft, "soft": new_soft, "hard": hard}


# --------------------------------------------------------------------------
# Main


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    def positive(text: str) -> int:
        value = int(text)
        if value < 1:
            raise argparse.ArgumentTypeError("must be at least 1")
        return value

    parser = argparse.ArgumentParser(
        prog="run.py",
        description="Latency benchmark runner (PLAN.md). Milestone 2: one baseline step.",
    )
    parser.add_argument("--proxy", choices=("baseline",), default="baseline",
                        help="target of the step; only the direct-to-backend baseline exists yet")
    parser.add_argument("--rate", type=positive, required=True, help="target requests per second (oha -q)")
    parser.add_argument("--connections", type=positive, default=64, help="connections (oha -c), default 64")
    parser.add_argument("--path", choices=BACKEND_PATHS, default="/1kib",
                        help="backend endpoint, default /1kib")
    parser.add_argument("--duration", type=positive, default=STEP_DURATION_S,
                        help=f"step length in seconds, default {STEP_DURATION_S} (PLAN.md §4);"
                        f" the first {STEP_WARMUP_S} s are warm-up")
    parser.add_argument("--backend-bin", type=Path, help="use this backend binary instead of building it")
    parser.add_argument("--results-dir", type=Path, default=RESULTS_DIR, help="default: results/ here")
    parser.add_argument("--dry-run", action="store_true",
                        help="check the test bed and print the CPU allocation, then exit")
    return parser.parse_args(argv)


def on_signal(signum: int, _frame: object) -> None:
    raise Interrupted(signal.Signals(signum).name)


def main(argv: Sequence[str]) -> int:
    args = parse_args(argv)
    for signum in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, on_signal)
    recorder = Recorder()
    for tool in ("lscpu", "taskset", "docker", "git"):
        if shutil.which(tool) is None:
            raise BenchError(f"{tool} not found in PATH")

    # Explicit columns and the C locale keep the output format fixed.
    lscpu = recorder.output(
        ["lscpu", "-e=CPU,CORE,SOCKET,NODE,ONLINE"], "cpu topology", env={**os.environ, "LC_ALL": "C"}
    )
    cores = parse_lscpu_e(lscpu)
    allocation = allocate(cores)
    online = sorted(cpu for core in cores for cpu in core.cpus)
    frequency, problems, boost = frequency_state(online)
    print("cpus:", ", ".join(f"{k} {v}" for k, v in allocation.as_dict().items()))
    governor: dict[str, str] = frequency["governor"]  # type: ignore[assignment]
    print(f"governor: {'; '.join(f'{g} on {cpus}' for g, cpus in governor.items())}; boost: {boost.state}")
    if problems:
        raise BenchError("CPU governor must be 'performance' on every CPU:\n  " + "\n  ".join(problems))
    if boost.state != "off":
        print(f"warning: boost is {boost.state}; PLAN.md §3 wants it the same for every run, ideally off")
    if args.dry_run:
        return 0

    # The runner itself stays on the OS cores, with its children until they
    # are pinned elsewhere.
    os.sched_setaffinity(0, allocation.os)
    nofile = raise_nofile()
    git = git_state(recorder)
    images = parse_images_lock(IMAGES_LOCK.read_text())
    if "oha" not in images:
        raise BenchError("images.lock has no oha image")
    docker_server = recorder.output(
        ["docker", "version", "--format", "{{.Server.Version}}"], "docker version"
    )
    oha = docker_image(recorder, images["oha"])
    binary, backend_info = backend_binary(recorder, args.backend_bin)

    started = utc_now()
    run_dir = create_run_dir(args.results_dir, make_run_id(started, str(git["sha"]), bool(git["dirty"])))
    (run_dir / "lscpu-e.txt").write_text(lscpu)
    run: dict[str, object] = {
        "run_id": run_dir.name,
        "status": "running",
        "started": isotime(started),
        "runner_argv": sys.orig_argv,
        "python_executable": sys.executable,
        "environment": {
            "kernel": platform.release(),
            "kernel_version": read_text(Path("/proc/version")),
            "cpu_model": parse_cpu_model(read_text(Path("/proc/cpuinfo")) or ""),
            **frequency,
            "python": platform.python_version(),
            "docker_server": docker_server.strip(),
            "rlimit_nofile": nofile,
        },
        "git": git,
        "cpus": allocation.as_dict(),
        "backend": backend_info,
        "client": {"tool": "oha", "image": oha},
        "steps": [],
        "commands": recorder.commands,
    }
    write_json(run_dir / "run.json", run)
    print(f"results: {run_dir}", flush=True)

    spec = StepSpec(args.proxy, args.path, args.connections, args.rate, args.duration)
    steps: list[str] = run["steps"]  # type: ignore[assignment]
    backend = Backend(recorder, binary, allocation.backend, run_dir / "backend.log")
    try:
        with backend:
            assert backend.address is not None
            backend_info["address"] = "%s:%d" % backend.address
            # Later milestones put a proxy between the client and the
            # backend here; the baseline targets the backend directly.
            base_url = "http://%s:%d" % backend.address
            name = step_dir_name(1, spec.proxy, spec.path, spec.connections, spec.rate)
            steps.append(f"steps/{name}")
            run_step(recorder, run_dir, name, 1, spec, base_url, oha["reference"], allocation.client)
            backend.check_alive()
        run["status"] = "completed"
    except BaseException as err:
        run["status"] = "interrupted" if isinstance(err, (KeyboardInterrupt, Interrupted)) else "failed"
        run["error"] = str(err) or type(err).__name__
        raise
    finally:
        backend_info["exit_status"] = backend.exit_status
        run["finished"] = isotime(utc_now())
        write_json(run_dir / "run.json", run)
        print(f"run {run['status']}: {run_dir}", flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except BenchError as err:
        print(f"run.py: {err}", file=sys.stderr)
        sys.exit(2)
    except (KeyboardInterrupt, Interrupted):
        print("run.py: interrupted", file=sys.stderr)
        sys.exit(130)
