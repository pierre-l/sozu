#!/usr/bin/env python3
"""Runner of the latency benchmark (PLAN.md §3, §4, §6).

Milestones 2 to 5: it checks the test bed, records the environment, starts
the backend pinned to its cores, and for each target (``--proxy``: the
backend directly, the baseline, or Sōzu or HAProxy in front of it, on the
proxy CPU) runs one client step per target rate and client. It samples the
client's, the backend's and the proxy's CPU over the measured window,
applies the client-headroom and correctness checks of PLAN.md §6 and writes
everything to ``results/<run-id>/``. The client is oha (the benchmark's),
the locally built oha-prealloc, or wrk2 (the cross-check of milestone 4).
``--smoke`` runs the smoke test of milestone 5 instead: one short low-rate
step per backend endpoint for the baseline and each proxy. nginx, Traefik,
the scenarios and the analysis come in later milestones.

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
import gzip
import hashlib
import http.client
import itertools
import json
import os
import platform
import re
import resource
import shlex
import shutil
import signal
import socket
import string
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path
from typing import Callable, Iterable, Iterator, Sequence

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent.parent
BACKEND_DIR = HERE / "backend"
BACKEND_BIN = BACKEND_DIR / "target" / "release" / "latency-backend"
IMAGES_LOCK = HERE / "images.lock"
CONFIGS_DIR = HERE / "configs"
SOZU_BIN = REPO_ROOT / "target" / "release" / "sozu"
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
# Each endpoint's body size (backend/README.md), which every response must
# have (PLAN.md §6, correctness).
BACKEND_BODY_BYTES = {"/0b": 0, "/1kib": 1024, "/100kib": 102_400, "/1mib": 1_048_576}
BACKEND_PATHS = tuple(BACKEND_BODY_BYTES)
DEFAULT_PATH = "/1kib"
BACKEND_READY_TIMEOUT_S = 10.0
BACKEND_STOP_TIMEOUT_S = 5.0
# backend/README.md: the backend holds one descriptor per connection and does
# not raise its own RLIMIT_NOFILE. PLAN.md §4 S2 goes up to 16,384
# connections; the margin covers the listeners and the proxy's side later.
NOFILE_REQUIRED = 16_384 + 1_024

# PLAN.md §4: one 70 s run per step, of which the first 10 s are warm-up.
STEP_DURATION_S = 70
STEP_WARMUP_S = 10
# The smoke test (PLAN.md §7, milestone 5): a functional check, not a
# measurement. One short step per endpoint at a rate low enough for any
# machine, governor and boost; measured from the start, so that every
# request oha schedules must come back as a row.
SMOKE_RATE = 100
SMOKE_DURATION_S = 5
SMOKE_WARMUP_S = 0

# Proxies (PLAN.md §3). They accept PLAN.md §4 S2's largest step, 16,384
# client connections, with a margin; Sōzu's buffer pool may grow to two
# buffers per connection (configs/sozu.toml). A proxy holds two descriptors
# per client connection (client and backend sides): a container's limit is
# set high enough for that, and Sōzu raises its own soft limit.
PROXY_MAX_CONNECTIONS = 20_000
SOZU_MAX_BUFFERS = 2 * PROXY_MAX_CONNECTIONS
PROXY_NOFILE = 65_536
# How long a proxy may take to start routing, and to stop once asked.
PROXY_READY_TIMEOUT_S = 30.0
PROXY_STOP_TIMEOUT_S = 10.0
PROXY_POLL_S = 0.05
# One request of the routing check (wait_routable); 1 MiB on loopback.
ROUTE_CHECK_TIMEOUT_S = 5.0
# Where HAProxy's rendered config is mounted, read-only, in its container.
HAPROXY_CONFIG_PATH = "/usr/local/etc/haproxy/haproxy.cfg"
# A unix socket's path is limited to 108 bytes (sun_path), with its NUL.
UNIX_SOCKET_PATH_MAX = 107
# How long oha may run past its duration (`-w` waits for in-flight requests)
# before the step is aborted.
STEP_GRACE_S = 120
# Cleanup of a step's container: how long to keep removing it while its
# docker client is still alive, and how often (see stop_container).
CONTAINER_STOP_TIMEOUT_S = 15.0
CONTAINER_STOP_POLL_S = 0.2
# How long to wait for a step's container to have a process, and how often to
# ask the daemon, before its CPU is given up as unmeasured.
CONTAINER_START_TIMEOUT_S = 30.0
CONTAINER_START_POLL_S = 0.05

# The header of oha's csv (oha 1.17.0, `print_csv` in src/printer.rs), as
# PLAN.md §2 and §4 assume it. `request-start` is when the request was
# actually sent, in seconds since oha's start; `request-duration` runs from
# its scheduled time with --latency-correction; `Response-delay` (TTFB) from
# the actual send. Only successful requests get a row.
OHA_CSV_HEADER = "request-start,DNS,DNS+dialup,Response-delay,request-duration,bytes,status"
# oha.csv is gzipped once the step is over (about 3.5 times smaller); level 1
# is the fastest and only a few percent larger than the default level 6.
CSV_GZIP_LEVEL = 1

# PLAN.md §6, client headroom: the client's CPU over the measured window must
# stay under this share of its cpuset, and the achieved rate must reach this
# share of the target.
CLIENT_CPU_MAX_SHARE = 0.70
ACHIEVED_RATE_MIN_SHARE = 0.99
# The client's and backend's CPU are sampled once a second from the start of
# the oha container. The CPU window runs from the end of the warm-up to one
# second before the step's end, so its last sample cannot race oha's exit
# (after which the container's cgroup is gone).
SAMPLE_INTERVAL_S = 1
CPU_WINDOW_END_MARGIN_S = 1
CGROUP_ROOT = Path("/sys/fs/cgroup")
PROC = Path("/proc")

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


@dataclasses.dataclass(frozen=True)
class LockedImage:
    """One ``images.lock`` entry.

    A registry image is pinned by the ``@sha256:`` digest in its reference.
    A locally built image has no registry digest: it is pinned by its image
    id, and ``build`` says how it was built (``source``, ``dockerfile``,
    ``base``), so it can be rebuilt and checked.
    """

    name: str
    reference: str
    image_id: str | None = None
    build: dict[str, str] = dataclasses.field(default_factory=dict)

    @property
    def run_reference(self) -> str:
        """What ``docker run`` is given: the digest reference, or the image id."""
        return self.image_id or self.reference


_SHA256 = r"sha256:[0-9a-f]{64}"
# Fields of a local image's line; ``id`` is required, and one of ``source``
# and ``dockerfile``.
LOCAL_IMAGE_FIELDS = ("id", "source", "dockerfile", "base")


def parse_images_lock(text: str) -> dict[str, LockedImage]:
    """``images.lock``: one image per line, ``#`` comments.

    ``<name> <repo[:tag]>@sha256:<digest>`` for a registry image, or
    ``<name> <repo:tag> id=sha256:<id> [source=<repo>@<commit>]
    [dockerfile=<path>] [base=<ref>,...]`` for a locally built one.
    """
    images: dict[str, LockedImage] = {}
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        fields = line.split()
        if len(fields) < 2:
            raise BenchError(f"images.lock line {number}: expected '<name> <reference> [key=value...]'")
        name, ref, *rest = fields
        if name in images:
            raise BenchError(f"images.lock line {number}: {name!r} listed twice")
        if "@" in ref:
            if not re.fullmatch(rf"[^@\s]+@{_SHA256}", ref):
                raise BenchError(f"images.lock line {number}: {ref!r} is not pinned by sha256 digest")
            if rest:
                raise BenchError(f"images.lock line {number}: a registry image takes no key=value fields")
            images[name] = LockedImage(name, ref)
            continue
        values: dict[str, str] = {}
        for field in rest:
            key, sep, value = field.partition("=")
            if not sep or not value or key not in LOCAL_IMAGE_FIELDS:
                raise BenchError(
                    f"images.lock line {number}: {field!r} is not one of"
                    f" {', '.join(k + '=...' for k in LOCAL_IMAGE_FIELDS)}"
                )
            if key in values:
                raise BenchError(f"images.lock line {number}: {key}= given twice")
            values[key] = value
        image_id = values.pop("id", None)
        if image_id is None:
            raise BenchError(
                f"images.lock line {number}: {ref!r} is not pinned: a registry image needs an"
                " @sha256: digest, a local one id=sha256:<image id>"
            )
        if not re.fullmatch(_SHA256, image_id):
            raise BenchError(f"images.lock line {number}: id={image_id} is not sha256:<64 hex digits>")
        if "source" not in values and "dockerfile" not in values:
            raise BenchError(f"images.lock line {number}: a local image needs source= or dockerfile=")
        images[name] = LockedImage(name, ref, image_id, values)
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
# CPU accounting (PLAN.md §4 "client CPU", §6 client headroom)


def parse_cgroup_cpu_stat(text: str) -> dict[str, int]:
    """cgroup v2 ``cpu.stat``: ``<key> <value>`` lines, in microseconds."""
    stat = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[1].isdigit():
            stat[fields[0]] = int(fields[1])
    for key in ("usage_usec", "user_usec", "system_usec"):
        if key not in stat:
            raise BenchError(f"cpu.stat has no {key}: {text!r}")
    return stat


def parse_proc_cgroup(text: str) -> str:
    """The cgroup v2 path in ``/proc/<pid>/cgroup`` (its ``0::<path>`` line)."""
    for line in text.splitlines():
        if line.startswith("0::"):
            return line[3:].strip()
    raise BenchError(f"no cgroup v2 entry in /proc/<pid>/cgroup (cgroup v1?): {text!r}")


def parse_proc_pid_stat(text: str, clock_ticks: int) -> int:
    """User plus system CPU of a process, all threads, in microseconds.

    ``/proc/<pid>/stat`` fields 14 and 15 (utime, stime) are in clock ticks;
    the command name (field 2) can hold spaces and parentheses, so fields are
    counted from its last ``)``.
    """
    try:
        after_comm = text[text.rindex(")") + 1 :].split()
        utime, stime = int(after_comm[11]), int(after_comm[12])
    except (ValueError, IndexError):
        raise BenchError(f"unexpected /proc/<pid>/stat: {text!r}") from None
    return (utime + stime) * 1_000_000 // clock_ticks


def parse_proc_pid_identity(text: str) -> tuple[str, int, int]:
    """State, parent pid and process group of a ``/proc/<pid>/stat`` (fields 3 to 5)."""
    try:
        after_comm = text[text.rindex(")") + 1 :].split()
        return after_comm[0], int(after_comm[1]), int(after_comm[2])
    except (ValueError, IndexError):
        raise BenchError(f"unexpected /proc/<pid>/stat: {text!r}") from None


def parse_vm_rss_kib(status: str) -> int:
    """Resident memory of a process, in KiB, from its ``/proc/<pid>/status``."""
    match = re.search(r"^VmRSS:\s+(\d+) kB$", status, re.MULTILINE)
    if not match:
        raise BenchError("no VmRSS line in /proc/<pid>/status")
    return int(match.group(1))


def parse_proc_stat_cpus(text: str) -> dict[int, tuple[int, int]]:
    """Per-CPU ``(busy, total)`` clock ticks from ``/proc/stat``.

    Busy is everything but idle and iowait; guest time is already counted in
    user and nice, so it is not added again.
    """
    cpus = {}
    for line in text.splitlines():
        fields = line.split()
        if not fields or not re.fullmatch(r"cpu\d+", fields[0]):
            continue
        values = [int(v) for v in fields[1:9]]  # user .. steal
        if len(values) < 5:
            raise BenchError(f"unexpected /proc/stat line: {line!r}")
        idle = values[3] + values[4]
        total = sum(values)
        cpus[int(fields[0][3:])] = (total - idle, total)
    return cpus


def host_cpu_busy(
    before: dict[int, tuple[int, int]], after: dict[int, tuple[int, int]]
) -> dict[str, float | None]:
    """Busy percentage of each CPU between two ``/proc/stat`` snapshots."""
    busy: dict[str, float | None] = {}
    for cpu in sorted(set(before) & set(after)):
        d_busy = after[cpu][0] - before[cpu][0]
        d_total = after[cpu][1] - before[cpu][1]
        busy[str(cpu)] = round(100 * d_busy / d_total, 1) if d_total > 0 else None
    return busy


def parse_nofile_limit(limits: str) -> dict[str, str] | None:
    """The ``Max open files`` soft and hard limits of ``/proc/<pid>/limits``."""
    match = re.search(r"^Max open files\s+(\S+)\s+(\S+)", limits, re.MULTILINE)
    return {"soft": match.group(1), "hard": match.group(2)} if match else None


def window_cpu_percent(
    samples: Sequence[dict[str, float]], key: str, start_s: float, end_s: float
) -> float | None:
    """Average CPU of ``key`` between the samples taken at ``start_s`` and ``end_s``.

    ``samples`` carry their nominal time ``k`` (seconds since the container
    started, on the sampling grid), the time ``t`` they were actually taken,
    and cumulative microseconds per key. The result is in percent of one CPU
    over the actual time between the two samples; None when either sample, or
    ``key`` in it, is missing (the container exited early, or a read failed).
    """
    by_k = {sample["k"]: sample for sample in samples}
    first, last = by_k.get(start_s), by_k.get(end_s)
    if first is None or last is None or end_s <= start_s:
        return None
    if first.get(key) is None or last.get(key) is None:
        return None
    elapsed = last["t"] - first["t"]
    if elapsed <= 0:
        return None
    return round((last[key] - first[key]) / 1e4 / elapsed, 1)


def cpu_window(warmup_s: int, duration_s: int) -> tuple[int, int]:
    """Start and end, in seconds since the container started, of the CPU window."""
    return warmup_s, max(warmup_s, duration_s - CPU_WINDOW_END_MARGIN_S)


# --------------------------------------------------------------------------
# oha's csv (PLAN.md §2, §4)


@dataclasses.dataclass
class CsvSummary:
    """Row counts of one oha csv, split by the measured window.

    The window is ``[warmup_s, duration_s)`` of ``request-start``. Status
    codes and body sizes are counted for the rows in the window
    (``status``, ``bytes``) and for every row (``status_all``,
    ``bytes_all``, which the correctness check of PLAN.md §6 reads).
    """

    rows: int = 0
    rows_warmup: int = 0
    rows_window: int = 0
    rows_after: int = 0
    status: dict[str, int] = dataclasses.field(default_factory=dict)
    bytes: dict[str, int] = dataclasses.field(default_factory=dict)
    status_all: dict[str, int] = dataclasses.field(default_factory=dict)
    bytes_all: dict[str, int] = dataclasses.field(default_factory=dict)
    first_start_s: float | None = None
    last_start_s: float | None = None


def summarize_csv(chunks: Iterable[bytes], warmup_s: float, duration_s: float) -> CsvSummary:
    """Counts oha csv rows from chunks of its bytes, split anywhere.

    The first line must be ``OHA_CSV_HEADER``: a different oha would put
    other columns where analyze.py expects these. A row without seven
    fields, or with a non-numeric start, means the csv is cut or not oha's.
    """
    summary = CsvSummary()
    pending = b""
    header: bytes | None = None

    def count(line: bytes) -> None:
        fields = line.split(b",")
        if len(fields) != 7:
            raise BenchError(f"oha csv row {summary.rows + 1} has {len(fields)} fields: {line[:200]!r}")
        try:
            start = float(fields[0])
        except ValueError:
            raise BenchError(f"oha csv row {summary.rows + 1}: bad request-start {fields[0][:50]!r}") from None
        summary.rows += 1
        # oha sorts its rows by start, but nothing here relies on it.
        summary.first_start_s = start if summary.first_start_s is None else min(summary.first_start_s, start)
        summary.last_start_s = start if summary.last_start_s is None else max(summary.last_start_s, start)
        status = fields[6].strip().decode(errors="replace")
        size = fields[5].strip().decode(errors="replace")
        summary.status_all[status] = summary.status_all.get(status, 0) + 1
        summary.bytes_all[size] = summary.bytes_all.get(size, 0) + 1
        if start < warmup_s:
            summary.rows_warmup += 1
        elif start < duration_s:
            summary.rows_window += 1
            summary.status[status] = summary.status.get(status, 0) + 1
            summary.bytes[size] = summary.bytes.get(size, 0) + 1
        else:
            summary.rows_after += 1

    def take(line: bytes) -> None:
        nonlocal header
        line = line.rstrip(b"\r")
        if header is None:
            header = line
            if header.decode(errors="replace") != OHA_CSV_HEADER:
                raise BenchError(f"oha csv header is {header[:200]!r}, expected {OHA_CSV_HEADER!r}")
        elif line:
            count(line)

    for chunk in chunks:
        lines = (pending + chunk).split(b"\n")
        pending = lines.pop()
        for line in lines:
            take(line)
    if pending:  # the last line, without its newline
        take(pending)
    if header is None:
        raise BenchError("oha csv is empty: no header")
    return summary


def request_accounting(summary: CsvSummary, target_rate: int, warmup_s: int, duration_s: int) -> dict[str, object]:
    """Scheduled requests, achieved rate and shortfall over the measured window.

    oha with ``-q`` schedules ``target_rate`` requests per second, so the
    window holds ``target_rate × (duration_s − warmup_s)`` of them. Failed
    requests have no row, so ``shortfall = scheduled − rows``. It is
    negative when requests scheduled during the warm-up are only sent in the
    window (oha catching up a backlog).
    """
    window_s = duration_s - warmup_s
    if window_s <= 0:
        raise BenchError(f"empty measured window: duration {duration_s} s, warm-up {warmup_s} s")
    scheduled = target_rate * window_s
    return {
        "window_s": [warmup_s, duration_s],
        "scheduled": scheduled,
        "rows": summary.rows,
        "rows_warmup": summary.rows_warmup,
        "rows_window": summary.rows_window,
        "rows_after": summary.rows_after,
        "shortfall": scheduled - summary.rows_window,
        # Not rounded: the achieved-rate check compares this exact value.
        "achieved_rate": summary.rows_window / window_s,
        "status": dict(sorted(summary.status.items())),
        "bytes": dict(sorted(summary.bytes.items())),
        "status_all": dict(sorted(summary.status_all.items())),
        "bytes_all": dict(sorted(summary.bytes_all.items())),
        "first_start_s": summary.first_start_s,
        "last_start_s": summary.last_start_s,
    }


# --------------------------------------------------------------------------
# wrk2's output (PLAN.md §7, milestone 4)

# wrk2 (giltene/wrk2 at 44a94c1, src/wrk.h and src/wrk.c): each thread opens
# connections / threads connections, staggered 5 ms apart, and resets its
# latency histograms once ("calibrate") CALIBRATE_DELAY_MS + 5 ms per
# connection after it starts; only what completes after that is in the
# percentiles. Every thread stops at the same deadline, ``-d`` after the
# start. The request count it prints covers the whole run, calibration
# included.
WRK2_CALIBRATE_DELAY_MS = 10_000
WRK2_CONNECT_STAGGER_MS = 5

_WRK2_TIME_UNITS_MS = {"us": 1e-3, "ms": 1.0, "s": 1e3, "m": 60e3, "h": 3600e3}


def wrk2_connections(connections: int, threads: int) -> int:
    """The connections wrk2 opens: ``connections / threads`` per thread, rounded down."""
    return connections // threads * threads


def wrk2_window_s(connections: int, threads: int, duration_s: int) -> tuple[float, float]:
    """The window wrk2's percentiles cover, in seconds from its start."""
    start = (WRK2_CALIBRATE_DELAY_MS + connections // threads * WRK2_CONNECT_STAGGER_MS) / 1000
    return start, float(duration_s)


def parse_wrk2_time_ms(text: str) -> float:
    """A wrk2 time (``63.00us``, ``0.88ms``, ``1.02s``, ``1.17m``) in milliseconds."""
    match = re.fullmatch(r"(\d+(?:\.\d+)?)(us|ms|s|m|h)", text)
    if not match:
        raise BenchError(f"unexpected wrk2 time {text!r}")
    # wrk2 prints 2 decimals of its unit, so 0.01 us at best: 6 decimals of
    # a millisecond keep all of it and drop the float noise (700.00us is 0.7).
    return round(float(match.group(1)) * _WRK2_TIME_UNITS_MS[match.group(2)], 6)


def percentile_key(percent: str) -> str:
    """``99.900`` -> ``p99.9``, ``100.000`` -> ``p100``."""
    return "p" + format(float(percent), "g")


# The percentiles every wrk2 latency distribution must have: step.json's
# (``latency_summary``) and p100.
WRK2_PERCENTILES = ("p50", "p90", "p99", "p99.9", "p99.99", "p100")

_WRK2_DISTRIBUTION = re.compile(r"^\s*Latency Distribution \(HdrHistogram - (.+)\)$")
# wrk2 pads a time in seconds to the width of one in ms or us: " 50.000%    1.19s "
# ends with a space (seen at 150,000 req/s, milestone 4).
_WRK2_PERCENTILE = re.compile(r"^\s*(\d+\.\d+)%\s+(\S+)\s*$")
_WRK2_SPECTRUM_ROW = re.compile(r"^\s*(\d+\.\d+)\s+(\d+\.\d+)\s+(\d+)\s+(\S+)\s*$")
_WRK2_MEAN = re.compile(r"^#\[Mean\s*=\s*([\d.]+), StdDeviation\s*=\s*([\d.]+)\]$")
_WRK2_MAX = re.compile(r"^#\[Max\s*=\s*([\d.]+), Total count\s*=\s*(\d+)\]$")


def parse_wrk2_distribution(lines: Sequence[str]) -> dict[str, object]:
    """One ``Latency Distribution`` section: its percentiles, spectrum and footer.

    The percentile lines are in wrk2's own units, rounded to 2 decimals; the
    spectrum and the footer are in milliseconds with 3 decimals (HdrHistogram
    with 3 significant digits, so to about 0.1%). A percentile step.json
    reports that the section lacks is listed in ``missing_percentiles``
    rather than raised: the step is then invalid (``wrk2_percentiles_check``),
    and the run goes on.
    """
    percentiles: dict[str, float] = {}
    spectrum: list[list[float]] = []
    footer: dict[str, float] = {}
    for line in lines:
        if match := _WRK2_PERCENTILE.match(line):
            percentiles[percentile_key(match.group(1))] = parse_wrk2_time_ms(match.group(2))
        elif match := _WRK2_SPECTRUM_ROW.match(line):
            spectrum.append([float(match.group(1)), float(match.group(2)), int(match.group(3))])
        elif match := _WRK2_MEAN.match(line.strip()):
            footer["mean_ms"], footer["stddev_ms"] = float(match.group(1)), float(match.group(2))
        elif match := _WRK2_MAX.match(line.strip()):
            footer["max_ms"], footer["count"] = float(match.group(1)), int(match.group(2))
    missing = [key for key in WRK2_PERCENTILES if key not in percentiles]
    if "count" not in footer or "mean_ms" not in footer:
        raise BenchError("wrk2 latency distribution has no #[Mean ...] / #[Max ...] footer: output cut?")
    return {"percentiles_ms": percentiles, "missing_percentiles": missing, **footer, "spectrum": spectrum}


def parse_wrk2_output(text: str) -> dict[str, object]:
    """wrk2's stdout with ``--latency`` (and ``-U``), as numbers.

    ``latency`` is the corrected distribution (measured from when each
    request should have been sent), ``uncorrected_latency`` the one measured
    from the actual send (``-U`` only, else None). Socket errors and
    non-2xx/3xx responses (status > 399) are only printed when not zero.
    """
    lines = text.splitlines()
    result: dict[str, object] = {
        "threads": None,
        "connections_requested": None,
        "calibration": [],
        "latency": None,
        "uncorrected_latency": None,
        "socket_errors": {"connect": 0, "read": 0, "write": 0, "timeout": 0},
        "non_2xx_or_3xx": 0,
    }
    sections: list[tuple[str, int]] = []
    for i, line in enumerate(lines):
        if match := _WRK2_DISTRIBUTION.match(line):
            sections.append((match.group(1), i))
        elif match := re.match(r"^\s*(\d+) threads and (\d+) connections$", line):
            result["threads"], result["connections_requested"] = int(match.group(1)), int(match.group(2))
        elif match := re.match(
            r"^\s*Thread calibration: mean lat\.: ([\d.]+)ms, rate sampling interval: (\d+)ms$", line
        ):
            result["calibration"].append(  # type: ignore[union-attr]
                {"mean_ms": float(match.group(1)), "sampling_interval_ms": int(match.group(2))}
            )
        elif match := re.match(r"^\s*(\d+) requests in (\S+), (\S+) read$", line):
            result["requests"] = int(match.group(1))
            result["runtime_s"] = parse_wrk2_time_ms(match.group(2)) / 1000
            result["read"] = match.group(3)
        elif match := re.match(r"^\s*Socket errors: connect (\d+), read (\d+), write (\d+), timeout (\d+)$", line):
            result["socket_errors"] = dict(zip(("connect", "read", "write", "timeout"), map(int, match.groups())))
        elif match := re.match(r"^\s*Non-2xx or 3xx responses: (\d+)$", line):
            result["non_2xx_or_3xx"] = int(match.group(1))
        elif match := re.match(r"^Requests/sec:\s+([\d.]+)$", line):
            result["requests_per_s"] = float(match.group(1))
    for n, (title, start) in enumerate(sections):
        end = sections[n + 1][1] if n + 1 < len(sections) else len(lines)
        if title.startswith("Recorded Latency"):
            key = "latency"
        elif title.startswith("Uncorrected Latency"):
            key = "uncorrected_latency"
        else:
            raise BenchError(f"unexpected wrk2 latency distribution {title!r}")
        if result[key] is not None:
            raise BenchError(f"wrk2 output has two {title!r} distributions")
        result[key] = parse_wrk2_distribution(lines[start + 1 : end])
    if result["latency"] is None:
        raise BenchError("wrk2 output has no recorded latency distribution: was it run with --latency?")
    if "requests" not in result or "requests_per_s" not in result:
        raise BenchError("wrk2 output has no 'requests in' or 'Requests/sec' line: output cut?")
    return result


def latency_summary(distribution: dict[str, object] | None) -> dict[str, float | None] | None:
    """The percentiles step.json reports, in ms, from one parsed distribution (None if missing)."""
    if distribution is None:
        return None
    percentiles: dict[str, float] = distribution["percentiles_ms"]  # type: ignore[assignment]
    summary: dict[str, float | None] = {key: percentiles.get(key) for key in ("p50", "p90", "p99", "p99.9", "p99.99")}
    summary["max"] = distribution["max_ms"]  # type: ignore[assignment]
    return summary


def wrk2_accounting(
    parsed: dict[str, object], target_rate: int, connections: int, threads: int, duration_s: int
) -> dict[str, object]:
    """Scheduled requests, achieved rate and shortfall over wrk2's measured window.

    The counterpart of ``request_accounting`` for oha: the measured requests
    are the corrected histogram's count, over the window after calibration
    (``wrk2_window_s``). wrk2 paces each connection at ``rate / connections``,
    so the target holds whatever number of connections it opened.
    """
    start, end = wrk2_window_s(connections, threads, duration_s)
    window_s = end - start
    if window_s <= 0:
        raise BenchError(f"wrk2 measures nothing in {duration_s} s: its calibration takes {start} s")
    latency: dict[str, object] = parsed["latency"]  # type: ignore[assignment]
    measured: int = latency["count"]  # type: ignore[assignment]
    scheduled = round(target_rate * window_s)
    socket_errors: dict[str, int] = parsed["socket_errors"]  # type: ignore[assignment]
    return {
        "window_s": [start, end],
        "scheduled": scheduled,
        "measured": measured,
        "shortfall": scheduled - measured,
        "achieved_rate": measured / window_s,
        "requests_total": parsed["requests"],
        "socket_errors": sum(socket_errors.values()),
        "non_2xx_or_3xx": parsed["non_2xx_or_3xx"],
    }


# --------------------------------------------------------------------------
# Validity checks (PLAN.md §6)


def client_checks(
    target_rate: int, achieved_rate: float, client_cpu_percent: float | None, client_cpus: int
) -> dict[str, dict[str, object]]:
    """The client-headroom checks of PLAN.md §6, each with its verdict.

    ``client_cpu``: the client's average CPU over the window stays under 70%
    of its cpuset (210% of one CPU for three); unmeasured counts as failed,
    since the step then cannot show it had headroom. ``achieved_rate``: rows
    in the window per second reach 99% of the target.
    """
    # Rounded only to drop float noise: 1.98 must stay 1.98.
    cpu_limit = round(CLIENT_CPU_MAX_SHARE * 100 * client_cpus, 6)
    rate_min = round(ACHIEVED_RATE_MIN_SHARE * target_rate, 6)
    return {
        "client_cpu": {
            "value": client_cpu_percent,
            "limit": cpu_limit,
            "unit": "percent of one CPU, below",
            "passed": client_cpu_percent is not None and client_cpu_percent < cpu_limit,
        },
        "achieved_rate": {
            "value": achieved_rate,
            "limit": rate_min,
            "unit": "requests per second, at least",
            "passed": achieved_rate >= rate_min,
        },
    }


def correctness_check(requests: dict[str, object], expected_bytes: int) -> dict[str, object]:
    """PLAN.md §6, correctness: every oha row has status 200 and the endpoint's body size.

    Every row of the csv counts, the warm-up's included: a wrong answer is
    wrong whenever it comes. Failed requests have no row; the achieved-rate
    check (and in a smoke step the shortfall check) catches them.
    """
    rows: int = requests["rows"]  # type: ignore[assignment]
    status: dict[str, int] = requests["status_all"]  # type: ignore[assignment]
    sizes: dict[str, int] = requests["bytes_all"]  # type: ignore[assignment]
    wrong_status = rows - status.get("200", 0)
    wrong_size = rows - sizes.get(str(expected_bytes), 0)
    return {
        "value": {"rows": rows, "wrong_status": wrong_status, "wrong_size": wrong_size},
        "limit": {"status": 200, "bytes": expected_bytes},
        "unit": "rows with another status or body size, none allowed",
        "passed": wrong_status == 0 and wrong_size == 0,
    }


def wrk2_correctness_check(requests: dict[str, object]) -> dict[str, object]:
    """The correctness check wrk2 allows: no response with a status above 399.

    wrk2 counts nothing else (PLAN.md §7, milestone 4): neither 1xx and 3xx
    statuses nor body sizes.
    """
    non_2xx_or_3xx: int = requests["non_2xx_or_3xx"]  # type: ignore[assignment]
    return {
        "value": {"non_2xx_or_3xx": non_2xx_or_3xx},
        "limit": {"non_2xx_or_3xx": 0},
        "unit": "responses with a status above 399, none allowed (wrk2 checks no body size)",
        "passed": non_2xx_or_3xx == 0,
    }


def wrk2_percentiles_check(parsed: dict[str, object]) -> dict[str, object]:
    """Fails when a wrk2 latency distribution lacks a percentile step.json reports."""
    missing = [
        f"{key} {percentile}"
        for key in ("latency", "uncorrected_latency")
        if parsed.get(key) is not None
        for percentile in parsed[key]["missing_percentiles"]  # type: ignore[index]
    ]
    return {"value": missing, "limit": [], "unit": "percentiles missing from wrk2's output", "passed": not missing}


def shortfall_check(shortfall: int) -> dict[str, object]:
    """A smoke step's shortfall must be zero: every request scheduled came back as a row."""
    return {
        "value": shortfall,
        "limit": 0,
        "unit": "requests scheduled without a row, exactly",
        "passed": shortfall == 0,
    }


def measurement_blockers(governor_problems: Sequence[str], governor: dict[str, str], smoke: bool) -> list[str]:
    """Why a run's numbers are not measurements, or BenchError if a measurement run cannot start.

    A measurement needs the ``performance`` governor on every CPU (PLAN.md
    §3). The smoke test is a functional check that may run on any governor,
    so that it can be run without root; its results are never measurements.
    """
    if governor_problems and not smoke:
        raise BenchError("CPU governor must be 'performance' on every CPU:\n  " + "\n  ".join(governor_problems))
    reasons = []
    if smoke:
        reasons.append("smoke test: a functional check at a low rate, not a measurement")
    if governor_problems:
        on = "; ".join(f"{value} on {cpus}" for value, cpus in governor.items())
        reasons.append(f"CPU governor not {GOVERNOR_REQUIRED!r} everywhere: {on}")
    return reasons


def validity(checks: dict[str, dict[str, object]]) -> tuple[bool, list[str]]:
    """A step is valid when every check passed; else the failed checks' names."""
    failed = [name for name, check in checks.items() if not check["passed"]]
    return not failed, failed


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


def step_dir_name(index: int, proxy: str, path: str, connections: int, rate: int, client: str) -> str:
    """``003-baseline-1kib-c64-q20000-oha``: run order first, then the settings."""
    return f"{index:03d}-{proxy}-{path.strip('/') or 'root'}-c{connections}-q{rate}-{client}"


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


def oha_args(
    url: str, rate: int, connections: int, duration_s: int, worker_threads: int, keepalive: bool = True
) -> list[str]:
    """The oha invocation of PLAN.md §4 (without ``--connect-to`` for now).

    ``--worker-threads`` is the client's CPU count: oha's default is the
    host's physical core count (8 on the test bed), whatever the cpuset. In a
    closed loop, 8 threads on 3 CPUs cost about 20% of its throughput and most
    of its tail; under ``-q`` (open loop), 3 threads take about 30% off the
    median at 100k req/s, leave p99 unchanged within noise and use about 7%
    more CPU (bench/latency/CLIENT.md).
    """
    args = [
        "-z", f"{duration_s}s",
        "-w",
        "-c", str(connections),
        "-q", str(rate),
        "--latency-correction",
        "--worker-threads", str(worker_threads),
        "--no-tui",
        "--output-format", "csv",
    ]  # fmt: skip
    if not keepalive:
        args.append("--disable-keepalive")
    return args + [url]


def wrk2_args(url: str, rate: int, connections: int, duration_s: int, threads: int) -> list[str]:
    """The wrk2 invocation of the cross-check (PLAN.md §7, milestone 4).

    As many threads as the client has CPUs, like oha's ``--worker-threads``.
    ``--latency`` prints the corrected percentiles (from when each request
    should have been sent) and ``-U`` the uncorrected ones too (from the
    actual send). wrk2 measures only after its ~10 s calibration
    (``wrk2_window_s``), so the same ``-d`` as oha's ``-z`` gives the same
    measured window as oha's warm-up of 10 s. It opens ``connections /
    threads`` connections per thread (``wrk2_connections``: 63 for 64 on 3).
    """
    return [
        "-t", str(threads),
        "-c", str(connections),
        "-d", f"{duration_s}s",
        "-R", str(rate),
        "--latency",
        "-U",
        url,
    ]  # fmt: skip


@dataclasses.dataclass(frozen=True)
class Client:
    """A load generator: which tool, which ``images.lock`` image, which extra options."""

    name: str
    tool: str  # "oha" or "wrk2": how it is invoked and how its output is read
    image: str  # its images.lock name
    extra_args: tuple[str, ...] = ()


CLIENTS = {
    client.name: client
    for client in (
        # The published oha 1.17.0: the benchmark's client (PLAN.md §2).
        Client("oha", "oha", "oha"),
        # oha 1.17.0 with its result list reserved and pre-faulted before the
        # run (CLIENT.md), built locally.
        Client("oha-prealloc", "oha", "oha-prealloc", ("--prefault-results",)),
        # wrk2, built locally by wrk2/Dockerfile: the cross-check.
        Client("wrk2", "wrk2", "wrk2"),
    )
}
DEFAULT_CLIENT = "oha"


def client_args(client: Client, url: str, spec: StepSpec, threads: int) -> list[str]:
    """The arguments of one step's client, after its image in ``docker run``."""
    if client.tool == "oha":
        args = oha_args(url, spec.rate, spec.connections, spec.duration_s, threads, spec.keepalive)
    elif client.tool == "wrk2":
        if not spec.keepalive:
            # wrk2 would need a `-H "Connection: close"` header; not wired up.
            raise BenchError("run.py does not run wrk2 without keep-alive")
        args = wrk2_args(url, spec.rate, spec.connections, spec.duration_s, threads)
    else:
        raise BenchError(f"unknown client tool {client.tool!r}")
    # Both builders end with the URL; the extra options go before it.
    return args[:-1] + list(client.extra_args) + args[-1:]


def docker_run_command(
    image: str,
    cpus: Sequence[int],
    name: str,
    args: Sequence[str],
    nofile: int = NOFILE_REQUIRED,
    mounts: Sequence[tuple[Path, str]] = (),
) -> list[str]:
    """``docker run`` of a pinned image on host networking (PLAN.md §2).

    The csv comes out on the attached stdout; ``--log-driver none`` keeps
    dockerd from writing a second, JSON-wrapped copy of it to its own disk
    (about 70 MB per 70 s at 20,000 req/s). The file-descriptor limit is set
    explicitly: a container otherwise inherits dockerd's, which is a soft
    1024 when its systemd unit sets no LimitNOFILE, too few for S2's 16,384
    connections (the test bed's dockerd happens to allow 2^31). ``mounts``
    bind host files read-only at the given container paths (a proxy's
    config).
    """
    command = [
        "docker", "run", "--rm",
        "--name", name,
        "--log-driver", "none",
        "--network", "host",
        "--cpuset-cpus", format_cpu_list(cpus),
        "--ulimit", f"nofile={nofile}:{nofile}",
    ]  # fmt: skip
    for source, target in mounts:
        command += ["--mount", f"type=bind,source={source},target={target},readonly"]
    return command + [image, *args]


def sozu_command(binary: Path, config: Path, cpus: Sequence[int]) -> list[str]:
    """Sōzu's main process, pinned with ``taskset`` (it forks the worker).

    ``cpus`` are the OS CPUs: the worker inherits them, and is then moved
    alone to the proxy CPU (``SozuTarget``), so the main process never runs
    there.
    """
    return ["taskset", "-c", format_cpu_list(cpus), str(binary), "start", "--config", str(config)]


def haproxy_args() -> list[str]:
    """HAProxy in its container, as one process: no master (``-W``), in the foreground.

    The image's entrypoint adds ``-W -db`` when the command is ``haproxy``;
    a path as the first argument is run as is. Its config is the rendered
    template, mounted at ``HAPROXY_CONFIG_PATH``.
    """
    return ["/usr/local/sbin/haproxy", "-db", "-f", HAPROXY_CONFIG_PATH]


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
        self,
        argv: Sequence[str],
        purpose: str,
        cwd: Path | None = None,
        env: dict[str, str] | None = None,
        timeout: float = 600,
    ) -> str:
        """Stdout of a command that runs to its end (``timeout`` s at most); BenchError if it fails."""
        self.note(argv, cwd, purpose)
        try:
            done = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)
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
# Proxies (PLAN.md §3)


@dataclasses.dataclass(frozen=True)
class Proxy:
    """What a step's client is pointed at, and how it runs."""

    name: str
    kind: str  # "none" (the backend itself), "native" (a binary run with taskset) or "container"
    config: str | None = None  # its config template, in configs/
    image: str | None = None  # its images.lock name, for a container


PROXIES = {
    proxy.name: proxy
    for proxy in (
        # The client talks to the backend directly.
        Proxy("baseline", "none"),
        # A release build of this branch, run natively (PLAN.md §2).
        Proxy("sozu", "native", config="sozu.toml"),
        # The official image, pinned in images.lock.
        Proxy("haproxy", "container", config="haproxy.cfg", image="haproxy"),
    )
}
DEFAULT_PROXY = "baseline"


def render_config(text: str, values: dict[str, str], name: str) -> str:
    """A config template with its ``${name}`` placeholders filled (``string.Template``).

    Every placeholder must get a value and every value a placeholder, so a
    template and run.py cannot drift apart unnoticed; a literal ``$`` is
    written ``$$``.
    """
    template = string.Template(text)
    if not template.is_valid():
        raise BenchError(f"{name}: a '$' that is not a ${{placeholder}} (write $$ for a literal one)")
    placeholders = set(template.get_identifiers())
    missing = sorted(placeholders - values.keys())
    unused = sorted(values.keys() - placeholders)
    if missing:
        raise BenchError(f"{name}: no value for {', '.join(missing)}")
    if unused:
        raise BenchError(f"{name}: no placeholder for {', '.join(unused)}")
    return template.substitute(values)


def proxy_config_values(proxy: str, listen: str, backend: str, command_socket: str | None = None) -> dict[str, str]:
    """The values of a proxy's config template: addresses as ``IP:PORT``."""
    values = {"listen_address": listen, "backend_address": backend, "max_connections": str(PROXY_MAX_CONNECTIONS)}
    if proxy == "sozu":
        if command_socket is None:
            raise BenchError("Sōzu's config needs a command socket path")
        values.update(command_socket=command_socket, max_buffers=str(SOZU_MAX_BUFFERS))
    return values


def format_address(address: tuple[str, int]) -> str:
    return "%s:%d" % address


def free_port(host: str) -> int:
    """A port nothing listens on now; the proxy that gets it fails to start if that changes."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind((host, 0))
        return probe.getsockname()[1]


def http_get(address: tuple[str, int], path: str, timeout: float) -> tuple[int, int]:
    """Status and body size of one ``GET``, on a connection of its own."""
    connection = http.client.HTTPConnection(address[0], address[1], timeout=timeout)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.status, len(response.read())
    finally:
        connection.close()


def route_problems(address: tuple[str, int]) -> tuple[dict[str, list[int]], list[str]]:
    """GETs every backend endpoint at ``address``: what came back, and what was wrong."""
    routes: dict[str, list[int]] = {}
    problems = []
    for path, size in BACKEND_BODY_BYTES.items():
        try:
            status, length = http_get(address, path, ROUTE_CHECK_TIMEOUT_S)
        except (OSError, http.client.HTTPException) as err:
            problems.append(f"GET {path}: {err or type(err).__name__}")
            continue
        routes[path] = [status, length]
        if (status, length) != (200, size):
            problems.append(f"GET {path}: status {status} and {length} B, expected 200 and {size} B")
    return routes, problems


def wait_routable(
    address: tuple[str, int], check_alive: Callable[[], None], timeout: float | None = None
) -> dict[str, list[int]]:
    """Waits until every endpoint answers 200 with its size at ``address``.

    The proxy accepting connections is not enough: it must have its route to
    the backend too, before any timed step. ``check_alive`` raises if what is
    being waited for has died. ``timeout`` defaults to ``PROXY_READY_TIMEOUT_S``.
    """
    timeout = PROXY_READY_TIMEOUT_S if timeout is None else timeout
    deadline = time.monotonic() + timeout
    while True:
        check_alive()
        routes, problems = route_problems(address)
        if not problems:
            return routes
        if time.monotonic() >= deadline:
            raise BenchError(f"nothing routes at {format_address(address)} after {timeout} s: {'; '.join(problems)}")
        time.sleep(PROXY_POLL_S)


def proc_identity(pid: int) -> tuple[str, int, int] | None:
    """State, parent and process group of a process, or None if it is gone."""
    return read_parsed(PROC / str(pid) / "stat", parse_proc_pid_identity)  # type: ignore[return-value]


def is_running(identity: tuple[str, int, int] | None) -> bool:
    return identity is not None and identity[0] not in ("Z", "X")


def child_pids(parent: int) -> list[int]:
    """The live processes whose parent is ``parent``, from ``/proc``."""
    children = []
    with contextlib.suppress(OSError):
        for entry in PROC.iterdir():
            if entry.name.isdigit():
                identity = proc_identity(int(entry.name))
                if is_running(identity) and identity[1] == parent:  # type: ignore[index]
                    children.append(int(entry.name))
    return sorted(children)


def thread_ids(pid: int) -> list[int]:
    with contextlib.suppress(OSError):
        return sorted(int(task.name) for task in (PROC / str(pid) / "task").iterdir())
    return []


def pin_threads(pid: int, cpus: Sequence[int]) -> list[int]:
    """Moves every thread of ``pid`` to ``cpus``; returns the threads moved.

    A thread started meanwhile inherits its creator's affinity, possibly the
    old one, so the threads are listed again until no new one appears.
    """
    pinned: set[int] = set()
    for _ in range(10):
        tids = set(thread_ids(pid))
        if not tids:
            raise BenchError(f"process {pid} is gone; cannot pin it to {format_cpu_list(cpus)}")
        if tids <= pinned:
            return sorted(tids)
        for tid in sorted(tids - pinned):
            with contextlib.suppress(ProcessLookupError):  # a thread that has just exited
                os.sched_setaffinity(tid, cpus)
            pinned.add(tid)
    raise BenchError(f"process {pid} keeps starting threads; cannot pin them to {format_cpu_list(cpus)}")


def affinity(pid: int | None) -> str | None:
    """A process's CPU affinity as a list, for the record."""
    if pid is None:
        return None
    try:
        return format_cpu_list(sorted(os.sched_getaffinity(pid)))
    except OSError:
        return None


def log_tail(path: Path, limit: int = 2000) -> str:
    return path.read_text(errors="replace").strip()[-limit:] if path.exists() else ""


class Target:
    """What the client is pointed at for a block of steps: here, the backend (the baseline).

    The proxies below derive from it. A context manager like ``Backend``: on
    entry a proxy is started, and every target is waited for until a GET of
    each endpoint comes back through it with status 200 and the endpoint's
    size, so before any timed step; on exit, and on an error or an
    interrupt, what was started is stopped.
    """

    def __init__(
        self, proxy: Proxy, identity: dict[str, object], backend_address: tuple[str, int], instance: str | None
    ) -> None:
        self.proxy = proxy
        self.identity = identity
        self.backend_address = backend_address
        self.instance = instance  # a proxy's directory, relative to the run's; None for the baseline
        self.address: tuple[str, int] | None = None
        self.cpu_pid: int | None = None  # the process whose CPU is the proxy's
        self.info: dict[str, object] = {"proxy": proxy.name, "instance": instance}

    @property
    def base_url(self) -> str:
        assert self.address is not None
        return f"http://{format_address(self.address)}"

    def __enter__(self) -> Target:
        try:
            self.start()
            assert self.address is not None
            self.info["address"] = format_address(self.address)
            self.info["routes"] = wait_routable(self.address, self.check_alive)
            self.info["ready"] = isotime(utc_now())
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def start(self) -> None:
        self.address = self.backend_address

    def check_alive(self) -> None:
        """Raises BenchError if the proxy died; the backend has its own check."""

    def stop(self) -> None:
        pass

    def step_record(self) -> dict[str, object]:
        """The proxy's identity in step.json: what ran, with which config, where."""
        record: dict[str, object] = {
            "name": self.proxy.name,
            "kind": self.proxy.kind,
            "instance": self.instance,
            "address": self.info.get("address"),
            "cpus": self.info.get("cpus"),
            "pid": self.cpu_pid,
        }
        binary = self.identity.get("binary")
        if isinstance(binary, dict):
            record["binary"] = {k: binary.get(k) for k in ("path", "sha256", "version")}
        image = self.identity.get("image")
        if isinstance(image, dict):
            record["image"] = {k: image.get(k) for k in ("reference", "id")}
        config = self.info.get("config")
        if isinstance(config, dict):
            record["config"] = dict(config)
        return record


class ProxyTarget(Target):
    """A proxy between the client and the backend, on its own free loopback port."""

    def __init__(
        self,
        recorder: Recorder,
        proxy: Proxy,
        identity: dict[str, object],
        backend_address: tuple[str, int],
        run_dir: Path,
        instance: str,
        cpus: Sequence[int],
    ) -> None:
        super().__init__(proxy, identity, backend_address, instance)
        self.recorder = recorder
        self.dir = run_dir / instance
        self.cpus = tuple(cpus)
        self.proc: subprocess.Popen | None = None
        self.stopped = False
        assert proxy.config is not None
        self.log_path = self.dir / f"{proxy.name}.log"
        self.info.update(cpus=format_cpu_list(cpus), log=f"{instance}/{self.log_path.name}")

    def write_config(self, command_socket: str | None = None) -> Path:
        """Renders the proxy's template for this start, in its instance directory."""
        assert self.proxy.config is not None and self.address is not None
        values = proxy_config_values(
            self.proxy.name, format_address(self.address), format_address(self.backend_address), command_socket
        )
        text = render_config((CONFIGS_DIR / self.proxy.config).read_text(), values, self.proxy.config)
        path = self.dir / self.proxy.config
        path.write_text(text)
        path.chmod(0o644)  # HAProxy's container runs as its own user
        template: dict[str, object] = self.identity.get("config_template", {})  # type: ignore[assignment]
        self.info["config"] = {
            "path": f"{self.instance}/{path.name}",
            "sha256": sha256_file(path),
            "template": template.get("path"),
            "template_sha256": template.get("sha256"),
        }
        return path

    def spawn(self, command: list[str]) -> None:
        self.info["command"] = command
        with self.log_path.open("wb") as log, signals_deferred():
            self.proc = self.recorder.popen(
                command, f"{self.proxy.name} {self.instance}", stdin=subprocess.DEVNULL, stdout=log,
                stderr=subprocess.STDOUT,
            )  # fmt: skip

    def died(self, what: str) -> BenchError:
        return BenchError(f"{self.proxy.name} {what}: {log_tail(self.log_path)}")


class SozuTarget(ProxyTarget):
    """Sōzu: its main process on the OS CPUs, its one worker alone on the proxy CPU.

    The main process is started with ``taskset`` on ``os_cpus`` and forks
    the worker, which inherits them; the worker, every thread of it, is
    then moved to the proxy CPU before the first request. The main process
    only answers the command socket, so it stays off the measured CPU, where
    it would compete with the worker.
    """

    def __init__(
        self,
        recorder: Recorder,
        proxy: Proxy,
        identity: dict[str, object],
        backend_address: tuple[str, int],
        run_dir: Path,
        instance: str,
        cpus: Sequence[int],
        binary: Path,
        os_cpus: Sequence[int],
    ) -> None:
        super().__init__(recorder, proxy, identity, backend_address, run_dir, instance, cpus)
        self.binary = binary
        self.os_cpus = tuple(os_cpus)
        self.worker_pid: int | None = None
        self.socket_dir: Path | None = None

    def start(self) -> None:
        self.dir.mkdir(parents=True)
        self.socket_dir = Path(tempfile.mkdtemp(prefix="latency-sozu-"))
        socket_path = self.socket_dir / "sozu.sock"
        if len(os.fsencode(socket_path)) > UNIX_SOCKET_PATH_MAX:
            raise BenchError(f"{socket_path} is too long for a unix socket: set TMPDIR to a shorter directory")
        self.info["command_socket"] = str(socket_path)
        host = self.backend_address[0]
        self.address = (host, free_port(host))
        config = self.write_config(str(socket_path))
        self.spawn(sozu_command(self.binary, config, self.os_cpus))
        assert self.proc is not None
        self.info["main_pid"] = self.proc.pid
        self.worker_pid = self.wait_worker()
        self.info["worker_pid"] = self.cpu_pid = self.worker_pid
        self.info["worker_threads"] = pin_threads(self.worker_pid, self.cpus)
        self.info["affinity"] = {"main": affinity(self.proc.pid), "worker": affinity(self.worker_pid)}
        self.info["worker_nofile"] = read_parsed(PROC / str(self.worker_pid) / "limits", parse_nofile_limit)

    def wait_worker(self) -> int:
        assert self.proc is not None
        deadline = time.monotonic() + PROXY_READY_TIMEOUT_S
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise self.died(f"exited with status {self.proc.returncode}")
            children = child_pids(self.proc.pid)
            if len(children) > 1:
                raise BenchError(f"sozu started {len(children)} workers ({children}), configs/sozu.toml asks for one")
            if children:
                return children[0]
            time.sleep(PROXY_POLL_S)
        raise self.died(f"started no worker in {PROXY_READY_TIMEOUT_S} s")

    def check_alive(self) -> None:
        assert self.proc is not None
        if self.proc.poll() is not None:
            raise self.died(f"main process exited during the run (status {self.proc.returncode})")
        worker = proc_identity(self.worker_pid) if self.worker_pid is not None else None
        if not is_running(worker) or worker[1] != self.proc.pid:  # type: ignore[index]
            raise self.died(f"worker {self.worker_pid} is gone")

    def stop(self) -> None:
        if self.proc is not None and not self.stopped:
            self.stopped = True
            # The workers, the one not yet seen by wait_worker included (the
            # main process may have forked it just before a failure).
            workers = set(child_pids(self.proc.pid)) if self.proc.poll() is None else set()
            # SIGTERM: a soft stop, which ends once the worker's connections have.
            self.info["exit_status"] = stop_process(self.proc, PROXY_STOP_TIMEOUT_S)
            if self.worker_pid is not None:
                self.info["worker_stopped"] = wait_gone(self.worker_pid, self.proc.pid, PROXY_STOP_TIMEOUT_S)
            for pid in sorted(workers - {self.worker_pid}):
                wait_gone(pid, self.proc.pid, PROXY_STOP_TIMEOUT_S)
        if self.socket_dir is not None:
            shutil.rmtree(self.socket_dir, ignore_errors=True)
            self.socket_dir = None


def wait_gone(pid: int, pgid: int, timeout: float) -> bool:
    """Waits for a process of group ``pgid`` to exit; SIGKILLs it after ``timeout``.

    True when it exited by itself. The group is checked so that a reused pid
    is never signalled.
    """
    with signals_deferred():
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            identity = proc_identity(pid)
            if not is_running(identity) or identity[2] != pgid:  # type: ignore[index]
                return True
            time.sleep(PROXY_POLL_S)
        identity = proc_identity(pid)
        if is_running(identity) and identity[2] == pgid:  # type: ignore[index]
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
        return False


class ContainerTarget(ProxyTarget):
    """A proxy in its pinned image, ``docker run`` like the client, on the proxy CPU.

    The container's process is the proxy (HAProxy without its master), so
    its host pid is what is sampled. It is stopped with ``docker stop``
    (the image's stop signal: a soft stop for HAProxy), then removed like a
    client's container if it outlives that.
    """

    def __init__(
        self,
        recorder: Recorder,
        proxy: Proxy,
        identity: dict[str, object],
        backend_address: tuple[str, int],
        run_dir: Path,
        instance: str,
        cpus: Sequence[int],
        image: str,
        container: str,
    ) -> None:
        super().__init__(recorder, proxy, identity, backend_address, run_dir, instance, cpus)
        self.image = image
        self.container = container
        self.info["container"] = container

    def start(self) -> None:
        self.dir.mkdir(parents=True)
        host = self.backend_address[0]
        self.address = (host, free_port(host))
        config = self.write_config()
        self.spawn(
            docker_run_command(
                self.image, self.cpus, self.container, haproxy_args(), nofile=PROXY_NOFILE,
                mounts=[(config.resolve(), HAPROXY_CONFIG_PATH)],
            )
        )  # fmt: skip
        self.cpu_pid = self.wait_container()
        self.info["pid"] = self.cpu_pid
        self.info["affinity"] = affinity(self.cpu_pid)
        self.info["nofile"] = read_parsed(PROC / str(self.cpu_pid) / "limits", parse_nofile_limit)

    def wait_container(self) -> int:
        assert self.proc is not None
        deadline = time.monotonic() + PROXY_READY_TIMEOUT_S
        while time.monotonic() < deadline:
            pid = container_pid(self.container)
            if pid is not None:
                return pid
            if wait_exit(self.proc, PROXY_POLL_S):
                raise self.died(f"container exited with status {self.proc.returncode}")
        raise self.died(f"container not running after {PROXY_READY_TIMEOUT_S} s")

    def check_alive(self) -> None:
        assert self.proc is not None
        if self.proc.poll() is not None:
            raise self.died(f"container exited during the run (status {self.proc.returncode})")
        if self.cpu_pid is not None and container_pid(self.container) != self.cpu_pid:
            if wait_exit(self.proc, PROXY_STOP_TIMEOUT_S):  # the usual case: its process has just exited
                raise self.died(f"container exited during the run (status {self.proc.returncode})")
            raise self.died(f"container {self.container} no longer runs pid {self.cpu_pid}")

    def stop(self) -> None:
        if self.proc is None or self.stopped:
            return
        self.stopped = True
        with signals_deferred():
            if self.proc.poll() is None:
                with contextlib.suppress(OSError, subprocess.TimeoutExpired):
                    subprocess.run(
                        ["docker", "stop", "--time", str(int(PROXY_STOP_TIMEOUT_S)), self.container],
                        capture_output=True, timeout=PROXY_STOP_TIMEOUT_S + 30, check=False,
                    )  # fmt: skip
            self.info["exit_status"] = stop_container(self.container, self.proc)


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
    warmup_s: int = STEP_WARMUP_S
    client: str = DEFAULT_CLIENT
    repetition: int = 1
    # A smoke step (``--smoke``): a functional check whose shortfall must be
    # zero, never a measurement.
    smoke: bool = False


def rotated(items: Sequence[str], by: int) -> list[str]:
    """``items`` rotated left ``by`` places: ``rotated("abc", 1) == list("bca")``."""
    if not items:
        return []
    by %= len(items)
    return list(items[by:]) + list(items[:by])


def plan_steps(
    rates: Sequence[int],
    clients: Sequence[str],
    repetitions: int,
    proxies: Sequence[str],
    paths: Sequence[str],
    connections: int,
    duration_s: int,
    warmup_s: int,
    smoke: bool = False,
) -> list[StepSpec]:
    """Every step of a run, in the order it runs.

    One pass per repetition; in it, one block of steps per proxy (each
    block runs on a fresh start of its proxy), and in a block, every path,
    then every rate, then one step per client. The proxy and client orders
    are rotated by one place per repetition, so that none always runs first
    (heat, background noise; PLAN.md §4 shuffles the proxies), and a whole
    sweep runs before the next repetition starts.
    """
    for kind, names in (("client", clients), ("proxy", proxies)):
        if len(set(names)) != len(names):
            raise BenchError(f"a {kind} is listed twice: {' '.join(names)}")
    return [
        StepSpec(
            proxy, path, connections, rate, duration_s, warmup_s=warmup_s, client=client, repetition=rep, smoke=smoke
        )
        for rep in range(1, repetitions + 1)
        for proxy in rotated(proxies, rep - 1)
        for path in paths
        for rate in rates
        for client in rotated(clients, rep - 1)
    ]


def smoke_proxies(proxies: Sequence[str]) -> list[str]:
    """The smoke test's targets: the baseline first, then each proxy asked for, once."""
    return list(dict.fromkeys(["baseline", *proxies]))


def wait_exit(proc: subprocess.Popen, timeout: float) -> bool:
    """Waits up to ``timeout`` seconds; True once the process has exited."""
    if timeout <= 0:
        return proc.poll() is not None
    try:
        proc.wait(timeout)
    except subprocess.TimeoutExpired:
        return False
    return True


def container_pid(name: str) -> int | None:
    """The host pid of a running container's process, or None (not yet, or gone)."""
    try:
        done = subprocess.run(
            ["docker", "inspect", "--format", "{{.State.Pid}}", name],
            capture_output=True, text=True, timeout=10, check=False,
        )  # fmt: skip
    except (OSError, subprocess.TimeoutExpired):
        return None
    pid = done.stdout.strip()
    return int(pid) if done.returncode == 0 and pid.isdigit() and int(pid) > 0 else None


def read_parsed(path: Path, parse: Callable[[str], object]) -> object | None:
    """``parse`` of a procfs or cgroupfs file; None if it is gone or unexpected.

    Sampling must not abort a step: a value it cannot read is recorded as
    missing, and the check that needs it then fails.
    """
    text = read_text(path)
    if text is None:
        return None
    try:
        return parse(text)
    except BenchError:
        return None


def sample_step(
    proc: subprocess.Popen,
    container: str,
    backend_pid: int | None,
    warmup_s: int,
    duration_s: int,
    deadline: float,
    proxy_pid: int | None = None,
) -> dict[str, object]:
    """Samples the client container's, the backend's and the proxy's CPU once a second.

    The grid starts when the container's process is first seen, which is
    within about a tenth of a second of oha's own start, and runs to the end
    of the CPU window (``cpu_window``). The client is read from its cgroup's
    ``cpu.stat`` (every thread of the container), the backend and the proxy
    (Sōzu's worker, HAProxy's process) from ``/proc/<pid>/stat``, the
    proxy's resident memory from ``/proc/<pid>/status``, and every CPU's
    busy time from ``/proc/stat`` at the two ends of the window, which shows
    how much else ran on the measured CPUs. None of it needs root. Returns
    early if the process exits.
    """
    record: dict[str, object] = {"client_pid": None, "client_cgroup": None, "client_nofile": None}
    samples: list[dict[str, float | None]] = []
    record["samples"] = samples
    pid = None
    give_up = min(deadline, time.monotonic() + CONTAINER_START_TIMEOUT_S)
    while time.monotonic() < give_up:
        pid = container_pid(container)
        if pid is not None or wait_exit(proc, CONTAINER_START_POLL_S):
            break
    if pid is None:
        record["error"] = "the client container was never seen running"
        return record
    t0 = time.monotonic()
    record["client_pid"] = pid
    cgroup = read_parsed(PROC / str(pid) / "cgroup", parse_proc_cgroup)
    cgroup_dir = CGROUP_ROOT / str(cgroup).lstrip("/") if cgroup is not None else None
    record["client_cgroup"] = str(cgroup_dir) if cgroup_dir else None
    record["client_nofile"] = read_parsed(PROC / str(pid) / "limits", parse_nofile_limit)
    clock_ticks = os.sysconf("SC_CLK_TCK")
    window = cpu_window(warmup_s, duration_s)
    host: list[object] = []
    for k in range(0, window[1] + 1, SAMPLE_INTERVAL_S):
        if t0 + k > deadline or wait_exit(proc, t0 + k - time.monotonic()):
            break
        sample: dict[str, float | None] = {"k": k, "t": round(time.monotonic() - t0, 4)}
        stat = read_parsed(cgroup_dir / "cpu.stat", parse_cgroup_cpu_stat) if cgroup_dir else None
        for key in ("usage_usec", "user_usec", "system_usec"):
            sample[f"client_{key}"] = stat[key] if isinstance(stat, dict) else None
        for name, sampled_pid in (("backend", backend_pid), ("proxy", proxy_pid)):
            sample[f"{name}_usec"] = (
                read_parsed(PROC / str(sampled_pid) / "stat", lambda text: parse_proc_pid_stat(text, clock_ticks))
                if sampled_pid is not None
                else None
            )  # type: ignore[assignment]
        sample["proxy_rss_kib"] = (
            read_parsed(PROC / str(proxy_pid) / "status", parse_vm_rss_kib) if proxy_pid is not None else None
        )  # type: ignore[assignment]
        if k in window:
            host.append(read_parsed(PROC / "stat", parse_proc_stat_cpus))
        samples.append(sample)
    if len(host) == 2 and all(isinstance(h, dict) for h in host):
        record["host_cpu_busy_percent"] = host_cpu_busy(host[0], host[1])  # type: ignore[arg-type]
    else:
        record["host_cpu_busy_percent"] = None
    return record


def cpu_summary(record: dict[str, object], warmup_s: int, duration_s: int) -> dict[str, object]:
    """The window averages of ``sample_step``'s samples, in percent of one CPU."""
    start, end = cpu_window(warmup_s, duration_s)
    samples: list[dict[str, float]] = record["samples"]  # type: ignore[assignment]
    return {
        "window_s": [start, end],
        "client_percent": window_cpu_percent(samples, "client_usage_usec", start, end),
        "client_user_percent": window_cpu_percent(samples, "client_user_usec", start, end),
        "client_system_percent": window_cpu_percent(samples, "client_system_usec", start, end),
        "backend_percent": window_cpu_percent(samples, "backend_usec", start, end),
        "proxy_percent": window_cpu_percent(samples, "proxy_usec", start, end),
        "proxy_rss_max_kib": window_max(samples, "proxy_rss_kib", start, end),
        "host_cpu_busy_percent": record.get("host_cpu_busy_percent"),
    }


def window_max(samples: Sequence[dict[str, float]], key: str, start_s: float, end_s: float) -> float | None:
    """The largest value of ``key`` among the samples in ``[start_s, end_s]``; None if there is none."""
    values = [s[key] for s in samples if start_s <= s["k"] <= end_s and s.get(key) is not None]
    return max(values) if values else None


def gzip_and_summarize(raw: Path, warmup_s: int, duration_s: int) -> tuple[Path, CsvSummary]:
    """Gzips oha's csv in one pass that also counts its rows; drops the raw file.

    The raw csv stays when it cannot be read as oha's, so it can be looked at.
    """
    packed = raw.with_name(raw.name + ".gz")
    tmp = packed.with_name(packed.name + ".tmp")
    try:
        with raw.open("rb") as src, gzip.open(tmp, "wb", compresslevel=CSV_GZIP_LEVEL) as dst:

            def chunks() -> Iterator[bytes]:
                for chunk in iter(lambda: src.read(1 << 20), b""):
                    dst.write(chunk)
                    yield chunk

            summary = summarize_csv(chunks(), warmup_s, duration_s)
        tmp.replace(packed)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    raw.unlink()
    return packed, summary


def loadavg() -> list[str] | None:
    text = read_text(PROC / "loadavg")
    return text.split()[:3] if text else None


def run_step(
    recorder: Recorder,
    run_dir: Path,
    name: str,
    index: int,
    spec: StepSpec,
    base_url: str,
    image: str,
    client_cpus: Sequence[int],
    backend_pid: int | None = None,
    proxy_pid: int | None = None,
    proxy: dict[str, object] | None = None,
) -> dict[str, object]:
    """Runs one client step; its output, stderr and step.json go to ``steps/<name>``.

    ``image`` is what ``docker run`` is given for ``spec.client``: a digest
    reference or a local image id (``LockedImage.run_reference``).
    ``base_url`` is the target's (the backend, or the proxy in front of it),
    ``proxy`` the proxy's identity for step.json (``Target.step_record``).
    While the client runs, its CPU, the backend's and the proxy's are sampled
    (``sample_step``); once it is done, its output is read: oha's csv is
    gzipped and counted, wrk2's percentiles are parsed into step.json. Then
    the client-headroom and correctness checks of PLAN.md §6 (and in a smoke
    step, a zero shortfall) decide whether the step is valid. A failed check
    marks the step invalid in step.json and returns normally: it never
    aborts the run.
    """
    client = CLIENTS[spec.client]
    tool = client.tool
    step_dir = run_dir / "steps" / name
    step_dir.mkdir(parents=True)
    url = base_url + spec.path
    threads = len(client_cpus)
    args = client_args(client, url, spec, threads)
    # Named after the run, so a container left behind by a killed runner can
    # be traced back to it.
    container = f"latency-{client.name}-{run_dir.name}-{index:03d}"
    command = docker_run_command(image, client_cpus, container, args)
    # oha writes its csv to stdout, gzipped afterwards; wrk2 a short report.
    output_key, output_name = ("csv", "oha.csv") if tool == "oha" else ("output", f"{tool}.out")
    stderr_path = step_dir / f"{tool}.stderr"
    meta: dict[str, object] = {
        "index": index,
        "mode": "smoke" if spec.smoke else "measurement",
        "usable_for_measurement": not spec.smoke,
        "proxy": spec.proxy,
        "proxy_identity": proxy,
        "client_name": client.name,
        "client_tool": tool,
        "image": image,
        "repetition": spec.repetition,
        "target_rate": spec.rate,
        "connections": spec.connections,
        "path": spec.path,
        "url": url,
        "keepalive": spec.keepalive,
        "duration_s": spec.duration_s,
        "warmup_s": spec.warmup_s,
        "client_cpus": format_cpu_list(client_cpus),
        "client_args": args,
        "command": command,
        "container": container,
        output_key: output_name,
        "stderr": stderr_path.name,
        "status": "running",
        "started": isotime(utc_now()),
        "loadavg_start": loadavg(),
    }
    write_json(step_dir / "step.json", meta)
    print(f"step {name}: {shlex.join(command)}", flush=True)
    proc = None
    raw_output = step_dir / output_name
    try:
        with (
            raw_output.open("wb") as out,
            stderr_path.open("wb") as err,
            signals_deferred(),
        ):
            proc = recorder.popen(
                command, f"{client.name} step {name}", stdin=subprocess.DEVNULL, stdout=out, stderr=err
            )
        deadline = time.monotonic() + spec.duration_s + STEP_GRACE_S
        sampled = sample_step(
            proc, container, backend_pid, spec.warmup_s, spec.duration_s, deadline, proxy_pid=proxy_pid
        )
        meta["loadavg_end"] = loadavg()
        if not wait_exit(proc, deadline - time.monotonic()):
            raise BenchError(f"{client.name} still running {STEP_GRACE_S} s after its {spec.duration_s} s")
        meta["exit_code"] = exit_code = proc.returncode
        if exit_code != 0:
            stderr = stderr_path.read_text(errors="replace").strip()
            raise BenchError(f"{client.name} exited with status {exit_code}: {stderr}")
        if tool == "oha":
            meta["csv_raw_bytes"] = raw_output.stat().st_size
            packed, summary = gzip_and_summarize(raw_output, spec.warmup_s, spec.duration_s)
            meta["csv"] = packed.name
            requests = request_accounting(summary, spec.rate, spec.warmup_s, spec.duration_s)
            correctness = correctness_check(requests, BACKEND_BODY_BYTES[spec.path])
        else:
            parsed = parse_wrk2_output(raw_output.read_text(errors="replace"))
            requests = wrk2_accounting(parsed, spec.rate, spec.connections, threads, spec.duration_s)
            meta["wrk2"] = {
                "latency_ms": latency_summary(parsed["latency"]),  # type: ignore[arg-type]
                "uncorrected_latency_ms": latency_summary(parsed["uncorrected_latency"]),  # type: ignore[arg-type]
                "connections_opened": wrk2_connections(spec.connections, threads),
                **parsed,
            }
            correctness = wrk2_correctness_check(requests)
        cpu = cpu_summary(sampled, spec.warmup_s, spec.duration_s)
        checks = client_checks(
            spec.rate,
            requests["achieved_rate"],  # type: ignore[arg-type]
            cpu["client_percent"],  # type: ignore[arg-type]
            len(client_cpus),
        )
        checks["correctness"] = correctness
        if tool == "wrk2":
            checks["wrk2_percentiles"] = wrk2_percentiles_check(parsed)
        if spec.smoke:
            checks["shortfall"] = shortfall_check(requests["shortfall"])  # type: ignore[arg-type]
        valid, failed = validity(checks)
        meta.update(
            client={k: v for k, v in sampled.items() if k not in ("samples", "host_cpu_busy_percent")},
            requests=requests,
            cpu=cpu,
            checks=checks,
            valid=valid,
            invalid_reasons=failed,
            cpu_samples=sampled["samples"],
        )
        meta["status"] = "completed"
        verdict = "valid"
        if not valid:
            verdict = "INVALID: " + ", ".join(
                f"{check} {checks[check]['value']} vs limit {checks[check]['limit']}" for check in failed
            )
        print(
            f"step {name}: achieved {requests['achieved_rate']:.1f} req/s of {spec.rate},"
            f" client CPU {cpu['client_percent']}%, backend CPU {cpu['backend_percent']}%,"
            f" proxy CPU {cpu['proxy_percent']}%: {verdict}",
            flush=True,
        )
    except BaseException as err:
        meta["status"] = "interrupted" if isinstance(err, (KeyboardInterrupt, Interrupted)) else "failed"
        meta["error"] = str(err) or type(err).__name__
        stop_container(container, proc)
        raise
    finally:
        meta["finished"] = isotime(utc_now())
        output = step_dir / str(meta[output_key])
        meta[f"{output_key}_bytes"] = output.stat().st_size if output.exists() else 0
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


# A release build of Sōzu from scratch takes about 6 minutes on the test bed.
BUILD_TIMEOUT_S = 3600


def sozu_binary(recorder: Recorder, given: Path | None, git: dict[str, object]) -> tuple[Path, dict[str, object]]:
    """Sōzu's release binary: the given one, or a build of this branch (PLAN.md §2).

    The build is ``cargo build -p sozu --release --locked`` at the
    repository root, with the default features and the toolchain of
    ``rust-toolchain``, so it is the working tree at ``git``'s SHA (plus its
    uncommitted changes, if dirty). The binary's ``--version`` names the
    commit it was built from either way.
    """
    info: dict[str, object] = {}
    if given is None:
        build = ["cargo", "build", "-p", "sozu", "--release", "--locked"]
        print(f"building Sōzu: {shlex.join(build)}", flush=True)
        recorder.output(build, "build sozu", REPO_ROOT, timeout=BUILD_TIMEOUT_S)
        info.update(
            build=build,
            rustc=recorder.output(["rustc", "--version"], "rustc version", REPO_ROOT).strip(),
            git_sha=git["sha"],
            git_dirty=git["dirty"],
        )
        binary = SOZU_BIN
    else:
        binary = given.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise BenchError(f"Sōzu binary {binary} is missing or not executable")
    version = recorder.output([str(binary), "--version"], "sozu version").strip().splitlines()
    info.update(
        path=str(binary),
        sha256=sha256_file(binary),
        version=version[0] if version else None,
        features=version[1] if len(version) > 1 else None,
        built_here=given is None,
    )
    return binary, info


def proxy_identities(
    recorder: Recorder, names: Sequence[str], images: dict[str, LockedImage], sozu_bin: Path | None,
    git: dict[str, object],
) -> tuple[dict[str, dict[str, object]], Path | None]:
    """run.json's record of each proxy, and Sōzu's binary if it runs.

    Before any timed step: the image is pulled or checked, Sōzu is built,
    and each config template is rendered once with placeholder values, so
    that a broken template stops the run before the baseline's steps.
    """
    identities: dict[str, dict[str, object]] = {}
    sozu_path = None
    for name in names:
        proxy = PROXIES[name]
        identity: dict[str, object] = {"kind": proxy.kind}
        if proxy.config is not None:
            template = CONFIGS_DIR / proxy.config
            render_config(template.read_text(), proxy_config_values(name, "127.0.0.1:1", "127.0.0.1:2", "/s"),
                          proxy.config)  # fmt: skip
            identity["config_template"] = {"path": str(template.relative_to(HERE)), "sha256": sha256_file(template)}
        if proxy.image is not None:
            if proxy.image not in images:
                raise BenchError(f"images.lock has no {proxy.image} image")
            identity["image"] = resolve_image(recorder, images[proxy.image])
        if name == "sozu":
            sozu_path, identity["binary"] = sozu_binary(recorder, sozu_bin, git)
        identities[name] = identity
    return identities, sozu_path


def inspect_image(recorder: Recorder, ref: str) -> dict[str, object]:
    """``docker image inspect`` of one image; BenchError if it is not present."""
    out = recorder.output(["docker", "image", "inspect", "--format", "{{json .}}", ref], "inspect image")
    return json.loads(out)


def docker_image(recorder: Recorder, ref: str) -> dict[str, object]:
    """Pulls a registry image if needed (before any timed step) and records it."""
    try:
        data = inspect_image(recorder, ref)
    except BenchError:
        recorder.output(["docker", "pull", ref], "pull image")
        data = inspect_image(recorder, ref)
    return {"reference": ref, "id": data.get("Id"), "repo_digests": data.get("RepoDigests")}


def local_image(recorder: Recorder, locked: LockedImage) -> dict[str, object]:
    """Checks a locally built image against its ``images.lock`` id and records it.

    It cannot be pulled, so a missing one stops the run with how to build
    it. Steps run it by id, so a tag that has moved since cannot change what
    runs, but it means the lock and the machine disagree about what the tag
    is: that stops the run too, before any timed step.
    """
    assert locked.image_id is not None
    how = ", ".join(f"{k}={v}" for k, v in locked.build.items())
    try:
        data = inspect_image(recorder, locked.image_id)
    except BenchError:
        raise BenchError(
            f"image {locked.name} ({locked.reference}, {locked.image_id}) is not present:"
            f" build it as images.lock says ({how}) and retry"
        ) from None
    if data.get("Id") != locked.image_id:
        raise BenchError(f"image {locked.name}: docker reports id {data.get('Id')}, images.lock pins {locked.image_id}")
    try:
        tag_id = inspect_image(recorder, locked.reference).get("Id")
    except BenchError:
        tag_id = None  # the tag is gone; the pinned image itself is there
    if tag_id is not None and tag_id != locked.image_id:
        raise BenchError(
            f"image {locked.name}: {locked.reference} is now {tag_id}, images.lock pins {locked.image_id};"
            " rebuild it or update images.lock"
        )
    config = data.get("Config") or {}
    return {
        "reference": locked.reference,
        "id": data.get("Id"),
        "tag_id": tag_id,
        "created": data.get("Created"),
        "labels": config.get("Labels") if isinstance(config, dict) else None,
        "build": dict(locked.build),
    }


def resolve_image(recorder: Recorder, locked: LockedImage) -> dict[str, object]:
    """The image record of run.json, with the reference steps run (``run``)."""
    record = local_image(recorder, locked) if locked.image_id else docker_image(recorder, locked.reference)
    return {"lock_name": locked.name, "local": locked.image_id is not None, "run": locked.run_reference, **record}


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
        description="Latency benchmark runner (PLAN.md). Milestones 2-5: steps against the backend (baseline),"
                    " Sōzu or HAProxy, with the client and correctness checks, and the smoke test.",
    )  # fmt: skip
    parser.add_argument("--proxy", choices=tuple(PROXIES), nargs="+", default=[DEFAULT_PROXY],
                        help=f"what the client targets, default {DEFAULT_PROXY} (the backend directly); several run"
                             " one block of steps each, on a fresh start of the proxy, in the order given, rotated"
                             " by one per repetition")
    parser.add_argument("--smoke", action="store_true",
                        help=f"the smoke test: for the baseline and each --proxy, one {SMOKE_DURATION_S} s step per"
                             f" endpoint at {SMOKE_RATE} req/s, every response checked for status 200 and its size"
                             " and the shortfall for zero. A functional check, allowed on any CPU governor, never a"
                             " measurement; exits with 1 if a step fails")
    parser.add_argument("--client", choices=tuple(CLIENTS), nargs="+", default=[DEFAULT_CLIENT],
                        help=f"load generator(s), default {DEFAULT_CLIENT}; several run one step each at every"
                             " rate, in the order given, rotated by one per repetition")
    parser.add_argument("--repetitions", type=positive, default=1,
                        help="passes over all the proxies and rates, default 1")
    parser.add_argument("--rate", type=positive, nargs="+",
                        help="target requests per second (oha -q, wrk2 -R); several values run one step"
                             f" each, in order. Required, except with --smoke ({SMOKE_RATE} there)")
    parser.add_argument("--connections", type=positive, default=64, help="connections (oha -c), default 64")
    parser.add_argument("--path", choices=BACKEND_PATHS,
                        help=f"backend endpoint, default {DEFAULT_PATH}; --smoke runs every one")
    parser.add_argument("--duration", type=positive,
                        help=f"step length in seconds, default {STEP_DURATION_S} (PLAN.md §4), {SMOKE_DURATION_S}"
                             " with --smoke")
    parser.add_argument("--warmup", type=int,
                        help=f"seconds at the start of a step that are not measured, default {STEP_WARMUP_S},"
                             f" {SMOKE_WARMUP_S} with --smoke")
    parser.add_argument("--backend-bin", type=Path, help="use this backend binary instead of building it")
    parser.add_argument("--sozu-bin", type=Path,
                        help="use this Sōzu binary instead of building this branch"
                             " (cargo build -p sozu --release --locked)")
    parser.add_argument("--results-dir", type=Path, default=RESULTS_DIR, help="default: results/ here")
    parser.add_argument("--dry-run", action="store_true",
                        help="check the test bed and print the CPU allocation, then exit")
    args = parser.parse_args(argv)
    if args.rate is None:
        if not args.smoke:
            parser.error("--rate is required, except with --smoke")
        args.rate = [SMOKE_RATE]
    if args.duration is None:
        args.duration = SMOKE_DURATION_S if args.smoke else STEP_DURATION_S
    if args.warmup is None:
        args.warmup = SMOKE_WARMUP_S if args.smoke else STEP_WARMUP_S
    if args.smoke:
        if args.path is not None:
            parser.error("--smoke runs every endpoint: --path does not apply")
        if any(CLIENTS[name].tool != "oha" for name in args.client):
            parser.error("--smoke checks the status and size of every response, which only oha's csv has:"
                         " use oha or oha-prealloc")
    elif args.path is None:
        args.path = DEFAULT_PATH
    if not 0 <= args.warmup < args.duration:
        parser.error(f"--warmup must be at least 0 and below --duration ({args.duration} s)")
    if any(CLIENTS[name].tool == "wrk2" for name in args.client):
        # One wrk2 thread per client CPU (PLAN.md §3), at least one connection each.
        if args.connections < CLIENT_CORES:
            parser.error(f"wrk2 needs at least one connection per thread ({CLIENT_CORES})")
        calibration_s, _ = wrk2_window_s(args.connections, CLIENT_CORES, args.duration)
        if args.duration <= calibration_s:
            parser.error(f"wrk2 measures nothing before {calibration_s} s: --duration must be longer")
        # wrk2 ignores --warmup: its window always starts at calibration_s.
        # The warm-up, which is oha's window and every client's CPU window,
        # must start within the same second, or the clients and the CPU
        # window cover different seconds.
        if args.warmup != int(calibration_s):
            parser.error(f"wrk2 measures from {calibration_s} s on, whatever --warmup says: with wrk2,"
                         f" --warmup must be {int(calibration_s)}")
    return args


def on_signal(signum: int, _frame: object) -> None:
    raise Interrupted(signal.Signals(signum).name)


def make_target(
    recorder: Recorder,
    proxy_name: str,
    identity: dict[str, object],
    backend_address: tuple[str, int],
    run_dir: Path,
    repetition: int,
    allocation: Allocation,
    sozu_path: Path | None,
) -> Target:
    """The target of one block of steps; a proxy gets a fresh start in ``proxies/r<rep>-<name>/``."""
    proxy = PROXIES[proxy_name]
    if proxy.kind == "none":
        return Target(proxy, identity, backend_address, None)
    instance = f"proxies/r{repetition}-{proxy_name}"
    args = (recorder, proxy, identity, backend_address, run_dir, instance, allocation.proxy)
    if proxy.kind == "native":
        assert proxy.name == "sozu" and sozu_path is not None
        return SozuTarget(*args, binary=sozu_path, os_cpus=allocation.os)
    image: dict[str, object] = identity["image"]  # type: ignore[assignment]
    container = f"latency-{proxy_name}-{run_dir.name}-r{repetition}"
    return ContainerTarget(*args, image=str(image["run"]), container=container)


def smoke_verdict(steps: Sequence[tuple[str, dict[str, object]]]) -> dict[str, object]:
    """The smoke test passes when it ran steps and every one of them is valid."""
    failed = {name: meta["invalid_reasons"] for name, meta in steps if not meta.get("valid")}
    return {"passed": bool(steps) and not failed, "steps": len(steps), "failed": failed}


def main(argv: Sequence[str]) -> int:
    args = parse_args(argv)
    proxies = smoke_proxies(args.proxy) if args.smoke else list(args.proxy)
    paths = BACKEND_PATHS if args.smoke else (args.path,)
    specs = plan_steps(
        args.rate, args.client, args.repetitions, proxies, paths, args.connections, args.duration, args.warmup,
        smoke=args.smoke,
    )  # fmt: skip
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
    not_usable = measurement_blockers(problems, governor, args.smoke)
    if problems:
        print(f"warning: {not_usable[-1]}; allowed for the smoke test only")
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
    docker_server = recorder.output(
        ["docker", "version", "--format", "{{.Server.Version}}"], "docker version"
    )
    # Every image is pulled or checked against its pin, and Sōzu built,
    # before the first timed step.
    clients: dict[str, dict[str, object]] = {}
    for name in args.client:
        client = CLIENTS[name]
        if client.image not in images:
            raise BenchError(f"images.lock has no {client.image} image")
        clients[name] = {
            "tool": client.tool,
            "extra_args": list(client.extra_args),
            "image": resolve_image(recorder, images[client.image]),
        }
    proxy_records, sozu_path = proxy_identities(recorder, proxies, images, args.sozu_bin, git)
    binary, backend_info = backend_binary(recorder, args.backend_bin)

    started = utc_now()
    run_dir = create_run_dir(args.results_dir, make_run_id(started, str(git["sha"]), bool(git["dirty"])))
    (run_dir / "lscpu-e.txt").write_text(lscpu)
    run: dict[str, object] = {
        "run_id": run_dir.name,
        "status": "running",
        "mode": "smoke" if args.smoke else "measurement",
        "usable_for_measurement": not not_usable,
        "not_usable_reasons": not_usable,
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
        "clients": clients,
        "proxies": proxy_records,
        "proxy_instances": [],
        "repetitions": args.repetitions,
        "steps": [],
        "commands": recorder.commands,
    }
    write_json(run_dir / "run.json", run)
    print(f"results: {run_dir}", flush=True)

    steps: list[str] = run["steps"]  # type: ignore[assignment]
    instances: list[dict[str, object]] = run["proxy_instances"]  # type: ignore[assignment]
    done: list[tuple[str, dict[str, object]]] = []
    backend = Backend(recorder, binary, allocation.backend, run_dir / "backend.log")
    try:
        with backend:
            assert backend.address is not None and backend.proc is not None
            backend_info["address"] = format_address(backend.address)
            index = 0
            for (repetition, proxy_name), block in itertools.groupby(specs, key=lambda s: (s.repetition, s.proxy)):
                target = make_target(
                    recorder, proxy_name, proxy_records[proxy_name], backend.address, run_dir, repetition,
                    allocation, sozu_path,
                )  # fmt: skip
                instances.append(target.info)
                with target:
                    print(f"{proxy_name}: routing at {target.base_url}", flush=True)
                    write_json(run_dir / "run.json", run)
                    for spec in block:
                        index += 1
                        name = step_dir_name(index, spec.proxy, spec.path, spec.connections, spec.rate, spec.client)
                        steps.append(f"steps/{name}")
                        image: dict[str, object] = clients[spec.client]["image"]  # type: ignore[assignment]
                        meta = run_step(
                            recorder, run_dir, name, index, spec, target.base_url, str(image["run"]),
                            allocation.client, backend_pid=backend.proc.pid, proxy_pid=target.cpu_pid,
                            proxy=target.step_record(),
                        )  # fmt: skip
                        done.append((name, meta))
                        backend.check_alive()
                        target.check_alive()
                        write_json(run_dir / "run.json", run)
        run["status"] = "completed"
        if args.smoke:
            run["smoke"] = smoke_verdict(done)
    except BaseException as err:
        run["status"] = "interrupted" if isinstance(err, (KeyboardInterrupt, Interrupted)) else "failed"
        run["error"] = str(err) or type(err).__name__
        raise
    finally:
        backend_info["exit_status"] = backend.exit_status
        run["finished"] = isotime(utc_now())
        write_json(run_dir / "run.json", run)
        print(f"run {run['status']}: {run_dir}", flush=True)
    if args.smoke:
        verdict: dict[str, object] = run["smoke"]  # type: ignore[assignment]
        failed: dict[str, list[str]] = verdict["failed"]  # type: ignore[assignment]
        print(f"smoke test {'PASSED' if verdict['passed'] else 'FAILED'}: {verdict['steps']} steps,"
              f" {len(failed)} failed (not a measurement)")  # fmt: skip
        for name, reasons in failed.items():
            print(f"  {name}: {', '.join(reasons)}")
        return 0 if verdict["passed"] else 1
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
