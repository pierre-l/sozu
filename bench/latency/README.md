# Latency benchmark

An open-loop latency benchmark comparing Sōzu with HAProxy, nginx and Traefik over HTTP,
against a direct-to-backend baseline. It is meant to answer the comparison asked for in
[sozu-proxy/sozu#34](https://github.com/sozu-proxy/sozu/issues/34).

- **Plan:** [`PLAN.md`](PLAN.md): goals, method, scenarios, validity checks and milestones.
- **Status:** milestones 1 (the backend server, [`backend/`](backend/README.md)),
  2 (the `run.py` skeleton, baseline only), 3 (oha's behaviour, its ceiling and
  the client-headroom checks), 4 (the client cross-check, with wrk2 and a
  patched oha, [`CLIENT.md`](CLIENT.md#sweep-results-2026-11-17)), 5 (Sōzu
  and HAProxy over HTTP: their configs in [`configs/`](configs/), HAProxy's
  image in [`images.lock`](images.lock), the correctness check and the smoke
  test, [below](#proxies-and-the-smoke-test)), 6 (nginx and Traefik over
  HTTP, the same way) and 7 (`analyze.py`, [below](#analysing-a-run)) are
  done.
  Stock oha stays the client. On the isolated reference host prepared by
  `setup-host.sh` (PLAN.md §3), the baseline is clean up to 200,000 req/s
  (p99 under 1 ms, nothing over 10 ms): the stalls seen on the desktop machine
  were host noise.
  Milestone 8's measurements are done (S1 for all four proxies and the
  baseline, on a rented EPYC 7313P rather than the 7700X):
  [`findings/2026-11-19-s1-epyc/`](findings/2026-11-19-s1-epyc/README.md).
  Next: the method review those findings raise, before S2–S4. No published
  results yet.

## Benchmark host

[`setup-host.sh`](setup-host.sh) prepares a dedicated Debian or Ubuntu machine
with at least 7 physical cores: it installs Docker, the build tools and Rust,
and keeps everything but the benchmark off the CPUs `run.py` uses for the
proxy, backend and client: cores 1 to 6 by default, 1 to N with
`--bench-cores N` (for a larger split, [below](#several-sōzu-workers)), by
the same in-order rule as `run.py`'s split.

```bash
sudo ./setup-host.sh --dry-run   # what it would do
sudo ./setup-host.sh             # then reboot, for the kernel parameters
./setup-host.sh --check          # the host's state, no root needed
bench-run python3 -I run.py ...  # run.py, its backend and its containers in bench.slice
```

Running it again with another `--bench-cores` rewrites its settings and its
GRUB drop-in (the kernel parameters replace the previous ones, they are not
added to them); reboot afterwards. `run.py` reads `rcu_nocbs=` back from the
kernel command line and refuses a measurement whose proxy, backend or client
CPUs are outside the isolated ones (the smoke test only warns); on a host
`setup-host.sh` did not set up, it warns that the split is not checked.

It isolates with cgroup cpusets, not `isolcpus`, whose CPUs get no load
balancing: systemd confines `init.scope`, `system.slice` and `user.slice` to
the OS CPUs, the benchmark runs in `bench.slice` (Docker's `cgroup-parent`, and
the `bench-run` wrapper), `irqaffinity=` and `rcu_nocbs=` keep interrupts and
RCU callbacks off the benchmark CPUs, and a boot unit sets the governor and
boost, PID 1's and unbound kernel threads' affinity, and the workqueue mask. It
disables irqbalance, tuned, power-profiles-daemon and auto-cpufreq, which would
undo part of it. `--uninstall` reverts it.

Tested on a Ryzen 7 7700X (Ubuntu 26.04, kernel 7.0): after a reboot, no
user-space task and only two ACPI kernel threads are allowed on the benchmark
CPUs; the device interrupts left there are NVMe queues, one per CPU, which fire
only for disk I/O issued from that CPU. A baseline step at 50,000 req/s (1 KiB,
64 connections) had p99 0.29 ms, p99.9 0.33 ms and max 0.6 ms, against 0.89,
2.40 and 6.2 ms on the desktop test bed of [`CLIENT.md`](CLIENT.md).

## Running

`run.py` uses only the Python standard library. As it stands it runs steps
against the backend directly (the baseline) or through Sōzu, HAProxy, nginx
or Traefik, and applies the client-headroom and correctness checks of
PLAN.md §6; [`analyze.py`](#analysing-a-run) turns its result directories
into CSV and charts. The scenarios and the backend-headroom check come with
later milestones.

```bash
cd bench/latency
python3 -I run.py --rate 20000                # 70 s at 20,000 req/s, 64 connections, /1kib, against the backend
python3 -I run.py --rate 20000 --proxy sozu   # the same through Sōzu, on the proxy CPU
python3 -I run.py --rate 20000 50000 --proxy baseline sozu haproxy nginx traefik --repetitions 3
                                              # one block of steps per target, each on a fresh proxy start;
                                              # the order rotates per repetition
python3 -I run.py --smoke --proxy sozu haproxy nginx traefik  # the smoke test, see below
python3 -I run.py --rate 50000 100000 150000  # one step per rate, in order, on one backend
python3 -I run.py --rate 50000 100000 --client oha oha-prealloc --repetitions 3
                                              # at each rate one step per client; the order rotates per repetition
python3 -I run.py --rate 20000 --dry-run      # only check the machine and print the CPU split
python3 -I run.py --rate 100000 --proxy baseline sozu --proxy-cores 4 --backend-cores 3 --client-cores 6
                                              # four Sōzu workers, see "Several Sōzu workers" below
python3 -I run.py --rate 20000 --proxy baseline sozu --trace --sozu-bin <traced sozu>
                                              # Sōzu's latency trace, see below
python3 -I run.py --help                      # --connections, --path, --duration, --warmup, --backend-bin, ...
python3 -I -m unittest                        # unit tests of run.py and analyze.py
```

The clients (`--client`, default `oha`) are:

- `oha`, the published oha 1.17.0, the benchmark's client;
- `oha-prealloc`, oha 1.17.0 plus a local patch that reserves its result list
  before the run, run with `--prefault-results` ([`CLIENT.md`](CLIENT.md)).

wrk2 was evaluated as a cross-check in milestone 4 and dropped
([`CLIENT.md`](CLIENT.md#wrk2-support-removed-2026-11-19)).

Requirements: Linux with `lscpu` and `taskset` (util-linux), `cargo` (it builds
the backend in release mode unless `--backend-bin` is given, and with
`--proxy sozu` Sōzu, `cargo build -p sozu --release --locked` at the
repository root, unless `--sozu-bin` is given), `git`, and Docker
with the current user in the `docker` group (see [`PLAN.md`](PLAN.md) §2 for why
not podman). The oha image is pulled by the digest in [`images.lock`](images.lock)
if it is not present yet. Locally built images are pinned there by image id and
are never pulled or built by `run.py`. Before any timed step, `run.py` checks
that each one is present and that its tag still points at it, and runs it by
id. `images.lock` says how to build each one.
Nothing needs root and `run.py` changes no system setting.

### Proxies and the smoke test

`--proxy` puts a proxy between the client and the backend (PLAN.md §3). Each
block of steps gets a fresh start of its proxy, on a free loopback port, from
its templates in [`configs/`](configs/) rendered with that port and the
backend's; the rendered files and their SHA-256 go into the run directory,
with the templates' SHA-256. Before the first timed step of a block, `run.py`
waits until a GET of every endpoint comes back through the proxy with status
200 and the endpoint's size; after each step it checks the proxy is still the
process it started; after the block, it stops it (also on errors, Ctrl-C and
SIGTERM).

- **Sōzu** ([`configs/sozu.toml`](configs/sozu.toml)) is a release build of
  the current branch with the default features, run natively. Its main process
  is started with `taskset` on the OS CPUs, and its one worker, every thread
  of it, is then moved to the proxy CPU: the worker does all the proxying,
  and the main process, which only serves the command socket, stays off the
  measured CPU. With `--proxy-cores N`, it runs N workers (`worker_count`),
  each moved alone to a proxy CPU of its own. The command socket is in a
  temporary directory, removed on stop. One worker by default, 20,000
  connections (per worker), access logs off (`log_level = "warn"`: Sōzu
  logs a successful request at info, and has no other switch for it),
  `buffer_size = 16393`, the default timeouts written out.
- **HAProxy** ([`configs/haproxy.cfg`](configs/haproxy.cfg)) is the official
  3.4 LTS image pinned in `images.lock`, run like the client (`docker run
  --rm --network host --cpuset-cpus <proxy CPU> --ulimit nofile=65536:65536`,
  its config mounted read-only) as one process, without the master the
  image's entrypoint would add. `nbthread 1`, `maxconn 20000`, no logging,
  `http-reuse safe`, keep-alive on both sides, and Sōzu's timeouts. It is
  stopped with `docker stop` (a soft stop).
- **nginx** ([`configs/nginx.conf`](configs/nginx.conf)) is the official
  1.30 (stable) image pinned in `images.lock`, run the same way with
  `/usr/sbin/nginx` as the entrypoint, in the foreground: its master, the
  container's process, and one worker, its child, which does the proxying
  and is what `run.py` samples (the master only handles signals). 40,000
  `worker_connections` (nginx counts the backend's too), no access log,
  errors from `warn` on, keep-alive on both sides with an idle-connection
  cache as large as the client connections can be and up to 10^9 requests
  per connection (1,000 by default), unbuffered through one 16 KiB buffer like the others, and
  Sōzu's timeouts. It is stopped with `docker stop` (`SIGQUIT`, a soft
  stop).
- **Traefik** ([`configs/traefik.toml`](configs/traefik.toml), its static
  configuration, and [`configs/traefik-dynamic.toml`](configs/traefik-dynamic.toml),
  the route read by its file provider, both rendered, mounted and hashed) is
  the official 3.7 image pinned in `images.lock`, run the same way with
  `/usr/local/bin/traefik` as the entrypoint and `GOMAXPROCS=1`, as one
  process. No version check, telemetry, API or access log, its log at
  `WARN`, a backend pool of up to 20,000 idle connections, and Sōzu's
  timeouts as far as Go has them. It is stopped with `docker stop`.
- All four add `X-Forwarded-For`, `-Proto` and `-Port` (Traefik's other
  forwarding headers are removed); Sōzu also adds `Sozu-Id` and
  `X-Request-Id`, which cannot be turned off, and nginx and Traefik a `Date`
  response header (PLAN.md §3, known differences).

PLAN.md §3 lists each choice and the differences the configs cannot remove,
Traefik's Go runtime among them.

The proxy's CPU (Sōzu's and nginx's worker, HAProxy's and Traefik's
process, every thread of it) is sampled over the window like the backend's,
with its resident memory; no check applies to it yet. With several Sōzu
workers, each is sampled: `proxy_percent` (and the RSS, faults, run-queue
wait and switches) is their sum, so the CPU per request stays comparable,
`proxy_percent_max` the busiest worker's, and `proxy_workers` each worker's.

### Several Sōzu workers

`--proxy-cores`, `--backend-cores` and `--client-cores` (default 1, 2 and 3,
PLAN.md §3's split) set how many physical cores each component gets. The
cores are handed out in order after the OS's core 0: the proxy's, then the
backend's, then the client's; whatever is left goes to the OS. Sōzu runs one
worker per proxy core, each pinned alone to its core, the backend one thread
per backend core, and oha one worker thread per client core (its client-CPU
limit is 70% of its cores). HAProxy, nginx and Traefik run on one core only
(their configs are single-threaded): `run.py` refuses `--proxy-cores` above 1
for them. The baseline runs at any split.

On a 16-core Ryzen 9 9950X (two CCDs, cores 0–7 and 8–15), four Sōzu workers
on cores 1–4, the backend on 5–7, oha alone on the second CCD's 8–13, and
the OS on 0, 14 and 15:

```bash
sudo ./setup-host.sh --bench-cores 13          # cores 1-13 for the benchmark (and their SMT siblings)
sudo reboot                                    # for irqaffinity= and rcu_nocbs=
./setup-host.sh --check --bench-cores 13
bench-run python3 -I run.py --dry-run --rate 1 --proxy-cores 4 --backend-cores 3 --client-cores 6
                                               # cpus: proxy 1-4, backend 5-7, client 8-13, os 0,14-16,30,31, idle 17-29
bench-run python3 -I run.py --rate 50000 100000 200000 --proxy baseline sozu \
    --proxy-cores 4 --backend-cores 3 --client-cores 6 --repetitions 3
```

Each worker binds its own `SO_REUSEPORT` listener, so before the first step
`run.py` also waits until the listen port has exactly N listening sockets in
`/proc/net/tcp` (one per worker; `proxy_instances`' `listeners`): a worker
not yet listening when the client connects would get no connection for the
whole step. `run.json` records the split (`cores`) and every worker
(`proxy_instances`' `workers`: pid, CPU, threads, affinity, descriptor limit,
whether it stopped by itself). How the connections spread over the workers
is not measured yet (PLAN.md §4).

`--smoke` is the smoke test of milestone 5: for the baseline and each
`--proxy`, one 5 s step per endpoint (`/0b`, `/1kib`, `/100kib`, `/1mib`) at
100 req/s, measured from its start (`--rate`, `--duration` and `--warmup`
override these). A step passes when every response has status 200 and the
endpoint's exact size, when its shortfall is zero (every request scheduled
came back), and when the client checks pass. `run.py` prints the verdict and
exits with 1 if any step failed. It is a functional check, not a
measurement: it runs whatever the CPU governor (a measurement refuses to
start without `performance`), records the governor and boost it saw, and
marks the run and every step `"usable_for_measurement": false`.

The smoke test passed on 2026-11-19 on the desktop machine of milestones 1
to 4 (governor `powersave`, boost on), for the baseline, Sōzu
(built from `1e3c5773`: this milestone changes nothing outside
`bench/latency/`) and HAProxy 3.4.8: 12 steps, 500
requests each, every one 200 with the right size (run
`20261119T094555Z-1e3c5773-dirty`, kept in the gitignored `results/`).
It passed again on 2026-11-19 on the same machine and settings for the
baseline and all four proxies, Sōzu built from `de41b228`, HAProxy 3.4.8,
nginx 1.30.7 and Traefik 3.7.19: 20 steps, 500 requests each, every one 200
with the right size, and nothing in nginx's log; Traefik's has only its two
startup warnings (run `20261119T112933Z-de41b228-dirty`).

What a run does, in order:

1. Reads the SMT sibling pairs from `lscpu -e` and splits the physical cores as
   PLAN.md §3 says: core 0 for the OS, then 1 core for the proxy, 2 for the
   backend and 3 for the client (or `--proxy-cores`, `--backend-cores` and
   `--client-cores`), one hardware thread each; the other threads of
   those cores stay idle, and the remaining cores go to the OS and to `run.py`
   itself. On the test bed that is proxy `1`, backend `2,3`, client `4-6`,
   OS `0,7,8,15`, idle `9-14`. "Idle" means that `run.py` puts nothing there;
   it does not keep the rest of the system off those CPUs (that would take
   `isolcpus` or systemd `AllowedCPUs=`, both root, which `setup-host.sh`
   sets up), so close what you can. On a host `setup-host.sh` set up, it
   refuses a split outside the CPUs it isolated.
2. Refuses to start unless every CPU's governor is `performance`, and records the
   boost state (with a warning when it is not off).
3. Raises its soft `RLIMIT_NOFILE` for the backend if needed, pulls or checks
   every image, builds Sōzu if it runs, builds the backend,
   starts it with `taskset` on its cores on a free loopback port, and waits until
   it accepts connections.
4. For each `--proxy` in turn (rotated per repetition), starts it as above and
   waits until it routes, then runs the client in its container, on the
   client cores, once per `--rate` and `--client`, then stops the proxy. The
   client runs as
   `docker run --rm --log-driver none --network host --cpuset-cpus <client> --ulimit nofile=17408:17408 <oha image> -z 70s -w -c <conns> -q <rate> --latency-correction --worker-threads <client CPUs> --no-tui --output-format csv <url>`.
   `--worker-threads` matters: oha defaults to the host's physical core count
   (8), whatever the cpuset, which in a closed loop costs it about 20% of its
   throughput and most of its tail on 3 CPUs. In the open loop run here, 3
   threads take about 30% off the median at 100,000 req/s, leave p99 as it was
   and use about 7% more CPU ([`CLIENT.md`](CLIENT.md)). With the plan's split,
   the client-CPU check fails from about 120,000 req/s at 1 KiB.
5. While oha runs, samples once a second, from the moment its container has a
   process: the container's CPU from its cgroup's `cpu.stat` (all of oha's
   threads), the backend's and the proxy's from `/proc/<pid>/stat` (and the
   proxy's RSS from `/proc/<pid>/status`), and every CPU's busy time
   from `/proc/stat` at both ends of the window, which shows what else ran on
   the measured cores. None of it needs root.
6. Once oha exits, gzips its csv (about 3.5 times smaller) in one pass that
   also counts its rows, and applies the checks of PLAN.md §6:
   - **client CPU** averaged over seconds 10 to 69 (with the default 70 s step
     and 10 s warm-up) under 70% of its cpuset
     (210% of one CPU for 3); the window stops one second short of the end so
     its last sample cannot race oha's exit, and a CPU it could not measure
     fails the check;
   - **achieved rate**, the rows whose `request-start` is in [10 s, 70 s)
     divided by 60 s, at least 99% of the target. Failed requests have no
     row, nor do the ones oha never sent before the deadline, so the
     shortfall, `rate × 60 − rows`, counts both;
   - **correctness** (PLAN.md §6), every row of the csv, the warm-up's
     included, with status 200 and the endpoint's body size;
   - in a smoke step, **shortfall** zero.

   A failed check marks the step `"valid": false` in its `step.json`, with
   the failed checks in `invalid_reasons`; the run goes on.
7. Stops the backend, also on errors, Ctrl-C and SIGTERM (the client's container is then
   removed too, retrying until its docker client has exited, since the client
   may still create it after a first removal, and the proxy is stopped), and
   marks the run `completed`, `failed` or `interrupted`.

Each run writes `results/<UTC time>-<git sha>[-dirty]/` (gitignored):

| File | Content |
|---|---|
| `run.json` | Status, `mode` (`measurement` or `smoke`), `usable_for_measurement` and why not, start and end times, kernel, CPU model, governor, boost, the CPUs `setup-host.sh` isolated (`environment.isolated_cpus`, from `rcu_nocbs=`), git SHA and dirty state, the cores of each component (`cores`) and the CPU split (`cpus`), every client's image (`clients`: its lock name, the reference or id it runs by, its id, and for a local image its tag's id and how it was built), every proxy (`proxies`: its config templates and their SHA-256; Sōzu's binary path, SHA-256, `--version`, features, and the build command, rustc and git SHA when built here; the image of HAProxy, nginx and Traefik), every proxy start (`proxy_instances`: address, rendered configs and their SHA-256, command, pids (the worker's for Sōzu and nginx), CPU affinity, file-descriptor limit, the routing check, exit status; for Sōzu, `listeners`, the listening sockets on its port, and `workers`, each worker's pid, CPU, threads, affinity, descriptor limit and whether it stopped by itself), the repetitions, the backend binary's SHA-256, version and thread count, the smoke test's verdict, and every command run |
| `lscpu-e.txt` | The `lscpu -e` output the CPU split was derived from |
| `backend.log` | The backend's stdout and stderr |
| `proxies/r<rep>-<proxy>/` | One proxy start: its rendered configs (`sozu.toml`, `haproxy.cfg`, `nginx.conf`, `traefik.toml` and `traefik-dynamic.toml`) and its stdout and stderr (`<proxy>.log`) |
| `steps/<NNN>-<proxy>-<path>-c<conns>-q<rate>-<client>/step.json` | `mode` and `usable_for_measurement`, target rate, connections, URL, proxy (`baseline`, `sozu`, `haproxy`, `nginx` or `traefik`) and `proxy_identity` (its start, address, CPUs, sampled pid (`pids` with several Sōzu workers), binary or image, and `configs`: each rendered config and its template, with their SHA-256), the client (`client_name`, `client_tool`), the exact `image` it ran, its `client_args` and the whole `command`, the repetition, duration and warm-up, start and end times, load average, exit code; then `requests` (scheduled, rows before, in and after the window, shortfall, achieved rate, status codes and body sizes in the window and in the whole csv), `cpu` (client total, user and system, backend and proxy CPU over the window, in percent of one CPU, the busiest proxy process's (`proxy_percent_max`), the proxy's largest RSS in KiB, each Sōzu worker's figures when there are several (`proxy_workers`), and every CPU's busy share), `client` (the container's pid, cgroup and file-descriptor limit), `checks` with each check's value, limit and verdict, `valid`, `invalid_reasons`, and the raw once-a-second `cpu_samples` |
| `steps/.../oha.csv.gz` | oha's csv (both oha clients), gzipped, one row per successful request (about 20 MB for 70 s at 20,000 req/s, 200 MB at 200,000); left as `oha.csv` if oha failed or its csv is not oha's |
| `steps/.../oha.stderr` | the client's stderr |

### Sōzu's latency trace

`--trace` runs Sōzu with its per-request latency trace
([`doc/latency_trace.md`](https://github.com/pierre-l/sozu/blob/feat/latency-trace-core/doc/latency_trace.md),
milestone T5), which says where each request's time went inside Sōzu. It
needs a Sōzu built with the feature, from the `feat/latency-trace-core`
branch, in a worktree outside this repository (inside it, the worktree
would make every run's git state `-dirty`):

```bash
git worktree add ~/sozu-trace feat/latency-trace-core
(cd ~/sozu-trace && cargo build -p sozu --release --locked --features latency-trace)
python3 -I run.py --rate 20000 50000 --proxy baseline sozu --trace --sozu-bin ~/sozu-trace/target/release/sozu
```

Traced runs are diagnostic: the trace's clock reads cost a little latency,
so their numbers are never published next to the other proxies'. `--trace`
refuses the other proxies (the baseline is allowed, for the residual below),
and a binary whose `--version` does not list `+latency-trace`.

- Every step gets its own Sōzu start, in `proxies/r<rep>-sozu-s<NNN>/`
  (`--restart-per-step`, which `--trace` implies, does the same for an
  untraced run: the reference of the overhead comparison). The worker gets
  `SOZU_LATENCY_TRACE_DIR` (that directory) and
  `SOZU_LATENCY_TRACE_CAPACITY` (the step's rate × duration, plus 10% and
  10,000 records), and writes `latency-<worker pid>.bin` there when it stops.
  With several workers, each gets the whole step's capacity and writes its
  own dump.
- After the step, its `step.json` gets `trace` (the dump, its records and
  drops; with several workers, `dumps` lists each one and `records` and
  `dropped` are their sums) and a `trace_dump` check, which fails when a
  worker did not stop by itself, a dump is missing, its header is not
  format 1, its length does not match its record count, or records were
  dropped. A traced step outside the smoke test also has a
  `trace_page_faults` check: the worker's minor faults over the CPU window
  stay under 1 per 100 requests, since its buffer is faulted in at start
  (with several workers, each worker's, against its even share of the
  requests). (A smoke step has no warm-up, so its window
  holds the connections' setup and hundreds of faults of Sōzu's own.)
- Every step, traced or not, now records the proxy's minor faults, run-queue
  wait (`/proc/<pid>/schedstat`) and involuntary context switches over the
  CPU window in `cpu`. The last two are its main thread's only: the whole
  worker for Sōzu, HAProxy and nginx, not for Traefik's goroutine threads.
  Each step also records when the client was launched
  (`client_launched_wall_ns`) and first seen (`client.client_seen_wall_ns`):
  the analysis counts the step's records from the first and cuts the
  warm-up from the second.

## Analysing a run

```bash
python3 -I analyze.py results/<run-id>                  # writes into the run directory
python3 -I analyze.py results/<run-id> results/<other>  # each run on its own
python3 -I analyze.py --out /tmp/a results/<run-id>     # elsewhere (/tmp/a/<run-id>/ for several runs)
```

`analyze.py` uses only the Python standard library and needs nothing but
the result directory. A directory without `run.json` that holds run
directories is expanded to them. For each step it streams `oha.csv.gz`
(one step at a time: about 70 bytes per measured row, 860 MB at its peak and
about 2 µs per row for the 12 million rows of 200,000 req/s), keeps the rows
whose `request-start` is in `[warmup_s, duration_s)`, as `run.py` counts
them (the warm-up's rows and the requests sent after the deadline are
dropped), and checks that it finds as many as `step.json`'s `rows_window`.

- **Percentiles** are nearest rank, exact, over every measured row: the
  p-th percentile of n values is the ⌈p/100 × n⌉-th smallest, an observed
  value (HdrHistogram's "value at percentile"), computed with exact
  arithmetic. No histogram, no interpolation.
- **Tails need samples** (PLAN.md §6): a percentile above p99 is reported
  only when at least 100 measured requests lie above it, n × (1 − p/100) ≥
  100. p99.9 needs 100,000 requests, p99.99 1,000,000; otherwise the value
  is left empty and `withheld` says why.
- Per step: count, p50, p90, p99, p99.9, p99.99, max and mean of
  `request-duration`; p50 and p99 of `Response-delay` (`ttfb`); p50 and p99
  of `request-duration − Response-delay` (`client_wait`: oha's wait before
  the send plus the body's transfer, PLAN.md §2). oha stamps
  `Response-delay` at the first byte of the body, so a response without one
  (`/0b`) has none (0 in the csv): those rows are left out of `ttfb` and
  `client_wait`, and `withheld` says how many. Status codes, body sizes,
  shortfall, rates, CPU and validity come from `step.json`.
- **Aggregates**, one per proxy, path, keep-alive, connections, target rate
  and client: the median, min and max of each metric over the valid
  repetitions, and the spread, (max − min) / median. A spread over 10% of
  p99 sets `spread_warning` (PLAN.md §6); `spread_over_limit` lists every
  percentile over 10%. The spread is compared with 10% exactly, before it
  is rounded to 0.1 point for the csv, so 10.04% warns though it shows 10.0. A metric is aggregated only when every valid
  repetition has it. With one valid repetition there is no spread.
- **Invalid steps are excluded** from the aggregates and the charts, with
  their reasons in the aggregate's `excluded` (`r2 <step>: invalid:
  client_cpu`), as are failed or interrupted steps and the ones that cannot
  be read.
- **The baseline subtracted**: a proxy's aggregate carries its median
  percentiles minus the baseline's at the same path, keep-alive,
  connections, rate and client (`p99_ms_minus_baseline`, ...), when both
  have them.
- **Runs not usable for measurement** (smoke tests, a governor other than
  `performance`) are analysed like the others, but every row says
  `usable_for_measurement` false, `analysis.json` gives the reasons, and
  every chart is titled `[NOT A MEASUREMENT]` with them.

| Output | Content |
|---|---|
| `steps.csv` | One row per step: its settings, `valid` and `excluded` (empty when it counts), `source` (`csv` or `compare.json`), requests and correctness from `step.json`, CPU (`proxy_cpu_percent` summed over Sōzu's workers, `proxy_cpu_percent_max` the busiest one's), then `count`, `p50_ms` ... `p99.99_ms`, `max_ms`, `mean_ms`, `ttfb_p50_ms`, `ttfb_p99_ms`, `client_wait_p50_ms`, `client_wait_p99_ms`, `withheld`, the proxy's version (binary or image) and config templates (`path@sha256`) |
| `summary.csv` | One row per aggregate: its key, `steps`, `valid_steps`, `excluded`, the medians of count, achieved rate, shortfall and CPU, then for each metric above `<metric>_median`, `_min`, `_max` and `_spread_pct`, `spread_warning`, `spread_over_limit`, `withheld`, `p<p>_ms_minus_baseline`, and the proxy's identity (with a note when it differs between repetitions) |
| `spectrum.csv` | The percentile spectrum of each aggregate, one row per percentile (p50 to p99.999, under the same sample rule): median, min and max |
| `analysis.json` | Whether the run is usable for measurement and why not, notes (an older run format, a failed run), its host, its proxies, every excluded step and why, the chart files, and the definitions above |
| `charts/rate-p<p>-<path>-c<conns>.svg` | p50, p99 and p99.9 against the target rate, one line per proxy (dashed for a second client), the median of the valid repetitions with min–max bars, a hollow marker when the spread is over 10%; the rates without a valid step are named under the legend |
| `charts/spectrum-<path>-c<conns>-q<rate>.svg` | Latency against percentile, on a log 1/(1 − p) axis, one line per proxy, at each rate |
| `trace.csv` | Traced runs only: one row per traced step. The dump's records and drops; the records before oha's launch (the route checks), in the step, incomplete, out of order, and in the window; how many records had a negative `Ti`; the share of records whose `forward` took over 4 times its median; `failed_checks` (below); the means of `total`, `sozu_own` and `waiting_on_peers`; the queueing bound (the share of responses whose `epoll_wait` slept, ≥ 5 µs; the mean `upstream/running + upstream/sleeping` of those, the backend's time plus the worker's wake-up; the same mean of the others; and the others' excess over the first, per request: a lower bound on the queueing in the worker); the client's mean latency, the baseline's at the same load, their difference and its `residual` beyond `sozu_own`, which the trace can't see; the worker loop's activities and turns per request (divided by every record of the dump, warm-up included, since they can't be cut); the worker's minor faults, run-queue wait per request, involuntary switches and CPU |
| `trace_cells.csv` | Per traced step, every cell of the trace (`receive/busy` … `forward`), the aggregates, and HAProxy's `TR` (the receive cells) and `Tr` (`send` to `response_head/work`): count, mean and p50 … p99.99 and max in µs, under the sample rule above. `haproxy` names HAProxy's timer for a quantity that is one (`Tw` is `route`, `Tc` `connect`, `Td` `forward`, `Ta` the total; naming only, doc/latency_trace.md §2.6) |
| `trace_bands.csv` | Per traced step, the breakdown by band of `total` (≤ p50, p50–p90, p90–p99, p99–p99.9, > p99.9): count, mean total, each cell's mean (they add up to the mean total) and the cell largest in the most requests |
| `trace_exemplars.csv` | Per traced step, three records evenly spread over each band, then the ten slowest: their request id (the ULID of Sōzu's access logs), session (its id's low 64 bits; with several workers, prefixed with its worker's dump, `latency-<pid>:`), total and cells |
| `trace_forward.csv` | Per traced step, `forward` in quarter-octave bins: one mode means each response was written in one pass |
| `trace_workers.csv` | Traced runs of several Sōzu workers only: one row per worker's dump, its records, those in the step and in the window, its share of the window's records, its mean `total` and its turns per record |
| `charts/trace-<step>.svg` | Per traced step, one bar per band, split into the cells' shares of its mean total (`route`, `connect` and `send`, near zero on a reused connection, share one segment) |

Columns keep their order; latencies are in ms rounded to 0.1 µs, spreads in
percent, empty cells mean "not available" (the reason is in `withheld`,
`excluded` or `note`). The charts are standalone SVG written by
`analyze.py` itself (no plotting library), with a log latency axis, each
proxy in a fixed colour and marker shape, a hover tooltip on every point,
and a dark variant that follows the viewer's colour scheme. A second
analysis replaces the outputs and the charts of the first.

With several Sōzu workers, each dump is cut to the window on its own clock
(each worker has its own tick origin) and checked for negative `Ti` on its
own (a session belongs to one worker); then their records are merged for
the distributions, bands, exemplars and checks, and their loop accounting
is added up and divided by all their records.

The trace's records are kept when all twelve marks are set and in order,
and cut to the window by their `request_epoll` on the wall clock, from the
client's first sighting (within a tenth of a second of oha's start). Its
`failed_checks` are `irregular_records` (S1 has none), `record_count` (one
record per oha row exactly: oha's `-w` waits for the requests in flight),
`negative_ti`, `forward_one_mode` (more than 1% of the records with a
`forward` over 4 times its median, which a response written in two passes
gives; S3's large responses always fail it), and `run.py`'s `trace_dump` and
`trace_page_faults`; a failed check flags the chart but does not stop the
analysis. A step of 1.5 million records takes about 20 s and 550 MiB to
analyse.

Older result directories are read too: runs before milestone 5 have no
`usable_for_measurement`, which is then inferred from the governor (and
noted); steps before milestone 3's checks are analysed but left out of the
aggregates (`unchecked`); milestone 4's wrk2 steps are listed and skipped;
and milestone 4's runs and the isolated-host baseline have no csv any more
(`compare.py` deleted it once summarised), so their percentiles come from
`compare.json`, which `compare.py` computed over the same window by nearest
rank, though up to one rank higher at p99.9 and above (its float
`ceil(p/100 × n)`: rank 5,994,001 instead of 5,994,000 for p99.9 of 6M
rows, a negligible difference at such counts), with no mean and no client
wait (`source` says which).
Both identity formats are read: milestone 5's `config` and
`config_template`, and the lists `configs` and `config_templates` since
milestone 6.

Checked against the numbers recorded by hand: the isolated-host baseline
(`results/20261117T235057Z-fc9136ed-server/`, from `compare.json`) gives
the p50 / p99 / p99.9 / max, client and backend CPU and verdicts of
[`CLIENT.md`](CLIENT.md#baseline-on-the-isolated-reference-host-2026-11-18)
at every rate, and milestone 3's sweep
(`results/20261117T011402Z-96696b68-dirty`, from its csv) the latency,
TTFB and wait percentiles of [`CLIENT.md`](CLIENT.md#ceiling-baseline-sweep-with-runpy),
to their last printed digit.

[`results/example/`](results/example/) keeps `analyze.py`'s `summary.csv`
and p99 chart of the isolated-host baseline (`.gitignore` lets that one
directory through), made by
`python3 -I analyze.py --out <dir> results/20261117T235057Z-fc9136ed-server/20261117T235057Z-fc9136ed`;
its other outputs are not kept.

## Background: issue #34 transcript

Verbatim copy of [#34 "Design a good benchmark"](https://github.com/sozu-proxy/sozu/issues/34), fetched from the GitHub API on 2026-11-16.
State: open; labels: performance.
Each post is quoted as written. The first posts were imported from GitLab, so they carry their
original author and date in their first line and the GitHub date of the import above it.

### Opening post: Geal, 2017-01-18

> In gitlab by @Geal on Mar 9, 2016, 18:02
>
> Current tests are done on a 512MB droplet from Digital Ocean, with HTTP requests generated by ab or wrk, from a Dedibox. The proxy is forwarding requests to the Clever Cloud frontend, with the hostname "http://wp-perf-test.cleverapps.io" or "http://rust.cleverapps.io".
>
> Issues with this:
> - the wp-perf-test website is a Wordpress, so it has a very high latency by default
> - the rust website returns a very small response, it does not look like real traffic
> - ab is too limited
> - wrk does not give much indication of why some requests failed
> - the digital ocean droplet is too small
>
> Ideally, a benchmark would compare to haproxy, with load balancing on multiple backends, and it would gradually increase the number of concurrent requests, until the proxy starts failing.
> That benchmark would also record perf info, with sysdig or something else.

### Comment 1: Geal, 2017-01-18

> In gitlab by @divarvel on Mar 9, 2016, 18:05
>
> The proxy server should be near clever cloud to be closer to actual use cases
>
> We could add other websites running on clever cloud (eg play websites we can duplicate)
>
> Gatling could be a better tool for stress testing

### Comment 2: Geal, 2017-01-18

> In gitlab by @Geal on Nov 5, 2016, 15:22
>
> draft for a testing protocol:
> - a few machines running nginx to serve a static website, with various file sizes (between 100kB and 5MB should be good)
> - another machine, very close, with multiple cores available, for the proxy (preferably not a virtual machine)
> - a few machines to hold the clients
> - try to put all the machines as close to each other as possible
>
> The tests should be performed in 3 setups:
> - clients talking directly to the nginx backends (use DNS round robin to reach all of them?)
> - testing with our proxy, haproxy and traefik
>
> Trying with a direct connection to the backend is useful to know how much latency is introduced by the proxies.
>
> The clients could use wrk2 for performance testing, since the percentile calculation looks correct. httperf and autobench can be useful to get information on the number of errors
>
> Parameters to modify during the tests:
> - number of cores used. single core testing is useful to get deterministic tests and results, and calculate capacity
> - max number of sessions in proxy config (to test the behaviour when we reach capacity)
> - keep alive or not (httperf lets you specify how many requests will be performed per connection)
> - number of concurrent connections
> - number of requests per second
>
> For a specific number of connections, do a serie of tests with increasing requests per second. Do not stop until performance is degrading, connections are refused or errors appear (and keep pushing further).
>
> How to graphically represent such tests?
> For one number of concurrent connections, draw curves of the latency percentiles depending on the number of requests per second?
> on a graph detailing RPS depending on nb of concurrent connections, show the quantity of errors or lost connections with a color gradient?
>
> Which kernel settings must be tuned to get good performance?

### Comment 3: Geal, 2017-01-18

> In gitlab by @Geal on Nov 30, 2016, 11:33
>
> resources:
> https://www.urbanairship.com/blog/linux-kernel-tuning-for-c500k
> https://www.urbanairship.com/blog/c500k-in-action-at-urban-airship
> https://mrotaru.wordpress.com/2013/10/10/scaling-to-12-million-concurrent-connections-how-migratorydata-did-it/

### Comment 4: NotBad4U, 2018-04-24

> I started to make the benchmark infrastructure based on `docker` with `docker-compose`.
> The purpose is to make the benchmarks easy to reproduce for any one.
>
> Link to the repository: [proxy-benchmarks](https://github.com/sozu-proxy/proxy-benchmarks)
>
> # Overview
>
> ```
>                                                            +-----------------+
>                                                            |                 |
>                                                            | nginx backend   |
>                                                      +---> |                 |
>                                                      |     +-----------------+
> +------------------+         +-------------------+   |
> |                  |         |                   |   |
> | wrk2 client      +---------| Proxy             |   |     +-----------------+
> |                  |         |                   |   |     |                 |
> |                  |         |                   +---+---->| nginx backend 2 |
> +------------------+         |                   |   |     |                 |
>                              +-------------------+   |     +-----------------+
>                                                      |
>                                                      |      +-----------------+
>                                                      |      |                 |
>                                                      +----->| nginx <n>       |
>                                                             |                 |
>                                                             |                 |
>                                                             +-----------------+
> ```
>
> ## nginx (backend)
>
> They serve static json content. They have different endpoints where the response is a `json` with various file sizes (between 100kB and 5MB).
>
> Optimisation made for sending file:
> - [sendfile](https://docs.nginx.com/nginx/admin-guide/web-server/serving-static-content/#enabling-sendfile) (The most important)
> - tcp_nopush
> - tcp_nodelay
> - A short keepalive_timeout
>
> ## Proxy
>
> The proxy supported for this benchmarks will be:
> - `Sozu`
> - `Haproxy`
> - `Envoy`
> - `Traefik`
>
> NOTE: We can add more in the future.
>
> ## wrk2 client
>
> The client will send a large amount of request on the differents nginx endpoints (The response size will change).
> We'll use the `LUA Jit` to change the endpoint to request dynamically.
>
> *Examples:*
> - [wrk-http-benchmarking-tool-example](http://czerasz.com/2015/07/19/wrk-http-benchmarking-tool-example/)
> - [multiplepaths.lua](https://github.com/timotta/wrk-scripts/blob/master/multiplepaths.lua)
>
> NOTE: We should take a look at [siege](https://github.com/JoeDog/siege) ( an http load tester and benchmarking utility).
>
> # Launch the benchmarks
>
> *TODO*
>
> # Benchmarks configurations
>
> *TODO*
>
> # Output format result
>
> *TODO*

### Comment 5: Geal, 2018-04-30

> here's the kind of measurements I'd like to see:
>
> - fix a specific size for the proxy (like, one core, X GB of RAM)
> - fix a maximum amount of concurrent requests and requests per second
> - start enough backend servers to handle that maximum traffic (to make sure the benchmark won't be limited by the backends, because a proxy does less work than a web server)
> - vary one of the variables, like the number of requests per second, starting with a low number, until the previously defined maximum
> - on each value, calculate the latency histogram and store it
> - ideally, we increase the value until the proxy latency starts to increase (to see the point of failure)
> - graph the latencies depending on the reqs/s: one line per latency value (p50, p90, etc)
>
> The benchmarks should be easy to reproduce (like, "use this docker-compose file to reproduce"), and allow comparison between different runs (to see if sozu improves, or compare to other proxies)

### Comment 6: Geal, 2018-05-04

> See https://github.com/kellabyte/go-benchmarks/issues/6#issuecomment-386714524 
> https://github.com/kellabyte/go-benchmarks/blob/master/queues/README.md
> and https://twitter.com/gcouprie/status/992522877835579397?s=19
> for graph examples

### Comment 7: WhyNotHugo, 2022-10-13

> There's a really good benchmark of nginx vs caddy here:
>
> https://blog.tjll.net/reverse-proxy-hot-dog-eating-contest-caddy-vs-nginx/
>
> Plus the setup is all made public. Maybe piggybacking on this would yield _some_ useful results?

### Comment 8: ozkanpakdil, 2025-07-16

> @NotBad4U it has been a long time, I was also curious about a benchmark haproxy vs sozu and found your repo, wish you finished it 🖖

### Comment 9: NotBad4U, 2025-07-16

> Hi @ozkanpakdil, unfortunately, I am no longer fully committed to this project, as I have left the industry.
> I am currently in my final year of thesis, so I will not have the time before next year to revisit a topic like this.
> If you want to continue setting this benchmark, I encourage you to take on this task 👍 !
