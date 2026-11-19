# Latency benchmark

An open-loop latency benchmark comparing Sōzu with HAProxy, nginx and Traefik over HTTP,
against a direct-to-backend baseline. It is meant to answer the comparison asked for in
[sozu-proxy/sozu#34](https://github.com/sozu-proxy/sozu/issues/34).

- **Plan:** [`PLAN.md`](PLAN.md): goals, method, scenarios, validity checks and milestones.
- **Status:** milestones 1 (the backend server, [`backend/`](backend/README.md)),
  2 (the `run.py` skeleton, baseline only), 3 (oha's behaviour, its ceiling and
  the client-headroom checks), 4 (the client cross-check, with wrk2 and a
  patched oha, [`CLIENT.md`](CLIENT.md#sweep-results-2026-11-17)) and 5 (Sōzu
  and HAProxy over HTTP: their configs in [`configs/`](configs/), HAProxy's
  image in [`images.lock`](images.lock), the correctness check and the smoke
  test, [below](#proxies-and-the-smoke-test)) are done.
  Stock oha stays the client. On the isolated reference host prepared by
  `setup-host.sh` (PLAN.md §3), the baseline is clean up to 200,000 req/s
  (p99 under 1 ms, nothing over 10 ms): the stalls seen on the desktop machine
  were host noise.
  Next: milestone 6 (nginx and Traefik over HTTP). No
  published results yet.

## Benchmark host

[`setup-host.sh`](setup-host.sh) prepares a dedicated Debian or Ubuntu machine
with at least 7 physical cores: it installs Docker, the build tools and Rust,
and keeps everything but the benchmark off the CPUs `run.py` uses for the
proxy, backend and client.

```bash
sudo ./setup-host.sh --dry-run   # what it would do
sudo ./setup-host.sh             # then reboot, for the kernel parameters
./setup-host.sh --check          # the host's state, no root needed
bench-run python3 -I run.py ...  # run.py, its backend and its containers in bench.slice
```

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
against the backend directly (the baseline) or through Sōzu or HAProxy, and
applies the client-headroom and correctness checks of PLAN.md §6; nginx,
Traefik, the scenarios, the backend-headroom check and `analyze.py` come with
later milestones.

```bash
cd bench/latency
python3 -I run.py --rate 20000                # 70 s at 20,000 req/s, 64 connections, /1kib, against the backend
python3 -I run.py --rate 20000 --proxy sozu   # the same through Sōzu, on the proxy CPU
python3 -I run.py --rate 20000 50000 --proxy baseline sozu haproxy --repetitions 3
                                              # one block of steps per target, each on a fresh proxy start;
                                              # the order rotates per repetition
python3 -I run.py --smoke --proxy sozu haproxy  # the smoke test, see below
python3 -I run.py --rate 50000 100000 150000  # one step per rate, in order, on one backend
python3 -I run.py --rate 50000 100000 --client oha oha-prealloc wrk2 --repetitions 3
                                              # at each rate one step per client; the order rotates per repetition
python3 -I run.py --rate 20000 --dry-run      # only check the machine and print the CPU split
python3 -I run.py --help                      # --connections, --path, --duration, --warmup, --backend-bin, ...
python3 -I -m unittest                        # unit tests of run.py
```

The clients (`--client`, default `oha`) are:

- `oha`, the published oha 1.17.0, the benchmark's client;
- `oha-prealloc`, oha 1.17.0 plus a local patch that reserves its result list
  before the run, run with `--prefault-results` ([`CLIENT.md`](CLIENT.md));
- `wrk2`, the cross-check of milestone 4, with `-t <client CPUs> -c <conns>
  -d <duration> -R <rate> --latency -U`. wrk2 measures only after its own
  calibration, 10 s plus 5 ms per connection and thread (10.105 s for 64
  connections on 3 threads), and opens `conns / threads` connections per
  thread (63 for 64). It ignores `--warmup`, so with wrk2 `run.py` requires
  `--warmup` to be that start rounded down (10 by default), and oha's window
  and the CPU window start within the same second as wrk2's.

Requirements: Linux with `lscpu` and `taskset` (util-linux), `cargo` (it builds
the backend in release mode unless `--backend-bin` is given, and with
`--proxy sozu` Sōzu, `cargo build -p sozu --release --locked` at the
repository root, unless `--sozu-bin` is given), `git`, and Docker
with the current user in the `docker` group (see [`PLAN.md`](PLAN.md) §2 for why
not podman). The oha image is pulled by the digest in [`images.lock`](images.lock)
if it is not present yet. Locally built images are pinned there by image id and
are never pulled or built by `run.py`. Before any timed step, `run.py` checks
that each one is present and that its tag still points at it, and runs it by
id. `images.lock` says how to build each one: the wrk2 image with
`docker build -t latency-wrk2:44a94c1 wrk2`, from [`wrk2/Dockerfile`](wrk2/Dockerfile).
Nothing needs root and `run.py` changes no system setting.

### Proxies and the smoke test

`--proxy` puts a proxy between the client and the backend (PLAN.md §3). Each
block of steps gets a fresh start of its proxy, on a free loopback port, from
a template in [`configs/`](configs/) rendered with that port and the
backend's; the rendered file and its SHA-256 go into the run directory, with
the template's SHA-256. Before the first timed step of a block, `run.py`
waits until a GET of every endpoint comes back through the proxy with status
200 and the endpoint's size; after each step it checks the proxy is still the
process it started; after the block, it stops it (also on errors, Ctrl-C and
SIGTERM).

- **Sōzu** ([`configs/sozu.toml`](configs/sozu.toml)) is a release build of
  the current branch with the default features, run natively. Its main process
  is started with `taskset` on the OS CPUs, and its one worker, every thread
  of it, is then moved to the proxy CPU: the worker does all the proxying,
  and the main process, which only serves the command socket, stays off the
  measured CPU. The command socket is in a temporary directory, removed on
  stop. One worker, 20,000 connections, access logs off (`log_level =
  "warn"`: Sōzu logs a successful request at info, and has no other switch for
  it), `buffer_size = 16393`, the default timeouts written out.
- **HAProxy** ([`configs/haproxy.cfg`](configs/haproxy.cfg)) is the official
  3.4 LTS image pinned in `images.lock`, run like the client (`docker run
  --rm --network host --cpuset-cpus <proxy CPU> --ulimit nofile=65536:65536`,
  its config mounted read-only) as one process, without the master the
  image's entrypoint would add. `nbthread 1`, `maxconn 20000`, no logging,
  `http-reuse safe`, keep-alive on both sides, and Sōzu's timeouts. It is
  stopped with `docker stop` (a soft stop).
- Both add `X-Forwarded-For`, `-Proto` and `-Port`; Sōzu also adds `Sozu-Id`
  and `X-Request-Id`, which cannot be turned off (PLAN.md §3, known
  differences).

The proxy's CPU (Sōzu's worker, HAProxy's process) is sampled over the
window like the backend's, with its resident memory; no check applies to it
yet.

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

What a run does, in order:

1. Reads the SMT sibling pairs from `lscpu -e` and splits the physical cores as
   PLAN.md §3 says: core 0 for the OS, then 1 core for the proxy, 2 for the
   backend and 3 for the client, one hardware thread each; the other threads of
   those cores stay idle, and the remaining cores go to the OS and to `run.py`
   itself. On the test bed that is proxy `1`, backend `2,3`, client `4-6`,
   OS `0,7,8,15`, idle `9-14`. "Idle" means that `run.py` puts nothing there;
   it does not keep the rest of the system off those CPUs (that would take
   `isolcpus` or systemd `AllowedCPUs=`, both root), so close what you can.
2. Refuses to start unless every CPU's governor is `performance`, and records the
   boost state (with a warning when it is not off).
3. Raises its soft `RLIMIT_NOFILE` for the backend if needed, pulls or checks
   every image, builds Sōzu if it runs, builds the backend,
   starts it with `taskset` on its cores on a free loopback port, and waits until
   it accepts connections.
4. For each `--proxy` in turn (rotated per repetition), starts it as above and
   waits until it routes, then runs the client in its container, on the
   client cores, once per `--rate` and `--client` (wrk2's invocation is
   above), then stops the proxy. For oha:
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

   For wrk2, it parses wrk2's report into `step.json` instead. Its achieved
   rate is the corrected histogram's count over wrk2's own measured window
   ([10.105 s, 70 s) for 64 connections on 3 threads). Its correctness check
   is that no response had a status above 399, all wrk2 counts; a latency
   distribution without one of the percentiles `step.json` reports (wrk2 at
   150,000 req/s in milestone 4) fails the `wrk2_percentiles` check instead
   of the run.

   A failed check marks the step `"valid": false` in its `step.json`, with
   the failed checks in `invalid_reasons`; the run goes on.
7. Stops the backend, also on errors, Ctrl-C and SIGTERM (the client's container is then
   removed too, retrying until its docker client has exited, since the client
   may still create it after a first removal, and the proxy is stopped), and
   marks the run `completed`, `failed` or `interrupted`.

Each run writes `results/<UTC time>-<git sha>[-dirty]/` (gitignored):

| File | Content |
|---|---|
| `run.json` | Status, `mode` (`measurement` or `smoke`), `usable_for_measurement` and why not, start and end times, kernel, CPU model, governor, boost, git SHA and dirty state, the CPU split, every client's image (`clients`: its lock name, the reference or id it runs by, its id, and for a local image its tag's id and how it was built), every proxy (`proxies`: its config template and its SHA-256; Sōzu's binary path, SHA-256, `--version`, features, and the build command, rustc and git SHA when built here; HAProxy's image), every proxy start (`proxy_instances`: address, rendered config and its SHA-256, command, pids, CPU affinity, file-descriptor limit, the routing check, exit status), the repetitions, the backend binary's SHA-256 and version, the smoke test's verdict, and every command run |
| `lscpu-e.txt` | The `lscpu -e` output the CPU split was derived from |
| `backend.log` | The backend's stdout and stderr |
| `proxies/r<rep>-<proxy>/` | One proxy start: its rendered config (`sozu.toml`, `haproxy.cfg`) and its stdout and stderr (`sozu.log`, `haproxy.log`) |
| `steps/<NNN>-<proxy>-<path>-c<conns>-q<rate>-<client>/step.json` | `mode` and `usable_for_measurement`, target rate, connections, URL, proxy (`baseline`, `sozu` or `haproxy`) and `proxy_identity` (its start, address, CPUs, sampled pid, binary or image, rendered config and template with their SHA-256), the client (`client_name`, `client_tool`), the exact `image` it ran, its `client_args` and the whole `command`, the repetition, duration and warm-up, start and end times, load average, exit code; then `requests` (for oha: scheduled, rows before, in and after the window, shortfall, achieved rate, status codes and body sizes in the window and in the whole csv; for wrk2: its measured window, scheduled, measured, shortfall, achieved rate, the whole run's request count, socket errors and non-2xx/3xx responses), for wrk2 a `wrk2` section (corrected and uncorrected p50, p90, p99, p99.9, p99.99 and max in ms, the full percentile spectra, calibration, connections opened), `cpu` (client total, user and system, backend and proxy CPU over the window, in percent of one CPU, the proxy's largest RSS in KiB, and every CPU's busy share), `client` (the container's pid, cgroup and file-descriptor limit), `checks` with each check's value, limit and verdict, `valid`, `invalid_reasons`, and the raw once-a-second `cpu_samples` |
| `steps/.../oha.csv.gz` | oha's csv (both oha clients), gzipped, one row per successful request (about 20 MB for 70 s at 20,000 req/s, 200 MB at 200,000); left as `oha.csv` if oha failed or its csv is not oha's |
| `steps/.../wrk2.out` | wrk2's report (stdout), which `step.json`'s `wrk2` section is parsed from |
| `steps/.../oha.stderr`, `wrk2.stderr` | the client's stderr |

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
