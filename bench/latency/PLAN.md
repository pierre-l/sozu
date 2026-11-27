# Latency benchmark: Sōzu vs HAProxy vs nginx vs Traefik

Status: plan, agreed 2026-11-16. Branch: `bench/http-latency`. Related issue: #34.

## 1. What it measures

**The latency each proxy adds at a given request rate, and the rate at which that
latency starts to climb.** The main output is a curve of p50 / p99 / p99.9 latency
against requests per second for each proxy, drawn alongside a baseline where the
client talks straight to the backend. Throughput is a side result.

Phase 1 covers HTTP/1.1 and HTTPS (HTTP/1.1 over TLS 1.3), on one machine.

## 2. Decisions

| Topic | Decision |
|---|---|
| Load generator | **oha** (`hatoo/oha`, v1.17.0 at the time of writing), with wrk2 used once as a cross-check. `run.py --client` also runs `oha-prealloc`, a local oha build ([`CLIENT.md`](CLIENT.md)). wrk2 support removed (2026-11-19): ~1 ms resolution, 10 s calibration; findings in [`CLIENT.md`](CLIENT.md#wrk2-support-removed-2026-11-19) |
| Packaging | HAProxy, nginx, Traefik and the oha client in **digest-pinned Docker containers** (`docker run --network host --cpuset-cpus`, digests in `images.lock`); Sōzu as a release build of the current branch, pinned the same way. Locally built images (`oha-prealloc`) are pinned in `images.lock` by image id, with how they were built |
| Location | `bench/latency/` in this repo |
| Proxies compared | Sōzu, HAProxy, nginx, Traefik, and a direct-to-backend baseline |

### Why Docker

The containers run under the rootful Docker daemon, by a user in the `docker`
group. Rootless podman cannot apply `--cpuset-cpus` on the test bed: its
containers live in the user's systemd slice, which is not delegated the
`cpuset` cgroup controller, and delegating it takes a root-owned systemd
drop-in. CPU pinning is the point of the test bed (§3), so podman is not used.

### Why oha

- `-q <rate> --latency-correction` sends requests on a fixed schedule and measures
  each one from when it was *scheduled*, which corrects for coordinated omission.
- One tool covers HTTP/1.1 and HTTP/2 (`--http2`, `-p`), so phase 2 numbers stay
  comparable with phase 1.
- `--output-format csv` writes one row per successful request (columns
  `request-start`, `DNS`, `DNS+dialup`, `Response-delay`, `request-duration`,
  `bytes`, `status`; confirmed on the pinned 1.17.0, which `run.py` checks on
  every step), so `analyze.py` can drop the warm-up and compute any
  percentile from the full distribution. `request-start` is when the request
  was actually sent, in seconds since oha started; `request-duration` runs
  from its scheduled time with `--latency-correction` (as oha stamps it: see the
  batches below), `Response-delay` (TTFB) from the send to the first byte
  of the body: a response without a body (`/0b`) has none, written as 0
  (found in milestone 7; `analyze.py` leaves those rows out of TTFB).
  Failed requests (connect refused, reset, timeout) get no row;
  they are counted as the shortfall between the scheduled requests and the rows
  in the measured window. So are requests still waiting in oha for a connection
  at the deadline: with `-w` oha drops them without a row or an error.
  `--output-format json` (fixed percentiles up to p99.99, status-code and error
  breakdowns) was used to check the failure accounting in milestone 3
  ([`CLIENT.md`](CLIENT.md)). It was also meant for the smoke test, but it
  has no body sizes: the smoke test of milestone 5 reads the csv instead,
  which has each response's status and size (corrected in milestone 5).
- `--disable-keepalive` covers the no-keep-alive scenario; `--connect-to` maps a
  hostname to `127.0.0.1` so SNI works without editing `/etc/hosts`.

Caveats to handle:

- oha uses a slower internal path when `-q` is set, so its CPU cost per request is
  higher than wrk2's. Its ceiling on this machine was measured first, against
  the backend directly ([`CLIENT.md`](CLIENT.md)), and the client checks in §6
  enforce it on every step.
- oha's `--worker-threads` defaults to the host's physical core count (8 on the
  test bed), whatever the container's cpuset. Eight threads on the client's 3
  CPUs cost about 20% of oha's closed-loop throughput (167k instead of 210k
  req/s) and most of its tail (p99 6.1 ms instead of 0.47 ms), so `run.py`
  passes `--worker-threads` equal to the client's CPU count. Under `-q`, which
  is how the benchmark runs, the gain is smaller: at 100k req/s, 3 threads take
  about 30% off the median, leave p99 unchanged within noise, and use about 7%
  more client CPU, which slightly lowers the rate at which the client-CPU check
  of §6 fails.
- With `-q`, oha releases requests in batches, one per millisecond: its
  scheduler sleeps on tokio's timer, which rounds every deadline up to the next
  millisecond, so at rate R about R/1000 requests leave together, each stamped
  with the time of its release rather than its ideal slot. A batch then waits
  for oha's own threads to send it and queues at the target. This wait grows
  with the rate (median 0.06 ms at 25k req/s, 0.10 ms at 50k, 0.25 ms at 100k,
  [`CLIENT.md`](CLIENT.md)) and is counted as latency. It is the same arrival
  pattern for every proxy at a given rate, so comparisons stay fair, but the
  absolute numbers are those of millisecond bursts, not of a smooth arrival.
  `analyze.py` reports `request-duration − Response-delay` (the wait before the
  send, plus the body's transfer) next to the latency, so the client's share
  can be told apart. Milestone 4 was expected to separate the client's share
  by comparing with wrk2, which paces each connection on its own; this
  turned out wrong: wrk2 waits on a 1 ms timer too, and that wait counts in
  its corrected latency, so only the uncorrected comparison (oha's TTFB
  against wrk2's `-U`) leaves both schedulers out
  ([`CLIENT.md`](CLIENT.md#what-the-comparison-can-and-cannot-settle)).
- The stamp is taken when the scheduler task runs, so a stall of oha's own
  scheduler is not corrected for coordinated omission: only the target's
  stalls are.
- oha keeps every result in memory until the end, in one growing list, and
  can stall for 10 to 100 ms when that list doubles past 2^21, 2^22 and 2^23
  entries. Milestone 3 took this stall for the cause of p99.9 at 100k req/s
  (42.7 ms, where TTFB's p99.9 is 3.7 ms); a later A/B test corrected that
  ([`CLIENT.md`](CLIENT.md#result-list-stalls-after-milestone-3)): the
  doubling stall is intermittent (one stock run in five), and the usual
  p99.9 at 100k is 7 to 11 ms, set by 10 to 16 ms stalls of unknown origin
  (host noise is suspected) that a build reserving the list does not remove.
  At 50k every variant has a p99.9 of 2.7 to 2.9 ms. Either stall is
  client-side or host-side and much the same for every proxy, but it hides
  the target's own p99.9 at high rates. Resolved by the reference host of §3:
  wrk2 showed the 10 to 16 ms stalls too (milestone 4), and on the isolated
  host they are gone, with no request over 10 ms up to 200k req/s and p99.9
  0.62 ms at 100k
  ([`CLIENT.md`](CLIENT.md#baseline-on-the-isolated-reference-host-2026-11-18)).
  There, the doubling stall shows only once the client is saturated (250k and
  above), so p99.9 is reported at every valid rate and stock oha stays.
- Measured ceiling with the split of §3, 1 KiB at 64 connections: on the
  reference host the client-CPU check fails first at 250k req/s (215% of the
  210% allowed), and every step up to 200k is clean (p99 under 1 ms, backend at
  109% of its 200%). On the desktop machine first used, it failed at 125k
  (217%), and the client already saturated near 100k while its checks still
  passed, because of host noise ([`CLIENT.md`](CLIENT.md)).
- A scheduled request can only leave when one of the `-c` connections is free, so
  `-c` needs headroom at high rates (the wait is counted as latency, but the
  achieved rate drops).
- oha has no warm-up option, and each `-c` connection is opened by its first
  request, so connection (and TLS) setup lands in the first requests of a run.
  A step is therefore one 70 s run whose first 10 s of rows are discarded (§4),
  not a separate warm-up process followed by a fresh measured one.

## 3. Test bed

Reference host: a dedicated AMD Ryzen 7 7700X (8 cores / 16 threads, one CCD,
shared L3), 61 GiB RAM, Ubuntu 26.04, Linux 7.0, prepared by
[`setup-host.sh`](setup-host.sh), which keeps everything but the benchmark off
the proxy, backend and client CPUs (cgroup cpusets, `irqaffinity=`,
`rcu_nocbs=`, kernel-thread and workqueue affinity). Everything runs over
loopback, and `run.py` runs under `bench-run`.

Milestones 1 to 4 were measured on a desktop machine instead, an AMD Ryzen 7
5800X3D with a desktop session running and no isolation. Host noise there set
p99.9 from 75k req/s up and capped the client near 100k req/s
([`CLIENT.md`](CLIENT.md#baseline-on-the-isolated-reference-host-2026-11-18)), so
results from the two machines are not mixed, and every proxy result comes from
the reference host. The reference host is rented: one prepared the same way
replaces it, and its baseline sweep is rerun first.

| Component | CPUs |
|---|---|
| Proxy under test | 1 physical core |
| Backend | 2 physical cores |
| Client (oha) | 3 physical cores |
| OS and the runner | the remaining 2 cores |

- The SMT siblings of the proxy, backend and client cores stay idle. Sibling pairs
  are read from `lscpu -e` at startup, not hard-coded.
- The split is the default of `run.py --proxy-cores`, `--backend-cores` and
  `--client-cores`; a multi-worker run (§4, S1-W) gives each component more
  cores, in the same order after the OS's core 0, and `setup-host.sh
  --bench-cores` isolates as many.
- CPU governor `performance`, and the same boost setting for every run (ideally off).
  `run.py` checks both and records them; it refuses to start if the governor is wrong.
- The kernel, CPU model, governor, boost state and the git SHA go into every result.

### Backend

A small fixed-response HTTP/1.1 server written for this benchmark (its own crate
under `backend/`, not a workspace member), so the backend is never the bottleneck
and adds no variable latency:

- endpoints returning bodies of 0 B, 1 KiB, 100 KiB and 1 MiB with a fixed set of
  headers and `Content-Length`;
- keep-alive supported; multi-threaded, pinned to its two cores.

#34 asks for load balancing over several backends so the backend is never the
limit. Phase 1 uses one backend process instead: load-balancing cost is not
measured, and the backend-headroom check in §6 stands in for that requirement.

### Making the proxies comparable

| Setting | Sōzu | HAProxy | nginx | Traefik |
|---|---|---|---|---|
| One worker | `worker_count = 1` | `nbthread 1` | `worker_processes 1` | `GOMAXPROCS=1` |
| Connection limits raised | `max_connections` | `maxconn` | `worker_connections` (twice: it counts backend connections) | none by default |
| Access logs | off: `log_level = "warn"` (see below) | off: no `log` line | `access_log off` | off (default) |
| Backend keep-alive | per client session (see below) | `http-reuse safe` | `upstream keepalive` + `proxy_http_version 1.1` + empty `Connection` header | pooled by default, `maxIdleConnsPerHost` raised from 200 |
| TLS | ECDSA P-256 certificate, TLS 1.3 only, same certificate for all |
| TLS session resumption | off: `send_tls13_tickets = 0` | `no-tls-tickets` + `tune.ssl.cachesize 0` | `ssl_session_tickets off` + `ssl_session_cache off` | `disableSessionTickets` TLS option (Traefik ≥ 3.4) |

Resumption is off so that S6 measures a full handshake on every connection:
oha shares one rustls client config, with its resumption cache, across all
connections, and the proxies' defaults differ (stateless tickets for HAProxy,
nginx and Traefik; a small stateful cache for Sōzu). Traefik is pinned to 3.4
or later, the first release with `disableSessionTickets`.

The configs follow each project's own tuning guidance and are published with
the results, so a mistuned proxy can be spotted and corrected.

Decisions made in milestone 5, which this plan had left open
([`configs/`](configs/), [`README.md`](README.md#proxies-and-the-smoke-test)):

- **Sōzu's processes.** Its main process runs on the OS CPUs (`taskset`),
  and its one worker, which does all the proxying, is moved alone to the
  proxy CPU before the first request. The main process only serves the
  command socket; on the proxy CPU it would compete with the worker.
- **HAProxy's process.** The official image's entrypoint starts HAProxy in
  master-worker mode; `run.py` runs `haproxy -db` directly, so the container
  holds one process, on the proxy CPU. HAProxy is the 3.4 LTS release
  (3.4.8, Debian variant, `images.lock`). Its other settings stay at their
  defaults: `tune.bufsize` 16384 (Sōzu's buffers are 16393), no splicing
  (Sōzu's default build has no `splice` feature either), and no `cpu-map`,
  the container's cpuset having one CPU.
- **Sōzu's access logs.** Sōzu has no switch for them: it logs a successful
  request at info and a failed one at error, so `log_level = "warn"` turns
  off the former and keeps every error.
- **Connection limits.** 20,000 client connections for every proxy (S2 goes
  to 16,384), and a file-descriptor limit of 65,536 for HAProxy's container,
  two per connection; Sōzu raises its own.
- **Forwarding headers.** Both add `X-Forwarded-For`, `X-Forwarded-Proto`
  and `X-Forwarded-Port`: Sōzu with `forwarded_headers = "x_forwarded"`
  (its default also adds an RFC 7239 `Forwarded`), HAProxy with `option
  forwardfor` and two `http-request set-header` rules.
- **Timeouts.** Sōzu's defaults, written out, and the same in HAProxy:
  connect 3 s, client 60 s, server 30 s, request 10 s, and 60 s for an idle
  client connection.

Decisions made in milestone 6, for nginx and Traefik
([`configs/`](configs/), [`images.lock`](images.lock)):

- **Images.** nginx 1.30.7, the stable line, Debian variant (glibc, as
  HAProxy's); Traefik 3.7.19, the current v3 release (3.4 or later, see
  above), whose official image has only an Alpine variant on Linux, which
  does not matter for one static Go binary. Both run their binary as the
  container's entrypoint, without the image's script.
- **nginx's processes.** nginx keeps its production mode, a master and one
  worker (`worker_processes 1`; `master_process off` is documented as for
  development only). The worker does all the proxying and is what `run.py`
  samples, the master's one child; the master, the container's process,
  shares the proxy CPU but only handles signals. A worker that dies is
  restarted by the master: `run.py` checks after every step that the worker
  it sampled is still running.
- **Traefik's process.** One process, sampled as a whole (every thread),
  with `GOMAXPROCS=1`. Go would size it from the container's cpuset (one
  CPU) anyway; the variable says it whatever the cpuset.
- **Connection limits.** nginx counts the backend connections in
  `worker_connections`, which is therefore 40,000, twice the others' 20,000
  client connections; Traefik has no limit. The backend pools are sized so
  that they never limit: nginx's `keepalive` cache and Traefik's
  `maxIdleConnsPerHost` (200 by default) both at 20,000.
- **Keep-alive.** nginx closes a connection after 1,000 requests or 1 h by
  default, on either side (`keepalive_requests`, `keepalive_time`); both
  are raised, to 10^9 requests and 7 days, since the others set no limit.
  The hour matters on the backend side, whose connections live for a whole
  block of steps.
- **Buffering.** nginx runs unbuffered (`proxy_buffering off`) with a
  16 KiB `proxy_buffer_size`: it relays a response through one 16 KiB
  buffer, reading from the backend only as fast as the client takes it, as
  Sōzu and HAProxy do with their 16 KiB buffers. Buffered (its default), it
  would read ahead into 8 more buffers and spill the rest of a 1 MiB response
  to a temporary file on disk when the client reads slower than the backend
  writes.
- **Headers.** nginx passes the client's `Host` (it would send the
  upstream's name) and the backend's `Server` header (it would put its own);
  Traefik passes both by default. Both add `X-Forwarded-For`, `-Proto` and
  `-Port`; Traefik also adds `X-Forwarded-Host`, `X-Forwarded-Server` and
  `X-Real-Ip`, which a `headers` middleware removes. Checked against a
  backend that prints what it receives: nginx, HAProxy and Traefik then
  forward the same request headers, up to their order and case (Sōzu's
  extra ones are below).
- **Timeouts.** nginx: connect 3 s, request headers 10 s, client and
  server 60 s and 30 s between two reads or writes, 60 s for an idle client
  connection. Traefik as far as Go allows: connect 3 s, the whole request
  10 s (its headers, for a GET), 30 s until the backend's response headers,
  60 s for an idle client connection (see the known differences).
- **Logs.** nginx's error log at `warn`, Traefik's log at `WARN`, both to
  the run directory; nothing comes on the happy path, except two warnings
  Traefik 3.7 prints at startup about settings left at their defaults.
- **Config format.** Traefik's two configs are TOML (`traefik.toml`,
  `traefik-dynamic.toml`), not the YAML of §5: Traefik reads both alike, and
  TOML lets `run.py`'s tests parse the rendered files with the standard
  library.

Known differences, reported rather than hidden:

- **Backend connection reuse.** Sōzu reuses a backend connection only within the
  same client session; there is no pool shared between clients (#124). The others
  pool. This shows up most in the no-keep-alive scenario (S4).
- **Crypto libraries.** The TLS scenarios compare rustls + ring (Sōzu), OpenSSL
  (HAProxy, nginx) and Go's crypto (Traefik) as much as the proxies themselves.
  Sōzu built with `crypto-aws-lc-rs` can be added as an extra variant.
- **Single machine.** Client, proxy and backend share L3 cache and memory bandwidth,
  so absolute numbers are optimistic. Comparisons between proxies stay fair; the
  two-machine runs in phase 2 address this.
- **Packaging.** The other proxies run in containers (`--network host`, no limits
  beyond `--cpuset-cpus`) and Sōzu does not; one S1 sweep of Sōzu in a container
  measures the difference, which is treated as negligible if it stays within
  the 10% repetition spread of §6.
- **Sōzu's own headers.** Sōzu adds a `Sozu-Id` header to every request and
  response and an `X-Request-Id` to every request; it can rename `Sozu-Id`
  but not drop either (found in milestone 5). HAProxy adds neither.
- **Response headers of nginx and Traefik.** Both add a `Date` header,
  which the backend does not send, and nginx a `Connection: keep-alive`;
  neither can be told not to (found in milestone 6).
- **Traefik's runtime.** `GOMAXPROCS=1` lets one OS thread run Go code at a
  time; it does not make Traefik a single-threaded event loop like Sōzu's
  worker, HAProxy's thread or nginx's worker. Go's scheduler multiplexes
  one goroutine per connection on that thread, its garbage collector takes
  part of it, and the runtime keeps other threads (the scheduler's monitor,
  threads blocked in system calls), all on the proxy CPU and all counted in
  its CPU.
- **Traefik's timeouts.** Go's deadlines bound a whole request or response,
  not the time between two reads or writes: Traefik's 10 s read timeout
  covers the whole request, the backend's 30 s only its response headers,
  and nothing bounds the time between two writes to the client or two
  reads of the backend's body. An idle backend connection is closed after
  90 s (Traefik's default `idleConnTimeout`). None of this is reached by a
  run that goes well.
- **nginx's master.** It shares the proxy CPU with the worker but is not
  sampled: idle, it only handles signals. Its memory is not in the
  proxy's RSS either.
- **Listen backlog.** Sōzu's is 1024, fixed in its code; nginx's 511, its
  default; HAProxy's and Traefik's the kernel's `somaxconn` (4096 by
  default since Linux 5.4). It matters only when connections are opened in bursts,
  as in S2, which decides whether to align the configurable ones (found in
  milestone 6).
- **Accepts per wake-up.** Of the same kind, and for S2 to decide with the
  backlog: Sōzu accepts until its listen queue is empty, HAProxy up to
  `tune.maxaccept` connections (4 by default) and Traefik's accept loop until
  the queue is empty, but nginx one connection per event-loop wake-up
  (`multi_accept off`, its default; `multi_accept on` in `events` would
  drain the queue). Left at nginx's default in milestone 6.

Every version, image digest and a hash of every config file are recorded with the
results.

## 4. Scenarios (phase 1)

| # | Scenario | What varies | Fixed |
|---|---|---|---|
| S1 | **Rate sweep** (the main curve) | Rate, in steps, until the achieved rate falls below 99% of the target or p99 exceeds 10× the baseline | 64 connections, 1 KiB body, keep-alive |
| S2 | Connection count | 16 / 256 / 4,096 / 16,384 connections | Moderate rate (about half of S1's knee), 1 KiB |
| S3 | Response size | 0 B / 1 KiB / 100 KiB / 1 MiB | Moderate rate, 64 connections |
| S4 | No keep-alive | Rate sweep with `--disable-keepalive` | 1 KiB |
| S5 | HTTPS, kept-alive | S1 over TLS 1.3 | ECDSA P-256 |
| S6 | HTTPS, full handshake per request | Rate sweep with `--disable-keepalive` over TLS | ECDSA P-256 |

The S1 step sizes are set from a first coarse pass per proxy, then refined around
the knee.

**S1-W, S1 with N Sōzu workers.** The same rate sweep with Sōzu running one
worker per proxy core (`run.py --proxy-cores N`), each worker pinned alone to
its core, the main process on the OS CPUs, and the backend and client given
cores enough not to be the bottleneck. The first layout is a 16-core Ryzen 9
9950X (two CCDs, cores 0–7 and 8–15): four workers on cores 1–4, a 3-thread
backend on 5–7, oha with 6 worker threads alone on the second CCD's 8–13, and
the OS on 0, 14 and 15 (`setup-host.sh --bench-cores 13`; `run.py
--proxy-cores 4 --backend-cores 3 --client-cores 6`). The baseline runs at
the same split. The proxy's CPU is the sum over the workers (CPU per request
stays comparable with one worker), with the busiest worker's beside it.
HAProxy (`nbthread`), nginx (`worker_processes`) and Traefik (`GOMAXPROCS`)
on several cores come later: their configs stay single-threaded, and
`run.py` refuses `--proxy-cores` above 1 for them.

Not measured yet: how the client connections spread over the workers. On a
cold start each worker binds its own listener with `SO_REUSEPORT` (`run.py`
waits until all N listen before the first step), and the kernel assigns each
connection to a listener by hashing its 4-tuple at SYN time, not by worker
load. The spread is therefore fixed per connection for a whole step and
changes only with the client's source ports: four workers need not get 16 of
the 64 connections each, and an uneven spread caps the sweep at the busiest
worker's knee, which `proxy_cpu_percent_max` only hints at (a traced run's
`trace_workers.csv` shows the requests' spread). `sozu
metrics get --workers` (per-worker connection counts) or `ss -tnp` on the
listen port during a step are the planned ways to record it; that is
deferred.

For every step:

- one 70 s run, of which the first 10 s are warm-up: their rows are dropped and
  the remaining 60 s are measured; repeated 3 times;
- the order of the proxies is shuffled between repetitions, so heat and background
  noise don't always fall on the same one;
- the oha invocation is
  `oha -z 70s -w -c <conns> -q <rate> --latency-correction --worker-threads <client CPUs> --no-tui --output-format csv [--disable-keepalive] [--connect-to ...] <url>`,
  in a container started with `--ulimit nofile=17408:17408` (enough for S2's
  16,384 connections whatever dockerd's own limit);
  `-w` (`--wait-ongoing-requests-after-deadline`) lets the requests still in
  flight at 70 s finish, so oha does not abort them and they do not land in the
  failure shortfall.

Plotted per step: the median of the 3 repetitions, with min and max as error
bars.

Recorded per step: p50 / p90 / p99 / p99.9 / max latency (`request-duration`),
time to first byte (`Response-delay`), target vs achieved rate, failed requests
(scheduled − rows, rate × 60 s scheduled) and non-200 responses, proxy CPU and
RSS sampled from `/proc`, client CPU (its container's cgroup `cpu.stat`, seconds
10 to 69), the busy share of every CPU over the same window (other host
processes are not kept off the measured cores), and oha's wait before the send
(`request-duration − Response-delay`, see §2).

TTFB is measured from the actual send, not the scheduled time, so unlike latency
it is not corrected for coordinated omission; it is reported as a secondary
metric.

## 5. Layout

```
bench/latency/
  PLAN.md              this file
  README.md            method, how to reproduce, known differences
  CLIENT.md            oha's behaviour and ceiling (milestone 3), the wrk2 cross-check (milestone 4)
  backend/             fixed-response server (own crate, not a workspace member)
  configs/
    sozu.toml
    haproxy.cfg
    nginx.conf
    traefik.toml       plus traefik-dynamic.toml for the route (TOML, not YAML: milestone 6, §3)
  images.lock          pinned image digests for HAProxy, nginx, Traefik and oha; local images by id
  run.py               start the stack, pin CPUs, run the sweeps, stop; writes results/<run-id>/
  analyze.py           aggregate into CSV and charts
  results/             gitignored, except an example summary (results/example/)
```

`run.py` and `analyze.py` use only the Python standard library and are run with
`python3 -I`. The plan allowed `analyze.py` one plotting dependency; it needs
none: it writes its charts as SVG itself (decided in milestone 7, so that it
runs wherever `run.py` does).

## 6. Validity checks (built into `run.py`)

A step is marked **invalid** and excluded from the curves when any of these fails:

- **Client headroom:** client CPU under 70% of its cpuset (3 cores, so 210% of
  one core), and achieved rate ≥ 99% of the target (rows in the measured window
  / 60 s). Client CPU is the oha container's cgroup `cpu.stat` over seconds 10
  to 69; a step whose client CPU could not be measured fails the check. A
  failed check marks the step invalid in its `step.json`; it does not stop the
  run.
- **Backend headroom:** the baseline's knee rate must be above every proxy's knee
  at the same settings.
- **Correctness:** every row has the expected `status` and `bytes` (csv columns),
  the warm-up's rows included. Failed requests, which have no row, are caught
  by the achieved-rate check. The smoke test also requires a shortfall of
  zero.
- **Sample count:** p99.9 is reported only when the step has at least 100,000
  measured requests. `analyze.py` applies the same rule to every percentile
  above p99, at least 100 measured requests above it (n × (1 − p) ≥ 100), so
  p99.99 needs 1,000,000 (milestone 7). Percentiles are nearest rank, exact,
  over every measured row ([`README.md`](README.md#analysing-a-run)).

Steps run with Sōzu's latency trace (`run.py --trace`,
[`README.md`](README.md#sōzus-latency-trace)) are diagnostic and never on
the curves; they add their own checks (the dump, page faults, record counts).

A step is shown **with a warning** when the spread of its p99 between the 3
repetitions, (max − min) / median, is over 10%. `analyze.py` computes the
spread of every percentile and lists those over 10%; the warning is p99's.

## 7. Milestones

Each milestone is one reviewable change with its own exit criterion. Milestones
1–4 involve no proxy: they validate the measurement chain first, because if oha
behaves differently from what §2 and §4 assume, the scenarios and checks change
before any proxy config is written.

1. **Backend.** The fixed-response server in `backend/` (§3).
   *Done when* each endpoint returns the expected status, headers and body size,
   and a short oha run against it shows it is not the limit.
2. **`run.py` skeleton, baseline only.** Read the SMT sibling pairs from `lscpu -e`,
   check the governor and boost state, record the environment, start and stop the
   backend, run one oha step and write `results/<run-id>/`.
   *Done when* one baseline step produces a complete result directory.
3. **Client.** Confirm the pinned oha's csv header is `request-start`, …,
   `Response-delay`, `request-duration`, `bytes`, `status`, as §2 and §4 assume.
   Check the failure accounting (scheduled − rows, with `-w`) on a run pushed past
   the backend's capacity. Measure oha's ceiling against the backend directly.
   Add the client-headroom checks of §6.
   *Done when* the ceiling is known and every assumption about oha is confirmed,
   or this plan is corrected. Done: [`CLIENT.md`](CLIENT.md); §2, §4 and §6
   carry the corrections.
4. **wrk2 cross-check.** One S1 sweep on the baseline with wrk2.
   *Done when* p50 and p99 agree with oha within 10%.
   Status: done on 2026-11-17, with the criterion changed by the user. wrk2
   resolves latency to ±1 ms only (its README and its millisecond timers),
   so at sub-millisecond latency its corrected p50 cannot agree with oha's
   within 10%; the cross-check became a comparison of the tails instead
   ([`CLIENT.md`](CLIENT.md#sweep-results-2026-11-17)). wrk2 shows the same
   random 10–16 ms stalls as oha at 100,000 req/s, so they are not oha's.
   Its support in `run.py` was removed on 2026-11-19 (§2).
5. **Sōzu and HAProxy over HTTP.** Their configs, `images.lock` with the HAProxy
   image, and the smoke test: one low-rate step per proxy that checks status codes
   and body sizes. Two proxies settle the harness before it is repeated four times.
   *Done when* both pass the smoke test.
   Status: done on 2026-11-19 (`run.py --smoke`, [`README.md`](README.md#proxies-and-the-smoke-test)).
   The smoke test is one 5 s step per endpoint at 100 req/s for the
   baseline and each proxy, and runs on any CPU governor: it is a
   functional check, never a measurement. Steps also record the proxy's CPU
   and RSS.
6. **nginx and Traefik over HTTP.** Their configs and image pins.
   *Done when* all four pass the smoke test.
   Status: done on 2026-11-19 (`run.py --smoke --proxy sozu haproxy nginx
   traefik`, [`README.md`](README.md#proxies-and-the-smoke-test)); the
   decisions it took are in §3.
7. **`analyze.py`.** Drop the warm-up rows, compute the percentiles, take the
   median of the 3 repetitions with min and max, apply the spread warning and the
   p99.9 sample threshold of §6. It only needs result directories, so it can be
   built from those of milestones 2–3, alongside milestones 5–6.
   *Done when* it turns a result directory into the summary CSV and the charts.
   Status: done on 2026-11-19 ([`README.md`](README.md#analysing-a-run)), from
   the result directories of milestones 3 to 6. Milestone 4's runs and the
   isolated-host baseline had lost their csv (`compare.py` deletes it once
   summarised), so `analyze.py` also reads `compare.json`, which has the
   percentiles but no mean or client wait. Charts: p50, p99 and p99.9 against
   the rate, and the percentile spectrum at every rate.
8. **S1 for all four proxies plus the baseline.** First real curves. Review the
   method together before going further.
9. **S2–S4.**
10. **Report on HTTP.** Charts (p99 vs rate per proxy, percentile spectrum at a few
    rates) and a write-up of the method, usable as a reply on #34.
11. **TLS.** One ECDSA P-256 certificate shared by all four proxies, TLS 1.3 only,
    resumption off (§3), checked with an `openssl s_client -sess_out` / `-sess_in`
    pair per proxy. Then S5–S6, added to the report. #34 does not ask for TLS, so
    the HTTP report does not wait for it; it stays in phase 1 because phase 2's
    HTTP/2 is negotiated over TLS (ALPN).
    *Done when* every proxy refuses resumption and S5–S6 are in the report.
12. **Later phases:**
   - HTTP/2 on the client side (`--http2`), then backend H2;
   - scaling with more workers / threads (Sōzu's first step is §4's S1-W; the
     other proxies' multi-core configs, and the connection spread, come later);
   - two machines, on the `sozu-bench` CI runners;
   - an optional CI job that flags regressions;
   - Envoy and Caddy.
