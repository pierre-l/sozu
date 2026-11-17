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
| Load generator | **oha** (`hatoo/oha`, v1.17.0 at the time of writing), with wrk2 used once as a cross-check |
| Packaging | HAProxy, nginx, Traefik and the oha client in **digest-pinned Docker containers** (`docker run --network host --cpuset-cpus`, digests in `images.lock`); Sōzu as a release build of the current branch, pinned the same way |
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
  `bytes`, `status`), so `analyze.py` can drop the warm-up and compute any
  percentile from the full distribution. Failed requests (connect refused, reset,
  timeout) get no row; they are counted as the shortfall between the scheduled
  requests and the rows in the measured window. `--output-format json` (fixed
  percentiles up to p99.99, status-code and error breakdowns) is used for the
  smoke test and the ceiling measurement.
- `--disable-keepalive` covers the no-keep-alive scenario; `--connect-to` maps a
  hostname to `127.0.0.1` so SNI works without editing `/etc/hosts`.

Caveats to handle:

- oha uses a slower internal path when `-q` is set, so its CPU cost per request is
  higher than wrk2's. Its ceiling on this machine must be measured first, against
  the backend directly, and the client checks in §6 enforce it on every step.
- A scheduled request can only leave when one of the `-c` connections is free, so
  `-c` needs headroom at high rates (the wait is counted as latency, but the
  achieved rate drops).
- oha has no warm-up option, and each `-c` connection is opened by its first
  request, so connection (and TLS) setup lands in the first requests of a run.
  A step is therefore one 70 s run whose first 10 s of rows are discarded (§4),
  not a separate warm-up process followed by a fresh measured one.

## 3. Test bed

Machine: AMD Ryzen 7 5800X3D (8 cores / 16 threads, one CCD, shared L3), 60 GiB RAM,
Linux 7.0. Everything runs over loopback.

| Component | CPUs |
|---|---|
| Proxy under test | 1 physical core |
| Backend | 2 physical cores |
| Client (oha) | 3 physical cores |
| OS and the runner | the remaining 2 cores |

- The SMT siblings of the proxy, backend and client cores stay idle. Sibling pairs
  are read from `lscpu -e` at startup, not hard-coded.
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
| Connection limits raised | `max_connections` | `maxconn` | `worker_connections` | defaults are high enough |
| Access logs | off | off | `access_log off` | off (default) |
| Backend keep-alive | per client session (see below) | `http-reuse safe` | `upstream keepalive` + `proxy_http_version 1.1` + empty `Connection` header | pooled by default |
| TLS | ECDSA P-256 certificate, TLS 1.3 only, same certificate for all |
| TLS session resumption | off: `send_tls13_tickets = 0` | `no-tls-tickets` + `tune.ssl.cachesize 0` | `ssl_session_tickets off` + `ssl_session_cache off` | `disableSessionTickets` TLS option (Traefik ≥ 3.4) |

Resumption is off so that S6 measures a full handshake on every connection:
oha shares one rustls client config, with its resumption cache, across all
connections, and the proxies' defaults differ (stateless tickets for HAProxy,
nginx and Traefik; a small stateful cache for Sōzu). Traefik is pinned to 3.4
or later, the first release with `disableSessionTickets`.

The configs follow each project's own tuning guidance and are published with
the results, so a mistuned proxy can be spotted and corrected.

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

For every step:

- one 70 s run, of which the first 10 s are warm-up: their rows are dropped and
  the remaining 60 s are measured; repeated 3 times;
- the order of the proxies is shuffled between repetitions, so heat and background
  noise don't always fall on the same one;
- the oha invocation is
  `oha -z 70s -w -c <conns> -q <rate> --latency-correction --no-tui --output-format csv [--disable-keepalive] [--connect-to ...] <url>`;
  `-w` (`--wait-ongoing-requests-after-deadline`) lets the requests still in
  flight at 70 s finish, so oha does not abort them and they do not land in the
  failure shortfall.

Plotted per step: the median of the 3 repetitions, with min and max as error
bars.

Recorded per step: p50 / p90 / p99 / p99.9 / max latency (`request-duration`),
time to first byte (`Response-delay`), target vs achieved rate, failed requests
(scheduled − rows, rate × 60 s scheduled) and non-200 responses, proxy CPU and
RSS sampled from `/proc`, client CPU.

TTFB is measured from the actual send, not the scheduled time, so unlike latency
it is not corrected for coordinated omission; it is reported as a secondary
metric.

## 5. Layout

```
bench/latency/
  PLAN.md              this file
  README.md            method, how to reproduce, known differences
  backend/             fixed-response server (own crate, not a workspace member)
  configs/
    sozu.toml
    haproxy.cfg
    nginx.conf
    traefik.yml        plus dynamic config for routes
  images.lock          pinned image digests for HAProxy, nginx, Traefik and oha
  run.py               start the stack, pin CPUs, run the sweeps, stop; writes results/<run-id>/
  analyze.py           aggregate into CSV and charts
  results/             gitignored, except an example summary
```

`run.py` and `analyze.py` use only the Python standard library (charts may need one
plotting dependency, kept out of `run.py`) and are run with `python3 -I`.

## 6. Validity checks (built into `run.py`)

A step is marked **invalid** and excluded from the curves when any of these fails:

- **Client headroom:** client CPU under 70% of its cpuset (3 cores, so 210% of
  one core), and achieved rate ≥ 99% of the target.
- **Backend headroom:** the baseline's knee rate must be above every proxy's knee
  at the same settings.
- **Correctness:** every row has the expected `status` and `bytes` (csv columns).
  Failed requests, which have no row, are caught by the achieved-rate check.
- **Sample count:** p99.9 is reported only when the step has at least 100,000
  measured requests.

A step is shown **with a warning** when the spread of its p99 between the 3
repetitions, (max − min) / median, is over 10%.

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
   or this plan is corrected.
4. **wrk2 cross-check.** One S1 sweep on the baseline with wrk2.
   *Done when* p50 and p99 agree with oha within 10%.
5. **Sōzu and HAProxy over HTTP.** Their configs, `images.lock` with the HAProxy
   image, and the smoke test: one low-rate step per proxy that checks status codes
   and body sizes. Two proxies settle the harness before it is repeated four times.
   *Done when* both pass the smoke test.
6. **nginx and Traefik over HTTP.** Their configs and image pins.
   *Done when* all four pass the smoke test.
7. **`analyze.py`.** Drop the warm-up rows, compute the percentiles, take the
   median of the 3 repetitions with min and max, apply the spread warning and the
   p99.9 sample threshold of §6. It only needs result directories, so it can be
   built from those of milestones 2–3, alongside milestones 5–6.
   *Done when* it turns a result directory into the summary CSV and the charts.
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
   - scaling with more workers / threads;
   - two machines, on the `sozu-bench` CI runners;
   - an optional CI job that flags regressions;
   - Envoy and Caddy.
