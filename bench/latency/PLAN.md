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
| Packaging | HAProxy, nginx and Traefik in **digest-pinned containers** (`--network host --cpuset-cpus`); Sōzu as a release build of the current branch, pinned the same way |
| Location | `bench/latency/` in this repo |
| Proxies compared | Sōzu, HAProxy, nginx, Traefik, and a direct-to-backend baseline |

### Why oha

- `-q <rate> --latency-correction` sends requests on a fixed schedule and measures
  each one from when it was *scheduled*, which corrects for coordinated omission.
- One tool covers HTTP/1.1 and HTTP/2 (`--http2`, `-p`), so phase 2 numbers stay
  comparable with phase 1.
- `--output-format json` reports latency and time-to-first-byte percentiles up to
  p99.99, plus status-code and error breakdowns. `--output-format csv` writes one
  line per request if full histograms are ever needed.
- `--disable-keepalive` covers the no-keep-alive scenario; `--connect-to` maps a
  hostname to `127.0.0.1` so SNI works without editing `/etc/hosts`.

Caveats to handle:

- oha uses a slower internal path when `-q` is set, so its CPU cost per request is
  higher than wrk2's. Its ceiling on this machine must be measured first, against
  the backend directly, and the client checks in §6 enforce it on every step.
- A scheduled request can only leave when one of the `-c` connections is free, so
  `-c` needs headroom at high rates (the wait is counted as latency, but the
  achieved rate drops).
- Percentiles are a fixed set rather than a full HdrHistogram; that is enough for
  the charts.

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

### Making the proxies comparable

| Setting | Sōzu | HAProxy | nginx | Traefik |
|---|---|---|---|---|
| One worker | `worker_count = 1` | `nbthread 1` | `worker_processes 1` | `GOMAXPROCS=1` |
| Connection limits raised | `max_connections` | `maxconn` | `worker_connections` | defaults are high enough |
| Access logs | off | off | `access_log off` | off (default) |
| Backend keep-alive | per client session (see below) | `http-reuse safe` | `upstream keepalive` + `proxy_http_version 1.1` + empty `Connection` header | pooled by default |
| TLS | ECDSA P-256 certificate, TLS 1.3 only, same certificate for all |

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

Every version, image digest and a hash of every config file are recorded with the
results.

## 4. Scenarios (phase 1)

| # | Scenario | What varies | Fixed |
|---|---|---|---|
| S1 | **Rate sweep** (the main curve) | Rate, in steps, until errors appear or p99 exceeds 10× the baseline | 64 connections, 1 KiB body, keep-alive |
| S2 | Connection count | 16 / 256 / 4,096 / 16,384 connections | Moderate rate (about half of S1's knee), 1 KiB |
| S3 | Response size | 0 B / 1 KiB / 100 KiB / 1 MiB | Moderate rate, 64 connections |
| S4 | No keep-alive | Rate sweep with `--disable-keepalive` | 1 KiB |
| S5 | HTTPS, kept-alive | S1 over TLS 1.3 | ECDSA P-256 |
| S6 | HTTPS, new handshake per request | Rate sweep with `--disable-keepalive` over TLS | ECDSA P-256 |

The S1 step sizes are set from a first coarse pass per proxy, then refined around
the knee.

For every step:

- 10 s warm-up (discarded), then 60 s measured, repeated 3 times;
- the order of the proxies is shuffled between repetitions, so heat and background
  noise don't always fall on the same one;
- the oha invocation is
  `oha -z 60s -c <conns> -q <rate> --latency-correction --no-tui --output-format json [--disable-keepalive] [--connect-to ...] <url>`.

Recorded per step: p50 / p90 / p99 / p99.9 / max latency, time to first byte,
target vs achieved rate, errors and non-200 responses, proxy CPU and RSS sampled
from `/proc`, client CPU.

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
plotting dependency, kept out of `run.py`) and are run with `python3 -I`, like the
existing CI scripts.

## 6. Validity checks (built into `run.py`)

A step is marked **invalid** and excluded from the curves when any of these fails:

- **Client headroom:** client CPU under 70%, and achieved rate ≥ 99% of the target.
- **Backend headroom:** the direct-to-backend baseline must sustain a higher rate
  than any proxy at the same settings.
- **Correctness:** every response has the expected status and body size (from oha's
  status-code and size statistics).
- **Sample count:** p99.9 is reported only when the step has at least 100,000
  measured requests.

A step is shown **with a warning** when the spread between its 3 repetitions is
over 10%.

## 7. Milestones

1. **Setup.** Backend server, the four proxy configs, `images.lock`, and a smoke
   test: one low-rate step per proxy that checks status codes and body sizes.
   Measure oha's ceiling against the backend directly. Cross-check one S1 sweep on
   the baseline with wrk2; p50 and p99 should agree within 10%.
2. **S1 for all four proxies plus the baseline.** First real curves. Review the
   method together before going further.
3. **S2–S4**, then **S5–S6**.
4. **Report.** Charts (p99 vs rate per proxy, percentile spectrum at a few rates)
   and a write-up of the method, usable as a reply on #34.
5. **Later phases:**
   - HTTP/2 on the client side (`--http2`), then backend H2;
   - scaling with more workers / threads;
   - two machines, on the `sozu-bench` CI runners;
   - an optional CI job that flags regressions;
   - Envoy and Caddy.

## 8. Risks

| Risk | Mitigation |
|---|---|
| oha's client cost limits the reachable rate | Measure its ceiling first; give it 3 cores; client checks in §6 |
| Results depend on proxy tuning we get wrong | Configs reviewed against each project's own tuning guidance; configs published with results |
| Single-machine contention | Strict CPU pinning, idle SMT siblings; two-machine runs later |
| Noise between runs | 3 repetitions, shuffled order, warning above 10% spread |
| Container overhead | `--network host` and no CPU limits beyond `--cpuset-cpus`; Sōzu-in-container can be run once to confirm the difference is negligible |
