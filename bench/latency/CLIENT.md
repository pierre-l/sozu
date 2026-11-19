# Client measurements (milestones 3 and 4)

What milestone 3 of [`PLAN.md`](PLAN.md) found out about oha 1.17.0 (the image
pinned in [`images.lock`](images.lock)) on the test bed of PLAN.md §3, and
what changed because of it; then what is known since about oha's
[result-list stalls](#result-list-stalls-after-milestone-3), and
[milestone 4](#milestone-4-wrk2-cross-check), the comparison with wrk2.
Milestone 3 was measured on 2026-11-17: Ryzen 7 5800X3D, Linux 7.0,
governor `performance` on every CPU, boost off, branch `bench/http-latency` at
`96696b68` plus this milestone's uncommitted `run.py`. The desktop session was
running and nothing kept other processes off the measured cores (that takes
root); see [Noise](#noise).

Result directories cited below are under `results/` (gitignored, kept on the
test bed, not committed). `results/20261117-m3-client-experiments/` holds the
failure-accounting runs, the ad hoc scripts that ran them and computed the
percentiles here (`scripts/`, not part of the benchmark), and their report on
the sweep (`sweep1-report.txt`).

## Summary

- The csv header and its meaning are as PLAN.md §2 assumes; `run.py` now
  checks the header on every step.
- The failure accounting holds: every failure and every request oha never sent
  is missing from the rows, and `scheduled − rows` counts both.
- **oha's ceiling with the plan's split (backend 2 cores, client 3) is about
  120,000 req/s for /1kib at 64 connections**, set by the client-CPU check of
  §6 (70% of 3 CPUs). It fails first at 125,000 req/s (217%). Above that, oha
  keeps up with the schedule up to 175,000 req/s, and at 200,000 it achieves
  199,076 req/s (99.5%, so the achieved-rate check still passes) with the
  client at 289% and the backend at 186% of its 200%. Latency is then oha's
  own backlog (p50 364 ms).
- oha's `--worker-threads` defaults to the host's 8 physical cores whatever
  the cpuset. `run.py` now passes 3, the client's CPU count: closed-loop
  throughput goes from 167,000 to 210,000 req/s, and p99 from 6.1 ms to 0.47 ms.
  Milestone 1's closed-loop "oha ceiling" of about 176,000 req/s came from this.
  In the open loop the benchmark runs, the gain is smaller: at 100,000 req/s
  the median is about 30% lower, p99 does not change beyond noise, and oha uses
  about 7% more CPU, which brings the client-CPU check's failure a little lower.
- The gap between open-loop and closed-loop latency comes from how oha
  schedules `-q` requests: it releases them in batches, one per millisecond.
  About half of the median at 100,000 req/s is the batch waiting inside oha
  before it is sent; the other half is TTFB, the batch queueing at the target
  and in oha's receive path. Matching `--worker-threads` to the cpuset lowers
  the median; more connections or several oha processes barely change the median.
- oha stalls for 10 to 100 ms each time its in-memory list of results doubles
  past 2^21, 2^22 and 2^23 entries. In a 70 s step this sets p99.9 at 100,000
  req/s (42.7 ms, where TTFB's p99.9 is 3.7 ms); at 50,000 the stall (21 ms)
  only reaches the top 0.03%. Corrected since: the doubling stall is real but
  intermittent, and 42.7 ms was a run where it hit; the usual p99.9 at
  100,000 req/s is 7 to 11 ms, set by 10 to 16 ms stalls of another, unknown
  origin ([Result-list stalls](#result-list-stalls-after-milestone-3)).
- The oha container's open-files limit is high enough on this test bed (2^31,
  dockerd's own), but would be a soft 1024 under a dockerd unit without
  `LimitNOFILE`. `run.py` now sets `--ulimit nofile=17408:17408`, enough for
  S2's 16,384 connections, and records the limit oha actually got.

## The csv

Checked against the pinned image (every step of every run since milestone 2
starts with it) and against oha 1.17.0's source (`print_csv` in
`src/printer.rs`, `work_until_with_qps_latency_correction` in `src/client.rs`):

```
request-start,DNS,DNS+dialup,Response-delay,request-duration,bytes,status
```

- One row per successful request, sorted by `request-start`.
- `request-start` is when the request was actually sent, in seconds since
  oha's start, not when it was scheduled. Under backlog a request scheduled in
  the warm-up can therefore be counted in the measured window, which makes the
  shortfall slightly negative (−52 and −56 at 150,000 and 175,000 req/s).
- `request-duration` runs from the release time oha stamped the request with
  (see [Batches](#batches)) to the end of the response, with
  `--latency-correction`; `Response-delay` runs from the actual send to the
  first byte. So `request-duration − Response-delay` is oha's wait before the
  send, plus the body's transfer after the first byte (negligible at 1 KiB).

## Failure accounting

Two runs of 20 s each, `-w -c 64 --worker-threads 3`, oha on CPUs 4–6, each
once with csv and once with json output (`f1/` and `f2/`, by `scripts/gap.py`
and `scripts/f2.py`):

| Run | Scheduled | csv rows | json | `scheduled − rows` |
|---|---|---|---|---|
| Past the backend's capacity: backend on 1 core (`taskset -c 2 --threads 1`), `-q 150000` | 3,000,000 | 2,104,342 (105,214 req/s) | 2,110,991 successes, **no error** | 895,715 |
| Backend killed 8 s into `-q 20000` | 400,000 | 159,847, the last at 7.99 s | 159,814 successes, 240,180 errors (240,140 `Connection refused`) | 240,153 |

- Requests that fail get no row and are counted as errors by oha.
- When the target cannot keep up, the backlog waits in oha (latency up to 6 s
  there), and with `-w` whatever is still waiting at the deadline is dropped:
  neither a row nor an error. Only the shortfall shows these requests. So the
  plan's accounting (§2, §4) is right and the achieved-rate check is needed;
  oha's own error count would not see them.
- 57 rows had a `request-start` just past 20 s (sent after the deadline from
  the backlog); `run.py` counts rows after the window apart.

## Ceiling: baseline sweep with run.py

```bash
python3 -I run.py --rate 25000 50000 100000 125000 150000 175000 200000 \
  --backend-bin backend/target/release/latency-backend
```

`results/20261117T011402Z-96696b68-dirty`: /1kib, 64 connections, 70 s steps
with a 10 s warm-up, backend on CPUs 2–3 (2 threads), oha on 4–6
(`--worker-threads 3`). CPU is in percent of one CPU, averaged over seconds
10 to 69; latency over the rows sent in [10 s, 70 s), computed ad hoc for this
note (not by `analyze.py`):

| Target req/s | Achieved | Shortfall | Client CPU (limit 210) | Backend CPU (of 200) | Latency p50 / p99 / p99.9 (ms) | TTFB p50 / p99 (ms) | Wait before the send p50 / p99 (ms) | First failing check |
|---|---|---|---|---|---|---|---|---|
| 25,000 | 25,000 | 0 | 47.1 | 25.7 | 0.144 / 0.610 / 2.51 | 0.088 / 0.470 | 0.060 / 0.202 | none |
| 50,000 | 50,000 | 0 | 83.0 | 49.6 | 0.260 / 1.04 / 2.83 | 0.167 / 0.761 | 0.104 / 0.430 | none |
| 100,000 | 99,996 | 239 | 153.6 | 95.5 | 0.519 / 4.34 / 42.7 | 0.260 / 1.05 | 0.252 / 3.11 | none |
| 125,000 | 125,000 | 30 | **217.0** | 122.3 | 0.988 / 35.8 / 61.3 | 0.298 / 3.31 | 0.669 / 35.3 | client CPU |
| 150,000 | 150,001 | −52 | **234.4** | 141.1 | 0.974 / 72.9 / 104 | 0.289 / 3.28 | 0.676 / 72.5 | client CPU |
| 175,000 | 175,001 | −56 | **260.3** | 164.2 | 1.31 / 218 / 280 | 0.297 / 0.828 | 0.981 / 217 | client CPU |
| 200,000 | 199,076 | 55,431 | **289.4** | 185.9 | 364 / 580 / 592 | 0.313 / 0.626 | 363 / 580 | client CPU (achieved rate passes at 99.5%) |

Every row in every window was a `200` with 1,024 bytes. The csv is gzipped
after each step: 207 MB for the 200,000 req/s step instead of 691 MB raw, and
about 810 MB for the whole sweep.

- Client CPU grows about linearly, at about 15 µs per request (user about
  one third, system two thirds), so the 70% rule puts the valid ceiling near
  120,000 req/s. The latency agrees with the rule: from 125,000 req/s the wait
  before the send dominates p90 and above, while TTFB's median stays flat.
- At 200,000 req/s both the client (96% of its 3 CPUs) and the backend (93% of
  its 2) are close to saturation, so this split has no client headroom there,
  and the backend little. The backend-headroom check of §6 compares knees,
  which needs the proxies (milestone 8).

## Batches

oha's `-q` scheduler (`work_until_with_qps_latency_correction`) is one task
that calls `tokio::time::sleep_until(start + i / rate)` for each request i and
then sends `Instant::now()` down a channel to the connection tasks. Tokio's
timer rounds every deadline up to the next millisecond
(`TimeSource::deadline_to_tick` in tokio 1.54.1, oha's version), so at rate R
about R/1000 requests are released together, all stamped with the time they
were released rather than their ideal slot. Reconstructing the release stamps
from the 100,000 req/s step (`request-start − (request-duration −
Response-delay)`, seconds 10 to 20): 43% fall in one 100 µs slice of the
millisecond, 22% of the milliseconds release nothing, and a release holds a
median of 100 requests and at most 296 (3 ms worth).

Each batch then waits for oha's own 3 threads to send it: about 15 µs of
client CPU per request, so 100 requests take about 0.5 ms of the 3 threads,
and the median request waits about half of that. This matches the measured
median wait before the send, 0.25 ms at 100,000 req/s. The batch also arrives
at the target at once, which raises TTFB (0.05 ms at 1,000 req/s, 0.26 ms at
100,000).

Open-loop against closed-loop on the backend, 15 s runs, oha on CPUs 4–6,
backend on 2–3, rows from 3 s to 15 s (`scripts/gap.py` and `scripts/split.py`;
their csv files were not kept):

| Run | Rate | Client CPU | Latency p50 / p99 (ms) | TTFB p50 (ms) | Wait before the send p50 (ms) |
|---|---|---|---|---|---|
| closed loop (no `-q`), default 8 threads | 167,261 | 270 | 0.120 / 6.12 | 0.120 | 0 |
| closed loop, `--worker-threads 3` | 210,383 (backend-bound, backend 188%) | 289 | 0.283 / 0.472 | 0.283 | 0 |
| `-q 1000`, 8 threads | 1,000 | 6 | 0.052 / 0.099 | 0.048 | 0.004 |
| `-q 10000`, 8 threads | 10,000 | 24 | 0.080 / 0.232 | 0.050 | 0.031 |
| `-q 50000`, 8 threads | 50,003 | 78 | 0.283 / 0.864 | 0.182 | 0.108 |
| `-q 100000`, 8 threads | 100,003 | 145 | 0.705 / 3.27 | 0.315 | 0.338 |
| `-q 100000`, `--worker-threads 3` | 99,999 | 152 | 0.511 / 2.26 | 0.252 | 0.241 |
| same, repeated | 100,004 | 170 | 0.605 / 32.1 | 0.283 | 0.305 |
| `-q 100000`, `--worker-threads 2` | 99,997 | 159 | 0.989 / 21.8 | 0.404 | 0.553 |
| `-q 100000`, `-c 256`, 8 threads | 99,993 | 154 | 0.605 / 3.05 | 0.318 | 0.257 |
| `-q 100000`, `-c 256`, `--worker-threads 3` | 100,005 | 148 | 0.515 / 1.93 | 0.275 | 0.231 |
| 3 oha containers, one per CPU, each `-q 33333 -c 21 --worker-threads 1` | 100,000 | 176 | 0.51–0.62 / 8.0–11.4 | 0.24–0.28 | 0.26–0.30 |
| `-q 100000` without `--latency-correction`, 8 threads | 99,997 | 143 | 0.307 / 1.13 (from the send) | 0.307 | — |

So:

- The open-loop/closed-loop comparison of milestone 1 (0.77 ms against 0.13 ms)
  set two different things against each other. Closed loop keeps exactly 64
  requests in flight and sends each one the moment the last one returns, so its
  latency is 64 / throughput (0.28 ms at 210,000 req/s with 3 threads). At low
  rates the open loop is faster than that (0.05 ms at 1,000 req/s), and its
  latency grows with the rate because the batches grow.
- The wait before the send (half of the median at 100,000 req/s) is client
  side: it depends on oha's CPU per request and on the batch size, not on the
  target, so it adds about the same to every proxy at a given rate. The TTFB
  part is real queueing at the target, but of a millisecond batch, so it
  depends on how fast each proxy drains a burst. Comparisons between proxies
  at the same rate stay fair; absolute numbers at high rates are those of
  bursty arrivals.
- `--worker-threads 3` lowers the median and costs CPU, but does not help the
  tail. The single pair above (p99 3.27 against 2.26 ms) did not hold up: its
  repetition had p99 32.1 ms. Three alternating pairs at `-q 100000`, 15 s
  each, rows from 3 s to 15 s (`results/20261117-m3-client-experiments/wt-recheck`,
  csv files kept, `stats.txt`), give:

  | Threads | Client CPU (%) | Latency p50 (ms) | Latency p99 (ms) | TTFB p99 (ms) |
  |---|---|---|---|---|
  | 8 (default) | 158, 158, 159 | 0.918, 0.867, 0.865 | 4.85, 4.50, 4.15 | 1.65, 1.55, 1.49 |
  | 3 | 171, 169, 171 | 0.613, 0.604, 0.609 | 3.70, 3.92, 6.57 | 2.02, 2.52, 2.23 |

  An independent rerun found the same (p50 0.87–0.94 against 0.63–0.64 ms,
  p99 4.0–5.2 against 4.8–5.3 ms, CPU 157–162% against 171–175%). So 3 threads
  take about 30% off the median (the wait before the send: 0.43–0.47 against
  0.30–0.31 ms), leave p99 where it was within noise, and cost about 7% more
  client CPU at a given rate. That cost moves the rate at which the 210%
  check fails a little lower; the sweep below ran with 3 threads, and no sweep
  with 8 was made. `run.py` keeps 3 for the median and for the closed-loop
  throughput; 2 threads are too few.
  More connections help a little at p99 only, since the wait is for oha's CPU,
  not for a free connection. Splitting the client into three processes does not
  help. No other oha 1.17.0 option changes the scheduling.
- Milestone 4 (wrk2, which paces each connection on its own schedule) tells
  how much of the latency at a given rate is due to the batches.

## Stalls at powers of two

oha keeps every successful result in one `Vec<RequestResult>` until the end
(`ResultData::push` in `src/result_data.rs`), and its 3 threads do not keep up
while that `Vec` is reallocated. In the steps of the sweep that pass the checks (up to
100,000 req/s), every 100 ms slot holding a request over 10 ms sits just after
the success count crossed 2^21 (2.1 M), 2^22 (4.2 M) or 2^23 (8.4 M). Above
that the saturated client queues all the time, and large stalls also come
away from the doublings: at 125,000 req/s one of 65–66 ms at 45.3–45.5 s
(about 5.7 M results) is as large as the one after 2^23. The stalls after a
doubling (`sweep1-report.txt`):

| Rate | Count reached 2^21 / 2^22 / 2^23 at | Requests over 10 ms after a doubling |
|---|---|---|
| 50,000 | 41.9 s / — / — | 42.1 s (21 ms) |
| 100,000 | 21.0 s / 41.9 s / — | 21.1 s (12 ms); 42.1–42.6 s (up to 54 ms) |
| 125,000 | 16.8 s / 33.6 s / 67.1 s | 34.0 s (40 ms); 67.9–68.1 s (67 ms) |
| 150,000 | 14.0 s / 28.0 s / 55.9 s | 28.2–28.6 s (116 ms); 56.5–58.7 s (91 ms) |
| 175,000 | 12.0 s / 24.0 s / 47.9 s | 48.7–49.8 s (290 ms) |

From 100,000 req/s up, the wait before the send carries the whole stall and
TTFB does not move (p99.9 3.7 ms at 100,000 req/s). At 50,000 the 21 ms stall
shows in TTFB instead (its maximum is 21.1 ms, the wait's 3.8 ms): there the
requests caught by it were already sent, and their responses waited to be
read. One stall of about 50 ms at 100,000 req/s delays
around 10,000 requests, more than the 6,000 that make up the top 0.1% of a 60 s
window, so it sets p99.9 (42.7 ms) and part of p99. At 50,000 req/s the
21 ms stall delays about 1,000 requests, under the 3,000 of the top 0.1%, so
p99.9 (2.83 ms) is still the target's. It is client-side and much the same for
every proxy, but it hides the target's own p99.9 from somewhere between 50,000
and 100,000 req/s up. A 15 s run at 100,000 req/s showed one such stall too
(1.2 M results, so not at a power of two), with p99 32 ms where a repetition
had 2.3 ms; some stalls come from elsewhere, which host noise can explain.

## Noise

The step metadata records every CPU's busy share over the window. In the
sweep, the CPUs the runner leaves idle (the proxy's CPU 1, which has no work
in a baseline run, and the SMT siblings 9–14) were 3–13% busy, and the OS
CPUs 5–13%: desktop processes. On the client's CPUs, busy time was 1–11 points
above oha's own CPU, so other work also ran there. Load average went from 1.6
to 5.3 during the sweep (the benchmark's own threads count in it). TTFB's
p99.9 of about 3.3 ms in most steps, where p99 is under 1 ms, can come from
that too. Keeping other work off these cores takes `isolcpus` or systemd
`AllowedCPUs=`, both root.

## Result-list stalls (after milestone 3)

Established after milestone 3, on 2026-11-17, by the author with a patched
oha; not re-measured here.

- **The mechanism is confirmed in oha's source** (v1.17.0). With `-q` and
  `--no-tui`, one collector task (in `src/main.rs`) pushes every
  `RequestResult`, about 120 bytes, into `ResultData::success`, a
  `Vec<RequestResult>` (`src/result_data.rs`). When that `Vec` doubles, the
  copy runs on a runtime worker, which then sends nothing.
- **A patch reserves the `Vec` before the run starts**: exactly
  `floor(qps × duration) + 1` results for `-q`, the most the scheduler can
  release. With `--prefault-results`, opt-in, it also zeroes that memory up
  front, so the run takes no page fault on it (about 1.3 GB for 150,000 req/s
  over 70 s). The patch is commit `a77950e` on branch
  `perf/preallocate-results` of a local clone of `github.com/hatoo/oha`, on
  top of v1.17.0 (`4098f12`), and is not published. Its image,
  `oha-bench:prealloc`, was built with that repository's own Dockerfile. Its
  id is `sha256:b87ea08a6158…`. It is pinned in [`images.lock`](images.lock)
  as the `oha-prealloc` client, which `run.py` runs with
  `--prefault-results`.
  - The image was built before the commit was made, so it was checked
    against the commit. `docker buildx build`, run from `a77950e` with the
    Dockerfile's two base tags pinned (`--build-context` to the
    `rust:slim@sha256:cc9edbca…` and `fedora-minimal@sha256:1157143a…`
    digests that the build cache recorded), reused every cached layer. It
    wrote the same image id, `b87ea08a6158…`, so the image is exactly that
    commit.
- **An A/B test at 100,000 req/s** (1 KiB, 64 connections, `run.py`'s
  pinning). It had 5 stock runs (2 of them with the pinned published image),
  3 with the reservation only and 3 with the reservation and the
  pre-faulting:

  | Variant | p99.9 (ms) | max (ms) |
  |---|---|---|
  | stock | 7.6, 7.0, 9.4, 7.6, 11.1 | 13.2, 12.4, 13.8, 13.9, 39.1 |
  | reserve only | 11.5, 15.7, 8.2 | 19, 26, 16 |
  | reserve + `--prefault-results` | 8.3, 7.3, 6.6 | 14.2, 12.3, 11.9 |

  - The 39 ms stall came right after 4.03 Mi results (2^22). So the doubling
    stall is real but intermittent: one stock run in five hit it, and
    milestone 3's p99.9 of 42.7 ms was such a run.
  - No patched run stalled at 2^21 or 2^22.
  - Every variant shows stalls of 10 to 16 ms at random times, unrelated to
    the `Vec`. They bound p99.9 at about 7 to 9 ms.
  - During these runs, the SMT siblings of the client and backend cores,
    which `run.py` leaves idle, were 27 to 31% busy (desktop session, load
    average 4 to 9). Host noise is therefore the main suspect for the random
    stalls, but that is not proven.
  - Reserve-only looking worse than stock is not trusted: 3 runs, and no
    mechanism for it.
  - At 50,000 req/s every variant had a p99.9 of 2.7 to 2.9 ms.
  - Transparent huge pages are `madvise`-only on the test bed, and there were
    no THP faults.

## Milestone 4: wrk2 cross-check

wrk2 support has since been removed from the benchmark; see
[below](#wrk2-support-removed-2026-11-19).

Status on 2026-11-17: the three-client support is built and tested, but **the
sweep has not run**. The test bed rebooted at 22:11 and came back with the
`powersave` governor (`amd-pstate-epp`, EPP `balance_performance`) and boost
on, the desktop's power-profiles-daemon defaults. `run.py` refuses to start
in that state, and setting the governor back takes root
(see [Running the sweep](#running-the-sweep)).

### What was built

- **wrk2 image**: `wrk2/Dockerfile` builds giltene/wrk2 at
  its last upstream commit, `44a94c17d8e6` (2019, wrk 4.0.0, LuaJIT 2.0.3
  bundled). The commit is pinned with a BuildKit git source, and the base is
  `debian:bookworm-slim@sha256:f0653765…`, an 8-month-old index digest.
  The Debian packages are not pinned, so a rebuild may give another id. The
  image built here is `latency-wrk2:44a94c1`, id `sha256:2cdd31f4ce56…`,
  pinned in `images.lock`.
- **Local images in `images.lock`**: a locally built image has no registry
  digest, so its line pins it by image id (`id=`) and records how it was
  built (`source=`, `dockerfile=`, `base=`). Before any timed step, `run.py`
  checks that the id is present and that the tag still points at it, and
  refuses otherwise. It runs the image by id, so a moved tag cannot change
  what runs. It never pulls or builds a local image.
- **Three clients in `run.py`**: `--client oha oha-prealloc wrk2`.
  - Every client goes through the same pinning, CPU sampling, client-CPU and
    achieved-rate checks.
  - At every rate, `run.py` runs one step per client, in the given order,
    and `--repetitions` rotates that order by one place per repetition.
  - `run.json` records every client's image, with its id, tag and build
    provenance (`clients`).
  - `step.json` records `client_name`, `client_tool`, the exact `image` run
    and `client_args`.
  - For wrk2, `step.json` holds its corrected and uncorrected percentiles
    (p50, p90, p99, p99.9, p99.99, max), the full percentile spectra, the
    measured and total request counts, socket errors and non-2xx/3xx
    responses. Its raw report is kept as `wrk2.out`.
  - oha clients keep their gzipped csv as before.

### How wrk2 measures (from its source, `src/wrk.c` and `src/wrk.h`)

- **Threads and connections.** `-t 3`, the same as oha's `--worker-threads`.
  Each thread opens `connections / threads` connections, so `-c 64` gives
  63 (21 per thread); `step.json` records that as `connections_opened`.
  Each connection is paced on its own schedule at `rate / connections`, and
  the 63 together send at the full target rate.
- **Calibration.** Each thread resets its latency histograms once, `10,000 +
  5 × 21 = 10,105` ms after it starts, so its percentiles cover only what
  completes after 10.105 s. All threads stop at `-d` after the start, and
  responses that complete after that are not recorded. With `-d 70s`, the
  measured window is therefore [10.105 s, 70 s), against oha's [10 s, 70 s)
  by send time. `run.py` uses wrk2's window for its achieved rate: the
  histogram's count over 59.895 s.
  - The smoke run below confirms the window: 97,892 requests measured in a
    15 s run at 20,000 req/s is 4.89 s.
  - wrk2's "N requests in" line counts the whole run, calibration included,
    and so does its error count.
- **Latency corrected from the schedule.** Each request is measured from when
  its connection's schedule says it should have been sent:
  `thread_start + complete / throughput`. Unlike oha's, this correction
  covers stalls of wrk2 itself too.
- **Timer granularity of about 1 ms.** Between requests a connection waits on
  the event loop's millisecond timer, `round(wait_ms + 0.5)`. A request
  therefore leaves up to about 1 ms after its slot, and that delay counts in
  the corrected latency. wrk2's README says so too: "measured latencies are
  [only] accurate to a +/- ~1 msec granularity, due to OS sleep time
  behavior".
  - With `-U` it also reports the uncorrected latency, from the actual
    write to the response. That is the counterpart of oha's TTFB
    (`Response-delay`).
- **Errors.** Socket errors are printed only when not zero. wrk2 counts as
  non-2xx/3xx only the responses with a status above 399, and does not check
  body sizes.

### Smoke and functional checks (not measurements)

These ran under `powersave` and boost on, at low rate and with short
measured windows, so their numbers are only indicative.

| Run | Client | Corrected p50 / p90 / p99 (ms) | Uncorrected or TTFB p50 / p99 (ms) |
|---|---|---|---|
| 15 s at 20,000 req/s, 4.9 s measured | wrk2 | 0.88 / 1.42 / 1.96 | 0.063 / 0.696 |
| 15 s at 5,000 req/s, 5 s measured | wrk2 | 0.70 / 1.16 / 1.66 | 0.040 / 0.267 |
| same, 5 s measured | oha | 0.074 / 0.115 / 0.561 | 0.055 / 0.528 |
| same, 5 s measured | oha-prealloc | 0.075 / 0.115 / 0.681 | 0.054 / 0.662 |

All three clients ran end to end through `run_step` with the pinned images,
the two local ones by id, and every step passed the client checks.

- wrk2's corrected p50 is 10 times oha's and its p99 3 times. Its
  uncorrected latency is close to oha's TTFB, so the difference is wrk2's
  timer slot, as its source predicts. The corrected latency spreads almost
  uniformly over 0.36–1.4 ms (spectrum of the 20,000 req/s run).
- So at the rates and latencies of this benchmark, where oha's p50 is 0.1 to
  0.5 ms, the 10% criterion of milestone 4 on corrected p50 cannot pass. It
  compares wrk2's millisecond timer with oha's millisecond batches, not the
  target. p99 can agree only where the tail is well above 1 ms.

### Running the sweep

With the governor on `performance` and boost off (`run.py` refuses otherwise),
Then run, from `bench/latency/`, the two runs that make the sweep: one
repetition at 10k, 25k, 75k, 120k and 150k req/s, then three at 50k and
100k, the three clients interleaved and their order rotated per repetition.
150k is outside the valid range (oha's client-CPU check fails from 125k) and
is there for information. Then run the ad hoc comparison:

```bash
python3 -I run.py --client oha oha-prealloc wrk2 --rate 10000 25000 75000 120000 150000 \
  --backend-bin backend/target/release/latency-backend
python3 -I run.py --client oha oha-prealloc wrk2 --repetitions 3 --rate 50000 100000 \
  --backend-bin backend/target/release/latency-backend
python3 -I compare.py results/<run 1> results/<run 2> > results/<report>.txt
```

The two runs take about 45 minutes and 3 GB. [`compare.py`](compare.py) prints:

- one table per rate, with each client's p50, p90, p99, p99.9, max, the
  count over 10 ms, TTFB or uncorrected p50/p99, client CPU and achieved
  rate;
- the median, min and max where there are repetitions;
- the verdict of each oha client against wrk2 on p50 and p99 (10%);
- oha's stall episodes: runs of 100 ms slots, by release time, holding a
  request over 10 ms, with the result index each starts at (the `Vec`
  length then) and its distance from the nearest power of two;
- the busy share of the client and backend CPUs and of their SMT siblings.

It writes each oha step's summary to `<step>/compare.json` and then deletes
its csv, unless given `--keep-csv`.

### What the comparison can and cannot settle

These points come from wrk2's source and the smoke checks above. The sweep
still has to confirm them with numbers.

- **Random 10–16 ms stalls.** wrk2 corrects from its schedule, so a stall of
  the host on the client CPUs shows in its tail as it does in oha's.
  - If wrk2's p99.9 and max show comparable events at the same rates, host
    noise is the cause. Its count over 10 ms comes from its percentile
    spectrum, which is fine enough to tell 0 from a few thousand.
  - If wrk2 is clean where both oha variants are not, oha is.
  - Both oha variants are measured in the same runs, so whether
    `oha-prealloc` improves on stock oha beyond noise is read from the three
    repetitions at 50k and 100k. The A/B test above suggests: no stall at
    the doublings, otherwise within noise.
- **The 10% criterion on p50.** It cannot pass at sub-millisecond latency
  (see the smoke checks above). What decides milestone 4 is a user decision,
  not taken here.
- **oha's batches.** [Batches](#batches) expected wrk2 to tell how much of
  oha's latency its 1 ms batches add. It cannot: wrk2's own timer slot is of
  the same size and counts in its corrected latency too. The uncorrected
  comparison (oha's TTFB against wrk2's `-U`) leaves both schedulers out,
  and the gap between each client's corrected and uncorrected latency is
  its own scheduling cost.

### Sweep results (2026-11-17)

Run on 2026-11-17, 22:56–23:42 CET, with the governor on `performance` and
boost off, as set out in [Running the sweep](#running-the-sweep): run
`20261117T215644Z-3a8702e0` (10k, 25k, 75k, 120k, 150k) and run
`20261117T221724Z-3a8702e0` (three repetitions at 50k and 100k), 1 KiB at 64
connections. The full output of `compare.py` was kept in
`results/20261117-m4-client-comparison/report.txt` (gitignored).

Tails per client, as p99.9 / max in ms, then the count of requests over
10 ms. At 50k and 100k, the median of three repetitions, with the range of the
count in brackets. wrk2's count is a range read from its percentile spectrum.

| Rate | oha | oha-prealloc | wrk2 |
|---|---|---|---|
| 10,000 | 2.72 / 3.8 · 0 | 2.70 / 3.8 · 0 | 3.68 / 5.5 · 0 |
| 25,000 | 2.75 / 4.1 · 0 | 2.73 / 4.1 · 0 | 3.46 / 5.4 · 0 |
| 50,000 | 2.40 / 6.2 · 0 | 2.50 / 6.5 · 0 | 3.64 / 7.2 · 0 |
| 75,000 | 3.05 / 10.6 · 2 | 10.93 / 19.2 · 6,996 | 4.14 / 7.4 · 0 |
| 100,000 | 5.76 / 11.3 · 203 (0–1,158) | 6.32 / 13.1 · 89 (36–2,815) | 10.22 / 15.6 · 5,848–7,013 (2,330–14,005) |
| 120,000 | 28.73 / 37.1 · 433,547 | 29.83 / 37.0 · 335,299 | 259.07 / 288.5 · 2.9–3.2 M |
| 150,000 | 139.39 / 145.8 · 2.0 M (invalid) | 94.25 / 107.7 · 1.9 M (invalid) | not measured (see below) |

Every step up to 120,000 req/s passed both client checks; at 150,000 the two
oha clients failed the client-CPU check (234% against 210%).

- **Up to 50,000 req/s every client is clean**: no request over 10 ms. wrk2's
  tail sits about 1 ms above oha's, its timer slot.
- **The random 10–16 ms stalls are not oha's.** At 100,000 req/s wrk2 shows
  them in all three repetitions, more of them than either oha client. The
  clients share only the host and the backend, so the stalls come from one of
  those. The host is the likelier: the third 100k repetition was the worst for
  all three clients, and during it the load average reached 7.8–9.1 and the
  idle SMT siblings of the client and backend cores were 31–39% busy, against
  2–15% in the other two.
- **oha-prealloc does not improve on stock oha within the valid range**: the
  same at 50k, within noise at 100k, and its single 19 ms event at 75k is a
  one-off. In these runs stock oha showed no doubling stall below 150k. At
  150k, outside the valid range, it did (51 ms at 2^21 + 30 results, 81 ms
  just before 2^22), and oha-prealloc's tail was lower there.
- **The client saturates before the client-CPU check fails.** At 120,000 req/s
  every check passed (oha at 199% against 210%), yet p99 was about 20 ms for
  both oha clients and 180 ms for wrk2. TTFB's p99 also rose, from 1.2 ms at
  100k to 3.3 ms, so the backend or the loopback path cannot be ruled out
  entirely. In practice the client's range ends at about 100,000 req/s for
  1 KiB at 64 connections, not 120,000.
- **wrk2 at 150,000 req/s** printed a latency distribution without a p50;
  `run.py` then failed the whole run instead of marking the step invalid. The
  14 steps before it are complete. Fixed in milestone 5: wrk2 pads a time
  in seconds with a trailing space (`50.000%    1.19s `), which `run.py` did
  not parse; it now does, and a percentile that is still missing marks the
  step invalid (`wrk2_percentiles`) instead of failing the run.

### Decisions (2026-11-17)

Taken by the user after the sweep:

1. **Milestone 4's exit criterion**: the 10% agreement on corrected p50 and
   p99 is dropped, since it compares wrk2's ±1 ms timer with oha's 1 ms
   batches. The cross-check is the comparison of the tails above, which is
   what the stall question needed. Milestone 4 is done on that basis.
2. **wrk2** is not used in routine runs. Its image and its support in
   `run.py` stay, for occasional tail cross-checks.
3. **The phase-1 client** stays stock oha, published and digest-pinned, as
   PLAN.md §2 says. oha-prealloc stays available but gains nothing below
   saturation.

Still open: the p99.9 question of PLAN.md §2 and the client's valid range,
now that the client saturates near 100,000 req/s while its checks still pass
at 120,000. Keeping other work off the measured cores (`isolcpus` or systemd
`AllowedCPUs=`, root) is the remaining way to tell host noise from the
backend.

### wrk2 support removed (2026-11-19)

The user dropped wrk2 on 2026-11-19, superseding decision 2: its latency
resolution, about ±1 ms, is too coarse for sub-millisecond tails, and its
10 s calibration wastes step time. The measurements and findings above stand.
`run.py`, `compare.py`, `images.lock` and the tests no longer know wrk2, and
`wrk2/Dockerfile` is gone. The code lived in commits `3a8702e0` to
`b5ea82b1`: to reproduce the cross-check, check out `b5ea82b1`, build the
image as its `images.lock` says and run the commands of
[Running the sweep](#running-the-sweep).

## Baseline on the isolated reference host (2026-11-18)

Milestone 3's baseline sweep, rerun on a dedicated Ryzen 7 7700X prepared by
[`setup-host.sh`](setup-host.sh) (Ubuntu 26.04, Linux 7.0, governor
`performance`, boost off, `run.py` under `bench-run`): run
`20261117T235057Z-fc9136ed`, 1 KiB at 64 connections, one repetition per rate,
stock oha. The step metadata (no csv) is kept in the gitignored
`results/20261117T235057Z-fc9136ed-server/`, with `compare.py`'s report.

| Rate | Valid | Client CPU (limit 210) | Backend CPU (of 200) | p50 / p99 / p99.9 / max (ms) | Over 10 ms | Desktop, milestone 3: p50 / p99 / p99.9 |
|---|---|---|---|---|---|---|
| 25,000 | yes | 25.8 | 14.2 | 0.070 / 0.148 / 0.16 / 0.2 | 0 | 0.144 / 0.610 / 2.51 |
| 50,000 | yes | 47.0 | 27.6 | 0.134 / 0.283 / 0.31 / 0.8 | 0 | 0.260 / 1.04 / 2.83 |
| 100,000 | yes | 87.3 | 54.2 | 0.244 / 0.418 / 0.62 / 1.8 | 0 | 0.519 / 4.34 / 42.7 |
| 125,000 | yes | 108.3 | 67.7 | 0.306 / 0.586 / 0.89 / 3.1 | 0 | 0.988 / 35.8 / 61.3 (invalid) |
| 150,000 | yes | 128.0 | 81.5 | 0.348 / 0.709 / 1.09 / 5.3 | 0 | 0.974 / 72.9 / 104 (invalid) |
| 175,000 | yes | 146.8 | 94.6 | 0.393 / 0.799 / 1.29 / 4.7 | 0 | 1.31 / 218 / 280 (invalid) |
| 200,000 | yes | 168.1 | 108.5 | 0.442 / 0.976 / 2.82 / 4.7 | 0 | 364 / 580 / 592 (invalid) |
| 250,000 | no, client CPU | 214.7 | 136.2 | 0.581 / 81.3 / 131.5 / 146.1 | 580,107 | — |
| 300,000 | no, client CPU | 249.9 | 162.7 | 0.756 / 201.9 / 247.3 / 249.2 | 2,079,855 | — |

- **Host noise was the main source of the tail on the desktop machine.** The
  idle SMT siblings of the client and backend cores were 0.0% busy in every
  step here, against 2–39% there. At 100,000 req/s p99.9 falls from 42.7 ms
  to 0.62 ms, and even at 25,000 from 2.5 to 0.16 ms. This confirms what
  milestone 4 suggested, where wrk2 showed the same random stalls as oha.
- **The client's range doubles**, to 200,000 req/s: oha costs about 0.84% of a
  core per 1,000 req/s here, against about 1.55% on the desktop. The 70%
  client-CPU check now matches the tails: every step through 200k is clean,
  and it fails at 250k, where p99 jumps to 81 ms. On the desktop machine it
  let steps through after the client had saturated.
- **The doubling stall of oha's result list is the only large stall left, and
  only once the client is saturated.** At 250k and 300k every large stall
  starts just past a doubling (2^22 + 43,880 and 2^23 + 20,012 results at
  250k; 2^22 + 11,057, 2^23 + 8,362 and 2^24 + 10,147 at 300k). Up to 200k the
  list crosses 2^21 to 2^23 with no request over 10 ms. oha-prealloc would
  matter only outside the valid range.
- **The backend has headroom**: 109% of its 200% at 200,000 req/s.
- Absolute latencies are about half the desktop's, from the faster Zen 4
  cores as well as the quiet host, so results from the two machines are not
  mixed (PLAN.md §3).
