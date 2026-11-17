# Client measurements (milestone 3)

What milestone 3 of [`PLAN.md`](PLAN.md) found out about oha 1.17.0 (the image
pinned in [`images.lock`](images.lock)) on the test bed of PLAN.md §3, and
what changed because of it. Measured on 2026-11-17: Ryzen 7 5800X3D, Linux 7.0,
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
  only reaches the top 0.03%.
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
