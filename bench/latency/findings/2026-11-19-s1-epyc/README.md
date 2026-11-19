# S1 on an EPYC 7313P (2026-11-19)

Milestone 8 of [`PLAN.md`](../../PLAN.md): the S1 rate sweep (64 connections,
1 KiB body, keep-alive) for Sōzu, HAProxy, nginx and Traefik, plus the
direct-to-backend baseline. These are the first measurements of the proxies.
They are a **basis for the method review** milestone 8 asks for, not results
to publish: several points below question how the method measures latency.

## What was run

- **Host:** a rented bare-metal AMD EPYC 7313P, not the Ryzen 7 7700X that
  §3 names as the reference host. 16 cores and 32 threads at 3.0 GHz, boost
  off. Its 4 L3 domains have 4 cores each and 32 MiB of L3 each
  ([`host-info.txt`](host-info.txt)). Ubuntu 26.04, kernel 7.0.0-43, Docker
  29.1.3, prepared by [`setup-host.sh`](../../setup-host.sh), whose `--check`
  passes.
- **CPU split** (`allocate` in run.py):
  - proxy on CPU 1 and backend on 2–3, both in L3 domain 0 with the OS's
    CPU 0;
  - client on 4–6, in L3 domain 1 with the OS's CPU 7;
  - the proxy–client traffic crosses L3 domains, for every target alike;
  - SMT siblings 17–22 idle; everything else goes to the OS.
- **Code:** commit `0cb30180`.
  - Sōzu 2.3.5, built from that commit in release mode, one worker.
  - HAProxy 3.4.8, nginx 1.30.7 and Traefik v3.7.19, the official images
    pinned in [`images.lock`](../../images.lock), with the configs in
    [`configs/`](../../configs/).
  - Client: stock oha 1.17.0.
- **Steps:** 70 s each, of which 10 s are warm-up, so 60 s are measured.
  - p99.9 needs at least 100k measured requests and every step had at least
    150k, so p99.9 is reported everywhere.
  - p99.99 needs 1M and appears from 20k req/s.
- **Runs:**
  1. A baseline sweep, 25k–250k, 1 repetition.
  2. A coarse pass: all 5 targets at 10k, 25k, 50k, 75k, 100k and 115k req/s,
     1 repetition.
  3. **Run A:** baseline, Sōzu, HAProxy and nginx at 5k, 10k, 15k, 20k, 25k,
     28k, 31k and 34k, 3 repetitions in a shuffled order.
     Summary: [`a-summary.csv`](a-summary.csv).
  4. **Run B:** baseline and Traefik at 2.5k, 5k, 7.5k, 9k, 10k and 11k,
     3 repetitions. Summary: [`b-summary.csv`](b-summary.csv).
  - Every step that kept up with its target rate passed every validity
    check: client CPU, correctness, and no shortfall.
  - All raw data (oha csv, per-step metadata, logs) is kept outside git, in
    `results/*-epyc/` and `results/20261119-epyc-host/`.

## Results

### Latency

The median of 3 repetitions, in ms. ⚠ marks a p99 spread over 10% between
repetitions (§6).

| Rate | baseline p50 / p99 | nginx p50 / p99 | HAProxy p50 / p99 | Sōzu p50 / p99 | Traefik p50 / p99 |
|---|---|---|---|---|---|
| 2.5k | 0.060 / 0.088 | | | | 0.269 / 0.810 |
| 5k | 0.066 / 0.113 | 0.169 / 0.319 | 0.216 / 0.365 | 0.205 / 0.385 | 0.443 / 3.12 ⚠ |
| 10k | 0.081 / 0.163 | 0.296 / 0.598 | 0.345 / 0.649 ⚠ | 0.364 / 0.710 | 1.42 / 11.7 |
| 15k | 0.107 / 0.214 | 0.375 / 0.813 ⚠ | 0.516 / 0.974 | 0.576 / 1.06 | |
| 20k | 0.131 / 0.264 | 0.710 / 1.18 | 0.639 / 1.06 ⚠ | 0.861 / 1.32 | |
| 25k | 0.150 / 0.311 | 0.935 / 1.48 | 1.12 / 2.06 | 1.11 / 1.76 ⚠ | |
| 28k | 0.173 / 0.345 ⚠ | 1.10 / 1.70 | 1.27 / 2.31 | 0.822 / 2.22 | |
| 31k | 0.188 / 0.369 | 1.18 / 2.19 | — | — | |
| 34k | 0.203 / 0.410 ⚠ | 0.794 / 1.53 ⚠ | — | — | |

— : no valid step, because the proxy could not sustain the rate.

![p99 vs rate, run A](a-rate-p99-1kib-c64.svg)
![p99 vs rate, Traefik (run B)](b-rate-p99-1kib-c64.svg)
![Latency by percentile at 20k req/s](a-spectrum-1kib-c64-q20000.svg)

More charts: [p50](a-rate-p50-1kib-c64.svg), [p99.9](a-rate-p99.9-1kib-c64.svg),
the spectra at [10k](a-spectrum-1kib-c64-q10000.svg) and
[28k](a-spectrum-1kib-c64-q28000.svg), and Traefik's at
[5k](b-spectrum-1kib-c64-q5000.svg) and [10k](b-spectrum-1kib-c64-q10000.svg).

### Throughput and cost

| | Highest sustained rate | Proxy CPU per request | 1 / that cost | Proxy RSS |
|---|---|---|---|---|
| nginx | > 34k (35k in the coarse pass) | 29–31 µs | ~34k req/s | 24 MB |
| HAProxy | 29.2k–31.0k (fails 31k in all 3 repetitions) | 32–37 µs | ~31.5k req/s | 28 MB |
| Sōzu | 29.8k–29.9k (fails 31k in all 3 repetitions) | 34–38 µs | ~29.4k req/s | 14 MB |
| Traefik | ~10.8k (fails 11k in all 3 repetitions) | 93–110 µs | ~10.7k req/s | 106–121 MB |
| baseline | ~120k (the client's limit, see below) | | | |

The cost per request is the proxy's CPU time (user and system) divided by
the requests served. It is flat across rates and slightly higher at the
lowest rates. One core at 100% divided by that cost predicts each knee
within a few percent. **On one core, a proxy's throughput is set by its CPU
cost per request.**

## Observations

1. **The order is consistent across runs.**
   - At low and moderate rates nginx has the lowest p50 and p99. HAProxy and
     Sōzu sit close together, about 10–20% behind it, and Traefik is far
     behind.
   - The coarse pass and run A were different proxy starts, with p99 at 10k
     within 2% of each other: Sōzu 0.699 and 0.710, HAProxy 0.646 and
     0.649, nginx 0.605 and 0.598.
2. **The proxies' spectra are flat.** At 20k req/s, the p99.99 of nginx,
   Sōzu and HAProxy is 1.9×, 2.1× and 2.5× their p50. The baseline's is
   2.9× its p50. Most of each proxy's latency is a fixed offset added to
   every request, not a tail. Point 1 of the method review explains why.
3. **Sōzu has the lowest memory use** (14 MB RSS) but the highest CPU cost
   per request of the three event-loop proxies: about 15–20% more than
   nginx and about 7% more than HAProxy.
4. **Traefik's tail is in a different class.**
   - p99 is 3.1 ms at 5k (50% CPU) and 9 ms at 7.5k (71% CPU).
   - p99.9 reaches 13–14 ms from 7.5k.
   - At 9–10k, oha's own wait reaches 2.7–4.0 ms at p99: Traefik held more
     than 64 requests in flight, so requests queued in oha for a free
     connection. That is counted correctly, from their scheduled time, but
     it means the 64-connection limit also bounds Traefik's curve.
   - This is consistent with Go's scheduler and garbage collector sharing
     one core (§3's known differences).
5. **HAProxy is behind nginx**, which we did not expect. It costs 7–13%
   more CPU per request and sustains about 10% less. Its config should be
   checked before this is published: the `option forwardfor` and
   `X-Forwarded-*` set-header rules, `http-reuse safe`, 3.4's defaults and
   the image's build options.
6. **This host is about 2–2.5× slower than the 7700X on the baseline.** In
   ms (7700X figures from [`CLIENT.md`](../../CLIENT.md)):

   | Rate | EPYC p50 / p99 | 7700X p50 / p99 |
   |---|---|---|
   | 25k | 0.150 / 0.311 | 0.070 / 0.148 |
   | 100k | 0.594 / 1.24 | 0.244 / 0.418 |

   The client costs about 1.73% of a core per 1k req/s, against 0.84% on the
   7700X. The client-CPU check therefore fails from 125k (214% of its 210%
   limit), against 250k on the 7700X.

   This doesn't limit S1: the busiest client stayed under 100%. It does make
   absolute numbers host-specific. Comparisons between proxies on one host
   stay fair, since every target pays the same client and cross-L3 costs.

## Method review: points to settle

### 1. oha's 1 ms bursts dominate the proxies' latency

oha releases each millisecond's requests together, in one batch of
`rate / 1000` requests (PLAN.md §2, [`CLIENT.md`](../../CLIENT.md)). The
baseline's backend has 2 cores and spreads each batch across them. A
proxy's single core handles the batch one request after another. That
gives a simple model of the extra latency:

**proxy p50 − baseline p50 ≈ ¾ × burst size × proxy CPU per request**

The idea is that one pass forwards the batch's requests and a second pass
relays their responses, so on average a request waits for about three
quarters of the batch's work. It fits the measurements within about 12% at
every rate up to 10k:

| Rate (burst) | Target | Model | Measured |
|---|---|---|---|
| 2.5k (2.5) | Traefik | 0.205 ms | 0.208 ms |
| 5k (5) | Sōzu / HAProxy / nginx / Traefik | 0.143 / 0.138 / 0.116 / 0.374 ms | 0.139 / 0.151 / 0.103 / 0.377 ms |
| 10k (10) | Sōzu / HAProxy / nginx | 0.268 / 0.251 / 0.222 ms | 0.282 / 0.264 / 0.215 ms |

Above 10k the measured overhead is higher than the model, because bursts
start queueing behind each other as the proxy approaches saturation.

If the model is right:
- at moderate rates, S1 mostly measures **CPU per request multiplied by a
  burst size that the client sets**, rather than the latency a request sees
  through each proxy;
- the order between proxies would hold with smoother arrivals, but the
  absolute numbers and the gaps between proxies would shrink a lot;
- a smoothly paced client would test the model: the overhead should fall to
  roughly one request's processing plus the extra loopback hop.

Options:
- (a) keep oha and document that the numbers are for millisecond bursts;
- (b) patch oha to spread each millisecond's requests evenly;
- (c) write a small open-loop client that paces every request precisely;
- (d) add a second load shape, smooth arrivals alongside the bursts, since
  real traffic has bursts too.

### 2. The S1 stop rule "p99 above 10× the baseline" does not work

The baseline's p99 is tiny (0.11 ms at 5k), so the rule would stop Traefik
at 2.5–5k and the others at around 20k, far below their knees. The
achieved-rate check (≥ 99% of the target) already finds the knees cleanly.
Options:
- drop the latency rule;
- replace it with an absolute limit, such as p99 above 10 ms.

### 3. Latency drops next to the knee

- Sōzu's p50 is 1.11 ms at 25k but 0.82 ms at 28k, its p90 1.51 then 1.31.
- nginx's p50 is 1.18 ms at 31k but 0.79 ms at 34k, its p99 2.19 then 1.53.
- HAProxy does not show it at 28k (89% CPU).

A likely cause: a saturated event loop never sleeps, so it skips the wake-up
cost and handles more events per `epoll_wait` call. This hasn't been
verified. Points next to the knee are unstable and should probably be
marked, or left off the curves.

### 4. Repetitions sometimes disagree by much more than 10%

8 of the 39 valid aggregates have a p99 spread over 10%:
- baseline at 28k and 34k (14%);
- Sōzu at 25k (14%);
- HAProxy at 10k (17%) and 20k (33%);
- nginx at 15k (35%) and 34k (30%);
- Traefik at 5k (10.4%).

Each time, one repetition sits apart from the other two. In some of these
cases (HAProxy at 20k, nginx at 15k) oha's own wait spreads widely too,
which points at the host or the client in that repetition rather than the
proxy. Options:
- 5 repetitions instead of 3;
- report the median with the min–max range and only flag the spread rather
  than act on it, as now.

### 5. The host

The 7700X named in PLAN.md §3 was no longer available. The EPYC is slower
per core and splits its cores into 4 L3 domains. Should this host become the
reference, recorded in §3, or should results stay tied to a 7700X-class
machine?
