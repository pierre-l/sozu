# Latency trace: a per-stage breakdown of request latency

**Status:** in progress. T1 (the core module, `lib/src/latency/`), T2 (the
worker-loop accounting), T3 (the switch and the dump) and T4 (the H1 request
hooks) are implemented; next is T5, the benchmark side.
Written 2026-11-26, revised after six independent reviews, and simplified on
2026-11-27 (§10). It lives on the `pierre-l/sozu` fork; whether to propose it
upstream will be decided once it is complete.

This document is the design for a `latency-trace` build feature. The feature
records, for each request, when it reached each of a fixed list of points
inside a Sōzu worker; the differences between consecutive points split its
time into cells that add up exactly to its observed total. It exists to answer one question: **which
stage does Sōzu's latency come from, at the median and in the tail?**

The latency benchmark (branch `bench/http-latency`, scenario S1: HTTP/1.1
keep-alive, 64 connections, 1 KiB bodies, one worker) measures Sōzu from the
outside. It shows a p50 of 0.205 ms at 5k req/s against 0.066 ms for the
direct-to-backend baseline, and a knee near 30k req/s that matches Sōzu's
34–38 µs of CPU per request. Its findings attribute most of the added latency
to requests queueing on one busy core, and the latency drop next to the knee to
a worker that stops sleeping. That measurement can't say where inside Sōzu the
added time goes. This feature is meant to.

**Opt-in, twice, and diagnostic only.**

- **At build time.** `latency-trace` is a Cargo feature in `lib` and `bin`, off
  by default. A build without it compiles none of it: the `latency` module is
  `#[cfg(feature = "latency-trace")]`, and so is every hook site. The release
  builds (the Dockerfile, the RPM and Arch packages)
  select their features explicitly
  (`--no-default-features --features jemallocator,<provider>`) and don't name
  it. A `--all-features` build includes it, so the feature tables in
  `CLAUDE.md` and `doc/getting_started.md` get the same warning as `e2e-hooks`
  when it lands.
- **At run time.** A build with the feature records nothing until
  `SOZU_LATENCY_TRACE_DIR` names a dump directory (§4) and the worker installs
  its record buffer. Without it, no buffer is allocated, no clock is read, and
  each hook costs one predictable branch.
- **Diagnostic only.** A traced run is never the proxy's published latency
  curve: the benchmark runs traced steps separately, and its curves come from a
  build without the feature.

## 1. What exists today, and why it can't answer this

- **`SessionMetrics` (`lib/src/lib.rs`)** is stamped with `Instant::now()` at
  about 24 call sites in production mux code. Its intervals overlap:
  `SessionMetrics::backend_response_time` runs from `backend_connected` to
  `backend_stop`, so it covers sending the request, the backend's think time
  and reading the response. They also leave gaps, and nothing checks that they
  cover the request.
- **The `time!` macro (`lib/src/metrics/mod.rs`)** records milliseconds. S1
  totals are 0.2–2 ms.
- **`epoll_time` and `event_loop_time`** describe the loop, not a request, in
  milliseconds (`Server::run` and `Server::reset_loop_time_and_get_timeout`,
  `lib/src/server.rs`).
- **Cross-worker percentiles.** The `Percentiles` message in
  `command/src/command.proto` carries quantiles, which
  `AggregatedMetrics::merge_metrics` (`command/src/proto/mod.rs`) can only
  combine element-wise, not into a correct quantile.

## 2. The model

### 2.1 Marks

A worker is single-threaded, so a request's life inside it is one timeline.
The trace records, per request, the time it reached each of a fixed list of
**marks**, in nanoseconds. Nothing else happens at run time: each hook writes
one timestamp, and the first write of a mark wins. The breakdown is computed
offline (§4) as the differences between consecutive marks, from
`RequestEpoll` to `ResponseSent`. Those intervals tile the request's observed
life with no gap and no overlap, so

```text
Σ cells == ResponseSent − RequestEpoll
```

holds by construction: it is a telescoping sum.

| # | Mark | The request reached it when | Hook (T4) |
|---|---|---|---|
| 0 | `RequestWaitEntry` | the `epoll_wait` call that reported its first bytes was entered | `ConnectionH1::readable` (`lib/src/protocol/mux/h1.rs`) on the first frontend read that returns bytes for the request, from the turn state |
| 1 | `RequestEpoll` | that call returned | the same hook, from the turn state |
| 2 | `RequestDispatch` | the session was dispatched for that event | the same hook, from the pass's entry tick |
| 3 | `RequestHeaders` | its headers were parsed | `ConnectionH1::readable` |
| 4 | `Routed` | routing, Basic auth, the IP gate and header edits were done | `Router::decide_after_gate` (`lib/src/protocol/mux/router.rs`) |
| 5 | `Connected` | its backend connection was usable | `Router::decide_after_gate` for a reused connection (S1's path), the `BackendStatus::Connecting` writable arm of `Mux::ready_inner` (`lib/src/protocol/mux/mod.rs`) for a fresh dial |
| 6 | `RequestSent` | it was fully written to the backend socket | `ConnectionH1::writable` |
| 7 | `ResponseWaitEntry` | the `epoll_wait` call that reported the first response bytes was entered | `ConnectionH1::readable` on the first backend read that returns bytes, from the turn state |
| 8 | `ResponseEpoll` | that call returned | the same hook, from the turn state |
| 9 | `ResponseDispatch` | the session was dispatched for that event | the same hook, from the pass's entry tick |
| 10 | `ResponseHeaders` | the response headers were parsed | `ConnectionH1::readable` on the backend |
| 11 | `ResponseSent` | its last response byte was written to the client socket | `ConnectionH1::writable`, after the 1xx and 101 handling |

`RequestWaitEntry` comes before the request's origin, so no cell starts from
it. It only says whether the worker was asleep when the request arrived
(§2.2).

**Where the ticks come from.**

- The event loop records each `epoll_wait` call's entry and return
  (`latency::record_epoll_wait`, called by `Server::run` from T2: the return
  reuses the `Instant` the loop already reads, the entry is one new clock
  read). This state is thread-local because a worker is one
  thread and `ProxySession::ready` carries no tick. E2E workers are threads of
  one process, so each has its own.
- The session's `Mux::ready` wrapper reads the clock once when it is
  dispatched and keeps that tick in the mux `Context`. The two hooks that mark
  a dispatch copy it.
- Every other mark reads the clock where it is written.

**The record** is written by `latency::record` in `Stream::generate_access_log`
(`lib/src/protocol/mux/stream.rs`). The same call resets the trace, so a
kept-alive request can't inherit the previous request's marks. The buffer is
thread-local too, installed at worker start (T3), so `generate_access_log` needs
no path to `Server`. A trace with no mark set writes no record; a trace with
any mark set writes one, complete or not (§2.3).

### 2.2 Cells

The analysis names each interval between consecutive marks:

| Cell | Computed as | What it is in S1 |
|---|---|---|
| `receive/busy` | `RequestDispatch − RequestEpoll` | the worker serving other sessions before this one |
| `receive/work` | `RequestHeaders − RequestDispatch` | reading and parsing the request |
| `route` | `Routed − RequestHeaders` | routing, auth, the IP gate, header edits |
| `connect` | `Connected − Routed` | near zero on a reused connection: the pool lookup between two clock reads |
| `send` | `RequestSent − Connected` | writing the request to the backend |
| `upstream/running` | `ResponseWaitEntry − RequestSent` | the backend working while the worker still runs: the rest of the request's pass and every later turn until the one that reports the response |
| `upstream/sleeping` | `ResponseEpoll − ResponseWaitEntry` | the `epoll_wait` call that reports the response |
| `upstream/busy` | `ResponseDispatch − ResponseEpoll` | the worker serving other sessions before this one |
| `response_head/work` | `ResponseHeaders − ResponseDispatch` | reading and parsing the response headers |
| `forward` | `ResponseSent − ResponseHeaders` | writing the response to the client |

**What the two `upstream` cells say about queueing.** Under load the response
can come back while the worker is still running other sessions' passes; that
wait is Sōzu's queueing, but before kernel timestamps (T6) nothing says when
the response arrived. The `epoll_wait` call that reports it bounds it:

- if that call slept (`upstream/sleeping` is more than the cost of a call that
  returns at once), the response arrived while the worker was asleep, so none
  of `upstream/running` was queueing: it was all the backend's time;
- if the call returned at once, the response arrived during
  `upstream/running`, at an unknown point: that cell mixes backend time with
  queueing.

The analysis therefore reports the backend's time from the records whose call
slept, and attributes the excess of the others' `upstream/running` over it to
queueing. Until T6, `waiting_on_peers` (`upstream/running + upstream/sleeping`)
is an upper bound and `sozu_own` a lower bound.

On the request side, the same test on `RequestEpoll − RequestWaitEntry` tells
whether the worker was asleep when the request arrived, or busy with an unknown
wait before it.

The aggregates are sums of cells:

- `sozu_own`: the `busy` cells and every cell Sōzu works through;
- `waiting_on_peers`: the two `upstream` cells, with the bounds above;
- `os_wakeup`: the `asleep` cells of T6.

**What this gives up.** A cell that spans several passes is one number, not
split into work and waiting. In S1 each side of a request should take one pass;
T5 checks it, since a response whose head and body arrive in two reads puts
backend waiting into `forward` (its distribution would show two modes). S3's
large responses take many passes, so `forward` there mixes copying, waiting on
the client and on the backend, and other sessions' turns, and all of it would
count as `sozu_own`. S3 needs one more field when it comes: the time the
request spent inside passes, summed by the `Mux::ready` wrapper, and a pass
count. Until then S3's `forward` is reported as a total only.

### 2.3 Irregular requests

There are no outcome categories or flags. A record is **complete** if all
twelve marks are set, and **regular** if they are in order, equal values
allowed. The analysis keeps the complete, regular records and counts the
rest. Incomplete records come from:

- a request that aborted after its first bytes or timed out, which misses its
  later marks;
- a request Sōzu answered itself (400, 404, 408, 503, …), which misses the
  marks between the stage it stopped at and `ResponseSent`. Its default answer
  completes through the same arm of `ConnectionH1::writable` as a backend's
  response, so it does get `ResponseSent`. A 408 to a kept-alive client that
  sent nothing (`Mux::timeout_inner`) writes a record whose only mark is
  `ResponseSent`;
- a pipelined request: the keep-alive recycle branch of `ConnectionH1::writable`
  parses it from the leftover front buffer, with no read of its own, and goes
  straight to linking, so it has none of the first four marks (the three of
  its read, and `RequestHeaders`);
- a read driven by the shutdown of `Mux::shutting_down`
  (`Mux::drive_frontend_shutdown_io`), which runs outside `Mux::ready`: its
  dispatch tick is the previous pass's or unset, so the record comes out out
  of order or incomplete;
- a `100 Continue` exchange with a request body: the response starts before
  the request is sent, so the order breaks.

A request that never reaches `generate_access_log` has no record at all: a
client that aborts before its request headers are complete leaves its stream
slot idle, and `Mux::close` logs only open streams.

The benchmark should produce none of these. Its requests are GETs without a
body or `Expect` header, its backend never fails, and oha waits for each
response before sending the next request on a connection. The analysis checks
that the whole step's record count matches the number of requests oha sent,
so excluding records can't hide a surprise.

Paths the marks can't detect, none of which the benchmark produces:

- **A bodiless interim response** (a 103): the first write of
  `ResponseHeaders` is the interim's, so the final response's think time lands
  in `forward`.
- **A replay on a fresh backend after a stale pooled connection failed:** the
  first writes win, so the replay's time lands in the `upstream` cells. (A
  failed dial is fine: `Connected` is still unset, so a retried dial lands in
  `connect`, where it belongs.)
- **A read not prompted by its own `epoll_wait` event** (a resume after buffer
  pressure or a loop-budget yield): it copies the turn's `epoll_wait` ticks,
  which belong to another event.

### 2.4 Kernel timestamps (T6)

They add two marks, `RequestArrival` and `ResponseArrival`: the kernel's
receive timestamps of the first bytes. An arrival can fall before or after its
`epoll_wait` call's entry, so the arrival marks stand outside the fixed order,
and the analysis splits the interval from the arrival `A` to the call's return
`R` at its entry `E`:

- `busy = max(0, E − A)`: the data waited while the worker was running;
- `asleep = R − max(A, E)`: the data waited while the worker slept or woke up.

The two add up to `R − A`, and the request's total then starts at
`RequestArrival`.

### 2.5 The worker-loop accounting

The worker thread's wall time is split separately from requests, since loop
activities recur every turn and never finish (`LoopAccounting`,
`lib/src/latency/event_loop.rs`). `Server::run` tells it which activity the
loop enters at five points of each turn, and the time since the previous point
goes to the activity the loop was in:

| Activity | Covers | Entered |
|---|---|---|
| `Idle` | blocked in `epoll_wait`, including the call's own CPU | just before `epoll_wait` |
| `Dispatch` | the turn's events: sessions' passes, timers, resumed yields, remaining readiness, the command channel, the health checkers | at the `epoll_wait` return |
| `Other` | the accept queue, the zombie check, health polls; then, after the metrics, shutdown and closing sessions and the loop's own bookkeeping | after `Server::handle_remaining_readiness`, and again after the metrics send |
| `Metrics` | the dozen-odd `gauge!` updates and the metrics send of each turn, a per-turn fixed cost that is a prime suspect for Sōzu's CPU per request at low rates. Three of the loop's per-turn metric calls fall outside it (`epoll_time` in `Dispatch`, `event_loop_time` and the accept-queue gauge in `Other`), so its share is a lower bound | before the gauges |

The two `epoll_wait` points also feed `latency::record_epoll_wait`, for the
request marks. The return reuses the `Instant` the loop already reads after
`epoll_wait` (`latency::tick_of`), so the accounting costs four clock reads
per turn.

Each activity keeps cumulative nanoseconds, and each turn's non-idle time
(from the `epoll_wait` return to the next `epoll_wait`) goes into one of 64
power-of-two buckets: bucket `i` holds `[2^i, 2^(i+1))` nanoseconds, and
bucket 0 also holds 0. The buckets' sum is the number of turns.

`Idle` is wall time, and the `epoll_wait` call's own CPU (entering and leaving
the syscall, the scan for ready events) is in it. So the non-idle time per
request comes out below the 34–38 µs of CPU per request that `run.py`
measures from `/proc`, by about the cost of the calls. Preemption is read
directly from `/proc` too (§4).

**The totals can't be cut offline.** Records drop the warm-up by their
`RequestEpoll`; the loop accounting is one set of totals for the whole proxy
run, the 10 s warm-up, `run.py`'s route checks and the idle time before and
after the step included. A per-request split divides by all the records of the
same dump, not by the ones kept after the warm-up cut.

This explains the `busy` cells (what the worker did while a ready request
waited) and splits the 34–38 µs of CPU per request. Access-log rendering has
no activity of its own: the benchmark runs `log_level = "warn"`, so it costs
nothing there; a leaf accumulator inside `Dispatch` can be added if a scenario
logs.

### 2.6 HAProxy's timer names

HAProxy's logs split a request into contiguous timers ("Timing events" in its
configuration manual; HAProxy 3.4.8 logs the differences between consecutive
milestones). The analysis also groups Sōzu's cells under those names, so the
benchmark's write-up can use one vocabulary:

| HAProxy | Sōzu |
|---|---|
| `Th` (accept and handshakes) | the connection trace (T8, T9) |
| `Ti` (idle before the request) | `RequestEpoll` minus the previous record's `ResponseSent` on the same session |
| `TR` | `receive/busy + receive/work` |
| `Tw` | `route` |
| `Tc` | `connect` |
| `Tr` | `send + upstream/running + upstream/sleeping + upstream/busy + response_head/work` |
| `Td` | `forward` |
| `Ta` | the total |

**This is naming only.** HAProxy stores each milestone truncated to whole
milliseconds from a fixed origin, so at S1's 0.2–1.3 ms totals its logged
timers are mostly 0. Sōzu's exact cells are not comparable to HAProxy's logged
`%T*` values, and no quantized view is computed. The cross-proxy comparisons
that do work at this scale are elsewhere:

- the bpftrace probe of T7, which runs unchanged against HAProxy and nginx and
  compares socket-buffer time across proxies;
- with `profiling.tasks on`, HAProxy's per-request CPU and scheduling-latency
  counters in nanoseconds, the counterparts of Sōzu's work and `busy` cells (fetch
  names to be checked against the 3.4 manual). HAProxy's microsecond dates
  (`request_date(us)`, `date(0,us)`) give a microsecond `Ta`.

Both need a diagnostic configuration: the benchmark's HAProxy config has no
`log` line today.

## 3. What guarantees what

- **No overlap, exact sums:** by construction. The cells are differences of
  consecutive marks, so they tile the request's life and add up to its total.
  The analysis computes them and checks the marks' order (§2.3).
- **One value per mark:** `RequestTrace::mark` keeps the first write; a later
  write of the same mark is ignored.
- **No stale marks:** `latency::record` writes the record and resets the trace
  in the same call, so a kept-alive request starts from an empty trace.
- **No stray durations:** `Tick` is a newtype holding nanoseconds since the
  process's first clock read, read from `Instant` (§7 for the TSC).
  `latency::now`, `latency::tick_of` (for an `Instant` the loop already read)
  and the turn state are the only ways to get one, and there is
  no subtraction at run time at all. Zero means "unset": `latency::now`
  returns zero on a worker without an installed buffer, so a mark written
  there is ignored.
- **No panic from a new mark:** a const check ties `Mark::ALL` to the enum's
  order, and marking goes through a bounds-checked slot, so adding a mark
  without updating `Mark::COUNT` fails a `debug_assert!` and is ignored in
  release instead of panicking on the request path.
- **Compiled out when off:** the whole module is behind
  `#[cfg(feature = "latency-trace")]`, as are each hook site and the `Stream`
  field that holds the trace. A build without the feature contains none of it.

Attribution still rests on the hook sites: a mark written in the wrong place is
a valid timestamp of the wrong event. T4's end-to-end tests guard that (§6).

## 4. Records, dumps and the analysis

**Each request appends one fixed-size record** to a buffer allocated at
worker start. Everything else (cells, percentiles, bands, exemplars) is
computed offline by `analyze.py`.

**The record** is made of `u64` words only, little-endian, so Python's `array`
module can split it into columns at C speed:

| Words | Field |
|---|---|
| 1 | session id, its low 64 bits |
| 2 | request id (the `Ulid` of `Context::next_request_id`, `lib/src/protocol/mux/mod.rs`), most significant word first |
| 12 | the marks of §2.1 in order, nanoseconds since the process's first clock read, 0 when unset |

That is 15 words, 120 bytes; T6 adds two. The dump header lists the mark
names, so the analysis never hard-codes the layout. The request id is what the
access log prints, so in e2e tests every record can be matched to its log
line. The benchmark runs without access logs, so there the session id and the
`RequestEpoll` mark are the keys.

**The buffer.**

- Its capacity is `SOZU_LATENCY_TRACE_CAPACITY` records, `DEFAULT_CAPACITY`
  (3M, about 360 MB) when unset, at most `MAX_CAPACITY` (16M, about 1.9 GB).
  The maximum is a fixed constant rather than a bound derived from the host:
  with memory overcommit, a buffer too large for the host would be accepted
  and then fail while it is prefaulted. A traced benchmark run holds one step,
  70 s at up to about 40k req/s.
- Sōzu's resident memory in a traced run therefore goes from about 14 MB to a
  few hundred.
- It is anonymous memory, prefaulted by writing every word at start
  (`RecordBuffer::try_with_capacity`): a zeroed allocation isn't faulted in,
  and since the allocation isn't page-aligned, one write per page could miss
  the last.
- When it is full, recording stops and drops are counted.

**The dump: once, when the worker exits.**

- `begin_worker_process` (`bin/src/worker.rs`) reads `SOZU_LATENCY_TRACE_DIR`
  and `SOZU_LATENCY_TRACE_CAPACITY` and hands them to `TraceSettings::parse`
  (`lib/src/latency/dump.rs`); `lib` never reads the environment. No
  directory means no trace. A directory that doesn't exist, or a capacity that
  isn't a number between 1 and `MAX_CAPACITY`, fails the worker's start, so a
  traced run never silently runs untraced. The reason is logged before the
  worker returns, since the main process kills a worker whose channel closes
  before `main` could print it.
- Workers inherit the variables: `fork_main_into_worker`
  (`bin/src/worker.rs`) and `fork_main_into_new_main` (`bin/src/upgrade.rs`)
  exec without clearing the environment. A hot upgrade keeps the old master's
  environment, so changing them takes a master restart.
- The buffer is installed before `Server::run`, on the worker's thread, and
  never uninstalled: an uninstall and reinstall would charge the whole gap to
  the activity the loop was in.
- After `Server::run` returns (a soft stop, a hard stop, or the command
  channel closing), `latency::write_dump` writes the file while `server`, and
  its channel to the main process, is still alive, next to the log flush. The
  main process exits without waiting for its worker, which writes its dump as
  an orphan; `run.py` gives it 10 s (`wait_gone`) before a kill. A release
  build writes a full 3M-record buffer in about 0.2 s; a debug build is about
  seven times slower, so a debug build with a large buffer can run close to
  that allowance.
- The dump is lost when the worker dies with the main process rather than
  after it: a Ctrl-C in a terminal (SIGINT reaches the whole process group,
  and workers ignore only SIGTERM), or a main process running as PID 1 of a
  container, whose exit kills the rest of the namespace. A panic also unwinds
  past the dump, but a run that panics is invalid anyway. `run.py` sends
  SIGTERM to the main process only and runs Sōzu outside a container.
- A bad setting fails the worker's start, but with `worker_automatic_restart`
  on (its default) the main process restarts the worker in a loop rather than
  stop. The benchmark's config turns it off, and `run.py`'s `check_worker`
  then sees no worker.
- `sozu --version` lists `+latency-trace` in a build with the feature
  (`bin/build.rs`), so a run's metadata tells a traced binary from an
  untraced one; an untraced binary ignores `SOZU_LATENCY_TRACE_DIR`.
- The file is `latency-<pid>.bin`, written under a `.tmp` name and renamed,
  so a dump cut short by a kill shows up as a missing file, never as a
  truncated one. It is one JSON header line (`format`, `record_words`,
  `marks`, `records`, `dropped`, `activities`, `loop_ns`, `busy_buckets`,
  and an adjacent `tick_ns`/`wall_ns` pair to place ticks on the wall clock),
  then the records as little-endian `u64` words. The analysis checks the
  file's length against `records`.
- No command, protobuf message or configuration key is added, and nothing
  runs inside the event loop.
- **One traced step per proxy start.** The dump covers the whole proxy run,
  so the benchmark starts Sōzu once per traced step (about a second, against
  a 70 s step). Each traced step then also starts from a fresh worker. The
  records are cut to the step's measured window by their `RequestEpoll`, not
  by position: `run.py`'s route checks before the step land in the buffer
  too.
- **CPU, page faults and preemption come from `/proc`, not from the dump.**
  `run.py` already samples the worker's `/proc/<pid>/stat` every second, so
  it can read the CPU time and the minor-fault count over its CPU window (from
  the warm-up's end to one second before the step's end, on its one-second
  sampling grid), which the dump couldn't. `/proc/<pid>/schedstat` gives the
  on-CPU time and the run-queue wait in nanoseconds, and `/proc/<pid>/status`
  the involuntary context switches, which show preemption directly. All three
  are readable for the hardened worker without root.

**The analysis** (`analyze.py`, standard library only, as today). A review run
on 1.8M records of an earlier, larger format took about 23 s and 1.3 GB of
memory; T5 measures it again on this one. It computes:

- the cells of §2.2 from each complete, regular record, and the counts of the
  others (§2.3);
- exact percentiles (p50, p90, p99, p99.9, p99.99, max) of every cell and of
  the aggregates `total`, `sozu_own`, `os_wakeup` and `waiting_on_peers`.
  `os_wakeup` has its own line in every view and is never folded into
  `sozu_own`;
- the breakdown per total-latency band (≤ p50, p50–p90, p90–p99, p99–p99.9,
  > p99.9): the per-cell means, which add up to each band's mean total, and the
  cell that dominated the most requests in each band;
- exemplars sampled per band, plus the slowest records overall;
- the drops;
- the HAProxy-named groupings of §2.6, and `Ti`, which must never be negative
  on a session (a negative one means a mark from the previous request leaked
  into the next).

Sketch of its report:

```text
latency-trace  pid=12345  records=1 800 000 (incomplete 0, out of order 0)  window=60.0 s

aggregate                p50      p90      p99    p99.9      max
total                    …
sozu_own                 …
os_wakeup                …
waiting_on_peers         …

band (total)       n      mean   receive/busy  receive/work  route  upstream/running  upstream/sleeping  upstream/busy  forward  …  dominant
≤ p50          900 000     …     ·%            ·%            ·%     ·%                ·%                 ·%             ·%          upstream/running
p99–p99.9       16 200     …
```

## 5. Comparison with Melin's latency tracing

Melin (a separate project) traces latency with two features of its
`transport-core` and `server-runtime` crates: `latency-trace` for the
pipeline's stages and `tick-to-trade`, which implies it, for the full
decomposition. They are the starting point for this design.

| Melin | Gap | This design |
|---|---|---|
| Independent start→end pairs per stage | Stages can overlap or leave gaps; nothing checks that they add up | Timestamps at fixed marks; the cells are differences of consecutive marks, so they add up to the observed total by construction |
| One histogram per stage | Can't tell which stage makes the tail | Per-request records, so the tail can be decomposed in any way offline |
| `recv_ts` taken in user space, after the receive completes | Time before the receive is outside every stage | Kernel receive timestamps on the read paths (T6) |
| No reset | Warm-up is mixed into the results | Records carry their marks, so the warm-up is cut offline |
| 1 ns–100 ms range; larger values saturate | Upstream times can be seconds | `u64` nanosecond marks, no saturation |
| `SyncHistogram`, with an idle-path flush so quiet threads hand over their samples | Complexity a single-threaded worker doesn't need | A preallocated buffer per worker, dumped to a file |
| Zero-sized types when the feature is off | — | The module and its hook sites are compiled out without the feature |

## 6. Milestones

The trace's milestones are named `T0`–`T10`, so they don't collide with the
numbered milestones of the benchmark's `PLAN.md`. Each is one pull request on
the fork. The fork has no CI runs (its workflows target the upstream
`sozu-general` runners), so every check below runs locally.

| Milestone | Needed by |
|---|---|
| T0–T7 | S1, S2, S3 (HTTP/1.1, kept-alive) |
| T8, connection trace | S4 (no keep-alive) |
| T9, TLS | S5, S6 (HTTPS) |
| T10, HTTP/2 | the benchmark's phase 2 |

- **T0, this document.**
- **T1, core module** (`lib/src/latency/`, feature `latency-trace` in `lib`
  and `bin`, off by default):
  - `Tick`, `now` and the turn state (`record_epoll_wait`, `epoll_wait_entry`,
    `epoll_return`);
  - `Mark` and `RequestTrace`, the per-request marks;
  - `RecordBuffer`, and the thread-local buffer behind `install`, `record`,
    `with_buffer` and `uninstall`.

  The feature tables in `CLAUDE.md` and `doc/getting_started.md` gain the
  feature, with the `--all-features` warning. T1 also adds a 20-line
  measurement of the cost per clock read (`Instant::now` and a raw `rdtsc`),
  run on the benchmark host, which §7's TSC rule needs. Tests: first writes
  win, unset ticks are ignored, recording resets the trace and keeps partial
  traces, the record layout, and a full buffer that stops recording and counts
  drops.
- **T2, worker-loop accounting** in `Server::run` (`lib/src/server.rs`), which
  also calls `record_epoll_wait` with the ticks around `epoll_wait` (§2.5).
  Done; it records nothing until T3 installs the buffer.
- **T3, switch and dump**, done: `TraceSettings` and `write_dump`
  (`lib/src/latency/dump.rs`), and their use in `begin_worker_process`
  (`bin/src/worker.rs`): the environment variables are read at worker start,
  the buffer is installed before the event loop, and the dump is written once
  after it returns (§4). Tests: the settings' parsing and rejections, the dump
  format, and a real TCP worker loop that writes and reads back its dump
  (`tcp::latency_trace_tests`).
- **T4, HTTP/1.1 hooks**, enough for S1 and S2 (S3 needs the field of §2.2).
  Done:
  - the twelve marks of §2.1 at the sites listed there, each behind
    `#[cfg(feature = "latency-trace")]`: in `ConnectionH1::readable` and
    `ConnectionH1::writable` (`lib/src/protocol/mux/h1.rs`), through a
    `latency` field of `StreamParts`; in `Router::decide_after_gate`
    (`lib/src/protocol/mux/router.rs`); and in the `BackendStatus::Connecting`
    arm of `Mux::ready_inner` (`lib/src/protocol/mux/mod.rs`). The request's
    first three marks go on the first frontend read that returns bytes, not on
    the existing start check (`stream.metrics.start.is_none()`), which also
    fires on a wake-up that reads nothing; the response's first three go on
    the first backend read that returns bytes;
  - the dispatch tick, `Context::latency_dispatch`, set once at the start of
    `Mux::ready`;
  - `Stream::latency`, written out and reset by `latency::record` at the start
    of `Stream::generate_access_log`.

  End-to-end tests (`e2e/src/tests/latency_trace_tests.rs`): `sozu-e2e` gets
  an opt-in `latency-trace` feature that forwards to `sozu-lib`, so
  `cargo test --workspace` keeps building without it, and
  `Worker::start_new_worker_traced_owned` (`e2e/src/sozu/worker.rs`), whose
  worker thread installs a buffer and writes its dump after `Server::run`
  returns. Run locally: `cargo test -p sozu-e2e --features latency-trace`,
  plus clippy with the feature on. The tests read the dump and assert lower
  bounds and orderings, never exact durations:
  - two kept-alive requests on one connection, the second on the backend
    connection the first opened, each have every mark set and in order, each
    has its own request id, and the second's `RequestEpoll` is not before the
    first's `ResponseSent`;
  - a backend that answers 50 ms after it read the request puts at least
    50 ms between `Connected` and `ResponseEpoll`. `Connected` is marked
    before the request is written, so that bound is provable; `RequestSent`
    is read a little after the write, so a preemption between the two could
    shave the `upstream` cells alone below 50 ms;
  - a request head sent in two segments 200 ms apart puts at least 50 ms in
    `receive/work`, the multi-pass case of §2.2. The test's sleep starts
    before the worker dispatches the first read, so only part of it is a
    provable bound, and the 150 ms of slack is for a slow wake-up;
  - a request forwarded, then left by its client and dropped by its backend,
    writes an incomplete record: `RequestSent` is set and the response marks
    are not. (With the backend still open, Sōzu would wait for the response
    until `back_timeout`.)

  The access log isn't captured in e2e, so "one record per access-log line"
  is checked as one record per request, each with its own request id.
- **T5, benchmark plumbing** (branch `bench/http-latency`), before kernel
  timestamps, so T6's own perturbation has a reference:
  - `run.py` runs traced steps separately from the published ones, one step
    per proxy start, with the two environment variables set, and keeps each
    run's `latency-<pid>.bin`. The untraced reference runs of the overhead
    comparison also start the proxy once per step, so the comparison doesn't
    mix the feature with the fresh-start effect;
  - a traced step fails before it starts if `sozu --version` lacks
    `+latency-trace`, and after it if the worker didn't stop by itself
    (`run.py`'s `worker_stopped`), its dump is missing, or the dump's length
    doesn't match its `records`;
  - `run.py` reads the worker's CPU time, minor faults, run-queue wait and
    involuntary context switches from `/proc` at the measured window's start
    and end (§4);
  - `analyze.py` reads the dumps (§4), cuts the warm-up by `RequestEpoll`,
    computes the cells, and draws the band breakdown as stacked bars per rate
    with every cell (`asleep` as its own segment once T6 exists);
  - validity checks:
    - no incomplete or out-of-order record in S1, and as many records over the
      whole step as oha sent requests;
    - no negative `Ti` on any session;
    - `forward` has one mode, which shows each response was written in one
      pass (§2.2);
    - the minor-fault count stays flat over the measured window, and nothing
      is dropped;
    - the loop totals are divided by all the records of their dump, since
      they can't be cut by the warm-up (§2.5);
    - on means, `mean(client latency through Sōzu) − mean(baseline client
      latency)` against `mean(total − upstream/running − upstream/sleeping)`,
      with the residual reported as what the trace can't see;
  - overhead: S1 traced against a build without the feature, at three rates,
    comparing the client's latency and Sōzu's CPU per request;
  - the result depends on the load's burstiness, which the S1 findings'
    method review questions (oha's 1 ms bursts), so it is read with that
    review's conclusion.

  The first S1 and S2 breakdowns come out of this milestone, without the
  `asleep` cells, and with the queueing bounds of §2.2.
- **T6, kernel receive timestamps on plain sockets**, switchable on their own
  (`SOZU_LATENCY_TRACE_KERNEL_TS`), so T5's runs are the reference for their
  perturbation.
  - `SO_TIMESTAMPING` with `SOF_TIMESTAMPING_RX_SOFTWARE |
    SOF_TIMESTAMPING_SOFTWARE` (the receive flag alone produces no control
    message), set on the listener, which accepted sockets inherit, and on each
    backend socket.
  - Read through `recvmsg`: `plain_socket_read` (`lib/src/socket.rs`) is
    generic over `R: Read`, so it needs a `recvmsg` adapter that captures the
    control message. Linux only.
  - The timestamps are `CLOCK_REALTIME`. The delay is computed against a
    realtime read at the `epoll_wait` return, clamped to be non-negative and no
    larger than the interval since the previous return (a clock step), then
    subtracted from that return's tick. Comparing each timestamp with the
    `epoll_wait` call's entry splits the wait into `busy` and `asleep` (§2.4).
  - The kernel reports the timestamp of the last segment coalesced into the
    data read (a review test read 100 bytes of the first of two segments and
    got the second's timestamp, 50 ms later). For a request spread over several
    segments the origin is an upper bound; for S3's large responses the `busy`
    share on backend reads is a lower bound. S1's messages are one segment.
  - Its two marks and their cells are in §2.4.
  - Not yet verified: the cost of turning on receive timestamping, which
    enables it for the host's whole network stack.

  The breakdowns are then redrawn with the `asleep` cells.
- **T7, a bpftrace validation of T6**, a one-off on the benchmark host, run
  once T6 lands. It measures, independently, the time from data being queued
  on a Sōzu socket to the `epoll_wait` return, split by the call's entry into
  "worker busy" and "worker asleep", and compares the means with T6's `busy`
  and `asleep` cells. Run unchanged against HAProxy and nginx, it is also the
  cross-proxy comparison of socket-buffer time.
  - **Data queued:** `tracepoint:sock:sk_data_ready` (inside
    `sock_def_readable`, stable since kernel 6.3); keep the first unread
    arrival per socket. Never filter it by pid: on loopback the receive path
    runs inside the sender's `sendmsg`.
  - **The wait:** `fentry` and `fexit` on `do_epoll_wait`, filtered by the
    proxy's tgid (not `syscalls:sys_exit_epoll_wait`, which slows every
    syscall and misses a musl build's `epoll_pwait`).
  - **The read:** `tcp_recvmsg` entry, filtered by tgid, clears the pending
    arrival.
  - **Direction-aware filters:** frontend sockets by local port (`skc_num`)
    equal to the listener's, backend sockets by remote port (`skc_dport`)
    equal to the backend's; both are parameters, since `run.py` allocates
    them per start. Listening and non-TCP sockets are excluded.
  - **Perturbation:** each rate runs with and without the probe; the run is
    valid if the client's p50 and p99 stay within the repetition spread (10 %)
    and the proxy's CPU per request within 3 %. Fixed rates below the knee
    (5k, 10k, 20k req/s), where latency is monotonic.
  - The probe stamps earlier than T6 and keeps the first arrival, where T6
    reports the last coalesced segment; the two agree for single-segment
    messages, within a few microseconds.
- **T8, the connection trace**, before S4: accept (including the accept-queue
  wait `accept_queue.wait_time` already measures) and the first request's
  start, giving HAProxy's `Th` for plain connections. A first byte can arrive
  before `accept()` returns: with T6, the interval from its kernel timestamp to
  the accept belongs to the connection, and the request's origin is clamped to
  the accept.
- **T9, TLS**, before S5 and S6: kernel timestamps on the TLS read path
  (`rustls_socket_read`, `lib/src/socket.rs`), the handshake in the connection
  trace next to `TlsHandshake::record_handshake_duration_ms`
  (`lib/src/protocol/rustls.rs`), and `ResponseSent` marked when the last record is
  flushed to the socket.
- **T10, HTTP/2**, with the benchmark's phase 2: the marks per stream (the
  dispatch is the session's, shared by every stream it serves in that pass)
  and the H2 preface in the connection trace.

## 7. Overhead, and the TSC

Estimates; T5 measures the real figure.

- About 8 clock reads per request: one per pass for the dispatch tick, and one
  for each of `RequestHeaders`, `Routed`, `Connected`, `RequestSent`,
  `ResponseHeaders` and `ResponseSent`. The four `epoll_wait` marks reuse the
  turn's ticks. At 28.2 ns per `Instant::now` (measured by a review on a Zen 3
  desktop), that is about 0.23 µs.
- One 120-byte record per request, a few tens of nanoseconds (a review
  measured 5–50 ns for a 176-byte record of an earlier format).
- Four clock reads per loop turn for the loop accounting (§2.5), at about two
  turns per request at low rates: about 0.23 µs, shared by more requests per
  turn as the rate rises.
- With T6: `recvmsg` and a control-message parse instead of `recv`, and one
  realtime read per turn.

That makes roughly 0.5 µs per request at low rates before T6, about 1.5 % of
Sōzu's 34–38 µs, almost all of it clock reads.

**The TSC, only if measured.** A TSC read cost 11.1 ns in the same review, so
it would save about 0.14 µs per request on the trace's own reads, and as much
again on the loop accounting's at low rates. It is added only if T5 measures the
trace's overhead above 3 % of Sōzu's CPU per request with clock reads more than
half of it. If it is, it goes behind the same `Tick` type:

- on `cfg(all(target_os = "linux", target_arch = "x86_64"))` only, with
  `Instant` everywhere else and in tests;
- gated at worker start on CPUID's invariant TSC and the kernel's clock source
  being `tsc`, re-checked when the dump is written;
- hand-rolled: `_rdtsc` is `unsafe` on Rust 1.95, so one `unsafe` block with an
  invariant comment and a test. `quanta` lacks the clock-source check, and
  `minstant` and `fastant` fall back to the wall clock and calibrate before
  `main` in every process;
- converted to nanoseconds once per reading with a monotone multiply-shift
  from a bracketed calibration against `CLOCK_MONOTONIC`, so sums stay exact.

## 8. Decisions

- **Opt-in twice, diagnostic only**: the Cargo feature, the run-time
  directory, and traced runs kept apart from published curves.
- **Fork-only for now.** Upstreaming is decided at the end.
- **The trace doesn't feed the access log.** It could later: the marks are
  plain timestamps.
- **The `asleep` cells have their own line in every view**, apart from
  `sozu_own`. They appear once kernel timestamps exist (T6).
- **Timestamps at fixed marks, analysed offline** (§2, §4).
- **`Instant` first; the TSC only above a measured threshold** (§7).
- **No outcomes or flags.** Incomplete and out-of-order records are excluded
  and counted (§2.3).
- **One dump, when the worker exits**, one traced step per proxy start, with
  CPU, faults and preemption read from `/proc` (§4).
- **S1 and S2 first, then each piece before the scenario that needs it** (§6).
  S3 needs the in-pass time field of §2.2.

These reverse earlier decisions of this document:

| Earlier decision | Now | Why |
|---|---|---|
| ~41 HDR histograms per worker, bands and exemplars kept in process, `u32` counts, V2 serialization | Raw records, analysed offline | 5–50 ns per request instead of 170–570 ns, no rebuild for new questions, exact percentiles, and no V2 decoder to write in Python |
| A quantized HAProxy view, compared on means | HAProxy's names only | HAProxy truncates to whole milliseconds, so at S1's scale its timers are mostly 0 |
| A queueing gate deciding whether kernel timestamps come early | No gate; kernel timestamps (T6) always, validated by bpftrace (T7) | The `asleep` cells need kernel timestamps, so the gate only chose an order |
| The TSC as the clock | `Instant` first, the TSC above a threshold | The TSC saves a few tenths of a microsecond per request, measured after the TSC decision, in runs that are now diagnostic only |
| A `HeadOfLine` kind and a backward phase edge for 1xx responses | Neither: such requests make incomplete or out-of-order records (§2.3) | The benchmark never pipelines or sends `Expect`; the backward edge was also wrong, since after a `100 Continue` the request body is still uploading |
| Measuring the overhead with the feature built in but switched off | Traced against not built in | That is the comparison that matters |
| A run-time cursor per request: (phase, kind) cells, passes with disabled, outside and active states, clamping, the waited-on side | Timestamps at twelve marks; cells computed offline | Far less code for the same S1 breakdown. Loses the work/wait split inside a cell that spans several passes, which S1 doesn't have (§2.2) |
| Six outcomes and six flags per record | None; a record's marks show whether it is complete and in order | The benchmark produces only proxied requests, and the classification needed a decision at every way a request ends |
| An `unseen_bound` per request | Dropped | The `epoll_wait` entry marks bound the queueing until T6 (§2.2), and kernel timestamps (T6) measure it |
| Zero-sized stand-ins for a build without the feature | The module and its hook sites are `#[cfg(feature = "latency-trace")]` | Less code, and nothing is compiled without the feature |
| A `Recorder` loop activity measuring the trace's bookkeeping | Dropped | Its two clock reads cost more than the record write they would time |
| A separate on/off switch (`set_enabled`) | Installing the record buffer turns recording on | One switch instead of two that must agree |
| A dump on each `sozu metrics clear`, with sequence numbers, a reset rule, CPU and fault readings inside Sōzu, and `--timeout` on the CLI | One dump when the worker exits; one traced step per proxy start; CPU, faults and preemption from `/proc` | About half the code and nothing inside the event loop. The on-demand dump's loop totals also included the warm-up, and `/proc` covers exactly the measured window, which the dump couldn't |

## 9. Open questions

None at the moment.

## 10. Revision history

Items 1–6 on 2026-11-26.

1. First draft.
2. After a first review: clamped ticks, "at least this phase" hooks, traces
   finished in `Stream::generate_access_log`, the kinds split, outcomes and
   flags, the unseen window, the loop accounting as its own type, corrected
   hook sites and kernel facts, and export through a file.
3. The user's decisions: the run-time switch, HAProxy alignment, the TSC, a
   queueing gate, milestones mapped to the benchmark's scenarios, fork-only.
4. After a second review: the HAProxy mapping corrected, the gate reworked,
   the TSC reader specified, the switch read once per worker, traced runs made
   diagnostic.
5. The trace doesn't feed the access log; `Asleep` gets its own line.
6. After a third review, simplified: the reversals of §8, plus a non-generic
   `RequestTrace`, a flat loop accounting with a `Metrics` activity, no
   generation counter, no reachable-kinds map, no debug `Drop` check, and a
   shorter document.
7. After a review of T1's code, on 2026-11-27: the pass gains disabled and
   outside states, so a worker that doesn't trace pays one branch per hook and
   a hook between passes is caught; the `epoll_wait` returns reach passes
   through a thread-local turn state; the side a wait is charged to is decided
   once per pass, by the wrapper; `Mux::shutting_down` joins the wrappers;
   `start` derives the origin and the trace keeps the previous end; finishing
   an idle trace is silent; `push` takes the trace by value; the end stamp
   (`mark_end`) is gone, since the trace ends where it is finished.
8. On 2026-11-27, simplified again: the run-time cursor is replaced by
   timestamps at ten marks, computed into cells offline; outcomes, flags and
   `unseen_bound` are dropped; the module is compiled only with its feature.
   §2, §3, §4, §6 and §7 are rewritten accordingly.
9. After a review of the marks design, on 2026-11-27: the `epoll_wait` entry
   marks move from T6 to T4, because `upstream/backend` otherwise held Sōzu's
   own queueing; the cell is split into `upstream/running` and
   `upstream/sleeping`, with the bounds of §2.2. The record is written and the
   trace reset in one call; any marked trace writes a record, so incomplete
   ones are counted rather than dropped; the request's first marks go on the
   first read that returns bytes. The record buffer is thread-local, and
   installing it is the on switch. §2.3's lists are corrected, S3 is out of
   T4's scope until the in-pass time field exists, the `Recorder` activity is
   dropped, and §4 and §7's figures are updated.
10. T2 landed, on 2026-11-27: the loop accounting has four activities
    (`Idle`, `Dispatch`, `Other`, `Metrics`) entered at five points per turn
    for four clock reads; the `AccessLog` activity is left out, since the
    benchmark doesn't log requests.
11. After a review of T2, on 2026-11-27: the loop accounting is taken, not
    cleared, by the dump, and T3 never uninstalls the buffer mid-run, so no
    interval is charged to the wrong window; §2.5 corrects what the thread's
    CPU time shows and notes that the totals can't be cut offline; the bucket
    index is `ilog2`, `turns` is the buckets' sum, and a test runs a real TCP
    worker loop with recording on.
12. T3 landed, on 2026-11-27, as a dump written once when the worker exits
    rather than on `sozu metrics clear`, after an independent review of the two
    options: one traced step per proxy start, CPU, faults and preemption read by
    `run.py` from `/proc`, and a fixed maximum capacity.
13. After a review of T3, on 2026-11-27: `sozu --version` lists
    `latency-trace`; §4 lists the ways a dump is lost (Ctrl-C in a terminal, a
    main process as PID 1 of a container, a panic) and the restart loop a bad
    setting causes with `worker_automatic_restart` on; the code left over from
    the on-demand dump (`RecordBuffer::clear`, `LoopAccounting`'s `Default`) is
    removed; `write_dump` takes the buffer once, and the header's arrays are
    printed with `Debug`; an empty capacity means the default.
14. T4 landed, on 2026-11-27: the H1 marks, the dispatch tick, the record in
    `Stream::generate_access_log`, and four e2e tests on a traced worker. The
    split-head test asserts part of its injected delay, since the rest isn't a
    provable bound; the slow-backend test measures from `Connected`, which
    precedes the write; and the abort test drops the backend too, since Sōzu
    otherwise waits for the response until `back_timeout`. A review then
    corrected §2.3's account of pipelined requests, of Sōzu's own answers and
    of the shutdown drive's reads.
