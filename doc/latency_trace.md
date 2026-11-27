# Latency trace: a per-stage breakdown of request latency

**Status:** in progress. T1, the core module (`lib/src/latency/`), is
implemented; nothing calls it yet. Written 2026-11-26, revised after four
independent reviews, and simplified on 2026-11-27 (§10). It lives on the `pierre-l/sozu`
fork; whether to propose it upstream will be decided once it is complete.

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
  `SOZU_LATENCY_TRACE_DIR` names a dump directory (§4). Unset, no buffer is
  allocated, no clock is read, and each hook costs one predictable branch.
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
offline (§4) as the differences between consecutive marks. Those intervals
tile the request's observed life with no gap and no overlap, so

```text
Σ cells == ResponseSent − RequestEpoll
```

holds by construction: it is a telescoping sum.

| # | Mark | The request reached it when | Hook (T4) |
|---|---|---|---|
| 1 | `RequestEpoll` | the `epoll_wait` call that reported its first bytes returned | `ConnectionH1::readable` (`lib/src/protocol/mux/h1.rs`) at request start, from the turn state |
| 2 | `RequestDispatch` | the session was dispatched for that event | the same hook, from the pass's entry tick |
| 3 | `RequestHeaders` | its headers were parsed | `ConnectionH1::readable` |
| 4 | `Routed` | routing, Basic auth, the IP gate and header edits were done | `Router::decide_after_gate` (`lib/src/protocol/mux/router.rs`) |
| 5 | `Connected` | its backend connection was usable | `Router::decide_after_gate` for a reused connection (S1's path), the `BackendStatus::Connecting` writable arm of `Mux::ready_inner` (`lib/src/protocol/mux/mod.rs`) for a fresh dial |
| 6 | `RequestSent` | it was fully written to the backend socket | `ConnectionH1::writable` |
| 7 | `ResponseEpoll` | the `epoll_wait` call that reported the first response bytes returned | `ConnectionH1::readable` on the backend, from the turn state |
| 8 | `ResponseDispatch` | the session was dispatched for that event | the same hook, from the pass's entry tick |
| 9 | `ResponseHeaders` | the response headers were parsed | `ConnectionH1::readable` on the backend |
| 10 | `ResponseSent` | its last response byte was written to the client socket | `ConnectionH1::writable`, after the 1xx and 101 handling |

**Where the ticks come from.**

- The event loop records each `epoll_wait` return (`latency::record_epoll_return`,
  called by `Server::run` from T2). This state is thread-local because a
  worker is one thread and `ProxySession::ready` carries no tick. E2E workers
  are threads of one process, so each has its own.
- The session's `Mux::ready` wrapper reads the clock once when it is
  dispatched and keeps that tick in the mux `Context`. The two hooks that mark
  a dispatch copy it.
- Every other mark reads the clock where it is written.

**The record** is written in `Stream::generate_access_log`
(`lib/src/protocol/mux/stream.rs`), which every way a request ends reaches.
That keeps one record per access-log line. A stream that was never traced has
no `RequestEpoll` and writes no record.

### 2.2 Cells

The analysis names each interval between consecutive marks:

| Cell | Computed as | What it is in S1 |
|---|---|---|
| `receive/busy` | `RequestDispatch − RequestEpoll` | the worker serving other sessions before this one |
| `receive/work` | `RequestHeaders − RequestDispatch` | reading and parsing the request |
| `route` | `Routed − RequestHeaders` | routing, auth, the IP gate, header edits |
| `connect` | `Connected − Routed` | zero on a reused connection |
| `send` | `RequestSent − Connected` | writing the request to the backend |
| `upstream/backend` | `ResponseEpoll − RequestSent` | the backend's think time and the network, plus the rest of the request's pass |
| `upstream/busy` | `ResponseDispatch − ResponseEpoll` | the worker serving other sessions before this one |
| `response_head/work` | `ResponseHeaders − ResponseDispatch` | reading and parsing the response headers |
| `forward` | `ResponseSent − ResponseHeaders` | writing the response to the client |

The aggregates are sums of cells:

- `sozu_own`: the two `busy` cells and every cell Sōzu works through;
- `waiting_on_peers`: `upstream/backend`;
- `os_wakeup`: the `asleep` cells of T6.

**What this gives up.** A cell that spans several passes is one number, not
split into work and waiting. In S1 each side of a request takes one pass, so
nothing is lost. It matters for S3's large responses and for slow clients:
`forward` then mixes writing with waiting on the client, and `send` mixes
writing with backend backpressure. If S3 needs that split, a per-request count
of passes or a sum of work time can be added as extra fields.

### 2.3 Irregular requests

There are no outcome categories or flags. A record is **complete** if all ten
marks are set, and **regular** if they are in order. The analysis keeps the
complete, regular records and counts the rest:

- an aborted request, a timeout, or an answer Sōzu generated itself misses its
  later marks;
- a request whose hooks fired out of order breaks the order.

The benchmark should produce no others. Its requests are GETs without a body or
`Expect` header, its backend never fails, and oha waits for each response
before sending the next request on a connection. The analysis also checks that
the number of kept records matches the number of requests oha sent in the
window, so excluding records can't hide a surprise.

Three paths it can't detect, which the benchmark doesn't produce:

- **A pipelined request** has no `epoll_wait` event of its own: its first two
  marks are set to the tick at which the keep-alive recycle branch of
  `ConnectionH1::writable` parses it.
- **A 1xx response:** the first write of `ResponseHeaders` is the interim
  response's, so the final response's think time lands in `forward`.
- **A connect retry or a replay on a fresh backend:** the first writes win, so
  the retry's time lands in a later cell.

### 2.4 Kernel timestamps (T6)

Without them, the time a request's bytes spend in the socket buffer before the
`epoll_wait` return is outside the trace, so the observed total is short. T6
adds four marks:

- `RequestArrival` and `ResponseArrival`: the kernel's receive timestamps of
  the first bytes;
- `RequestWaitEntry` and `ResponseWaitEntry`: when that turn's `epoll_wait`
  call was entered.

The interval from the arrival to the `epoll_wait` return is split at the
entry. What arrived while the worker was running is `busy`; what arrived while
it slept is `asleep`.

### 2.6 The worker-loop accounting

The worker thread's wall time is split separately from requests, since loop
activities recur every turn and never finish. `Server::run` stamps three
loop-level boundaries per turn; the rest are leaf accumulators measured where
they happen and subtracted from `Dispatch`:

| Activity | Covers |
|---|---|
| `Idle` | blocked in `epoll_wait`, bounded by the clock read `Server::reset_loop_time_and_get_timeout` already makes and the existing `after_epoll` read |
| `Dispatch` | sessions' passes |
| `Metrics` | the dozen-odd `gauge!` updates and the metrics send of each turn, a per-turn fixed cost that is a prime suspect for Sōzu's CPU per request at low rates |
| `AccessLog` | rendering and writing access-log records (off in the benchmark, which runs `log_level = "warn"`) |
| `Recorder` | writing the record, so the trace's overhead is measured in band |
| `Other` | the rest: accept queue, timers, command channel, housekeeping |

Each activity keeps cumulative nanoseconds and a count. Each turn's non-idle
time goes into a fixed array of 64 power-of-two buckets. The dump also reads
the thread's CPU time (`CLOCK_THREAD_CPUTIME_ID`): wall time outside `Idle` is
not CPU time, and the difference shows preemption.

This explains the `busy` cells (what the worker did while a ready request
waited) and splits the 34–38 µs of CPU per request.

### 2.7 HAProxy's timer names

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
| `Tr` | `send + upstream/backend + upstream/busy + response_head/work` |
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
- **No stray durations:** `Tick` is a newtype holding nanoseconds since the
  worker started, read from `Instant` (§7 for the TSC). `latency::now` and
  `latency::epoll_return` are the only ways to get one, and there is no
  subtraction at run time at all. Zero means "unset": `latency::now` returns
  zero on a worker that doesn't trace, so a mark written there is ignored.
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
| 10 | the marks of §2.1 in order, nanoseconds since worker start, 0 when unset |

That is 13 words, 104 bytes; T6 adds four. The dump header lists the mark
names, so the analysis never hard-codes the layout. The request id is what the
access log prints, so in e2e tests every record can be matched to its log
line. The benchmark runs without access logs, so there the session id and the
`RequestEpoll` mark are the keys.

**The buffer.**

- Its capacity is a parameter, set with the directory
  (`SOZU_LATENCY_TRACE_CAPACITY`, in records). E2E workers are threads of the
  test process (`Worker::start_new_worker`, `e2e/src/sozu/worker.rs`), so each
  test sets a small capacity.
- A 70 s benchmark step at 30k req/s is 2.1M records, about 220 MB. Sōzu's
  resident memory in a traced run therefore goes from about 14 MB to a few
  hundred.
- It is anonymous memory, prefaulted by writing every word at start
  (`RecordBuffer::try_with_capacity`): a zeroed allocation isn't faulted in,
  and since the allocation isn't page-aligned, one write per page could miss
  the last. The dump reports the worker's minor-fault count, which must stay
  flat over a step.
- `RecordBuffer::try_with_capacity` returns an error for a capacity that
  can't be allocated, so T3 can reject a bad environment value.
- When it is full, recording stops and drops are counted. It writes its words
  little-endian (`RecordBuffer::write_to`).

**The dump.**

- `SOZU_LATENCY_TRACE_DIR` and `SOZU_LATENCY_TRACE_CAPACITY` are read once, in
  `begin_worker_process` (`bin/src/worker.rs`), and passed into `Server`; `lib`
  never reads the environment. Workers inherit them: `fork_main_into_worker`
  and `fork_main_into_new_main` (`bin/src/upgrade.rs`) exec without clearing
  the environment. A hot upgrade keeps the old master's environment, so
  changing them takes a master restart.
- A worker built with the feature handles `sozu metrics clear`
  (`MetricsConfiguration::Clear`, already handled by `LocalDrain::configure` in
  `lib/src/metrics/local_drain.rs`) by writing its buffer and loop accounting
  to a file, then resetting both. It also writes the file when it shuts down.
  No command, protobuf message or configuration key is added.
- The file is `latency-<pid>-<worker id>-<sequence>.bin`, written under a
  temporary name and renamed, so several dumps from one proxy start never
  overwrite each other. Its header holds a format version, the cell names, the
  mark names, the record and drop counts, the loop accounting, the fault and
  CPU-time readings, and one (tick, wall-clock) pair.
- **The benchmark dumps only at the end of a step.** A step is one 70 s oha
  run whose first 10 s are discarded, so a "clear after warm-up" would fire
  under load and write about 30 MB inside the measured window. The warm-up is
  cut offline by each record's `RequestEpoll` instead, as `analyze.py` already
  does for oha's rows.
- A dump of several hundred MB takes a fraction of a second on tmpfs, against
  a CLI timeout of 1 s by default (`ctl_command_timeout`), so `run.py` passes
  `--timeout`.

**The analysis** (`analyze.py`, standard library only, as today). A review run
on 1.8M records took about 23 s and 1.3 GB of memory. It computes:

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
- the HAProxy-named groupings of §2.7, and `Ti`.

Sketch of its report:

```text
latency-trace  worker=0  records=1 800 000 (incomplete 0, out of order 0)  window=60.0 s

aggregate                p50      p90      p99    p99.9      max
total                    …
sozu_own                 …
os_wakeup                …
waiting_on_peers         …

band (total)       n      mean   receive/busy  receive/work  route  upstream/backend  upstream/busy  forward  …  dominant
≤ p50          900 000     …     ·%            ·%            ·%     ·%                ·%             ·%          upstream/backend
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
  - `Tick`, `now` and the turn state (`set_enabled`, `record_epoll_return`,
    `epoll_return`);
  - `Mark` and `RequestTrace`, the per-request marks;
  - `RecordBuffer`.

  The feature tables in `CLAUDE.md` and `doc/getting_started.md` gain the
  feature, with the `--all-features` warning. T1 also adds a 20-line
  measurement of the cost per clock read (`Instant::now` and a raw `rdtsc`),
  run on the benchmark host, which §7's TSC rule needs. Tests: first writes
  win, unset and disabled ticks are ignored, the record layout, and a full
  buffer that stops recording and counts drops.
- **T2, worker-loop accounting** in `Server::run` (`lib/src/server.rs`), which
  also calls `record_epoll_return`.
- **T3, switch and dump**: the environment variables (`set_enabled` at worker
  start), `sozu metrics clear`, the shutdown dump, the file format (§4).
- **T4, HTTP/1.1 hooks**, enough for S1–S3:
  - the ten marks of §2.1 at the sites listed there;
  - the dispatch tick in `Mux::ready`;
  - the record write in `Stream::generate_access_log`;
  - a reset of the trace when a new request starts in a slot.

  End-to-end tests: `sozu-e2e` gets an opt-in `latency-trace` feature that
  forwards to `sozu-lib`, so `cargo test --workspace` keeps building without
  it. Run locally: `cargo test -p sozu-e2e --features latency-trace`, plus
  clippy with the feature on. The tests read the dump and assert lower bounds:
  - a backend that sleeps 50 ms puts at least 50 ms in `upstream/backend`;
  - a request sent in two segments 30 ms apart puts at least 30 ms in
    `receive/work` (the multi-pass case of §2.2);
  - a kept-alive request on a reused connection has every mark set and in
    order;
  - an aborted request writes an incomplete record;
  - one record per access-log line, matched by request id.
- **T5, benchmark plumbing** (branch `bench/http-latency`), before kernel
  timestamps, so T6's own perturbation has a reference:
  - `run.py` runs traced steps separately from the published ones, sets the
    two environment variables, dumps at the end of each step with `--timeout`,
    and keeps the files;
  - `analyze.py` reads the dumps (§4), cuts the warm-up by `RequestEpoll`,
    computes the cells, and draws the band breakdown as stacked bars per rate
    with every cell (`asleep` as its own segment once T6 exists);
  - validity checks:
    - no incomplete or out-of-order record in S1, and as many records as oha
      sent requests in the window;
    - the minor-fault count stays flat, and nothing is dropped;
    - on means, `mean(client latency through Sōzu) − mean(baseline client
      latency)` against `mean(total − upstream/backend)`, with the residual
      reported as what the trace can't see;
  - overhead: S1 traced against a build without the feature, at three rates,
    comparing the client's latency and Sōzu's CPU per request, next to the
    `Recorder` activity's in-band figure;
  - the result depends on the load's burstiness, which the S1 findings'
    method review questions (oha's 1 ms bursts), so it is read with that
    review's conclusion.

  The first S1–S3 breakdowns come out of this milestone, without `Asleep`.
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
    `epoll_wait` call's entry splits the wait into `Busy` and `Asleep`.
  - The kernel reports the timestamp of the last segment coalesced into the
    data read (a review test read 100 bytes of the first of two segments and
    got the second's timestamp, 50 ms later). For a request spread over several
    segments the origin is an upper bound; for S3's large responses the `Busy`
    share on backend reads is a lower bound. S1's messages are one segment.
  - Its four marks are listed in §2.4.
  - Not yet verified: the cost of turning on receive timestamping, which
    enables it for the host's whole network stack.

  The S1–S3 breakdowns are then redrawn with `Asleep`.
- **T7, a bpftrace validation of T6**, a one-off on the benchmark host, run
  once T6 lands. It measures, independently, the time from data being queued
  on a Sōzu socket to the `epoll_wait` return, split by the call's entry into
  "worker busy" and "worker asleep", and compares the means with T6's `Busy` and
  `Asleep`. Run unchanged against HAProxy and nginx, it is also the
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
  (`lib/src/protocol/rustls.rs`), and `Forward` ending when the last record is
  flushed to the socket.
- **T10, HTTP/2**, with the benchmark's phase 2: the marks per stream (the
  dispatch is the session's, shared by every stream it serves in that pass)
  and the H2 preface in the connection trace.

## 7. Overhead, and the TSC

Estimates; T5 measures the real figure.

- About 8 clock reads per request: one per pass for the dispatch tick, and one
  for each of `RequestHeaders`, `Routed`, `Connected`, `RequestSent`,
  `ResponseHeaders` and `ResponseSent`. The `epoll_wait` marks reuse the
  turn's tick. At 28.2 ns per `Instant::now` (measured by a review on a Zen 3
  desktop), that is about 0.23 µs.
- One 104-byte record per request: a review microbenchmark measured 5–50 ns
  for a record of that size.
- About 6 clock reads per loop turn for the loop accounting.
- With T6: `recvmsg` and a control-message parse instead of `recv`, and one
  realtime read per turn.

That makes roughly 0.3 µs per request before T6, about 1 % of Sōzu's
34–38 µs, most of it clock reads.

**The TSC, only if measured.** A TSC read cost 11.1 ns in the same review, so
it would save about 0.2 µs per request. It is added only if T5 measures the
trace's overhead above 3 % of Sōzu's CPU per request with clock reads more than
half of it. If it is, it goes behind the same `Tick` type:

- on `cfg(all(target_os = "linux", target_arch = "x86_64"))` only, with
  `Instant` everywhere else and in tests;
- gated at worker start on CPUID's invariant TSC and the kernel's clock source
  being `tsc`, re-checked at each dump;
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
- **`Asleep` has its own line in every view**, apart from `sozu_own`. It
  appears once kernel timestamps exist (T6).
- **Timestamps at fixed marks, analysed offline** (§2, §4).
- **`Instant` first; the TSC only above a measured threshold** (§7).
- **No outcomes or flags.** Incomplete and out-of-order records are excluded
  and counted (§2.3).
- **S1–S3 first, then each piece before the scenario that needs it** (§6).

These reverse earlier decisions of this document:

| Earlier decision | Now | Why |
|---|---|---|
| ~41 HDR histograms per worker, bands and exemplars kept in process, `u32` counts, V2 serialization | Raw records, analysed offline | 5–50 ns per request instead of 170–570 ns, no rebuild for new questions, exact percentiles, and no V2 decoder to write in Python |
| A quantized HAProxy view, compared on means | HAProxy's names only | HAProxy truncates to whole milliseconds, so at S1's scale its timers are mostly 0 |
| A queueing gate deciding whether kernel timestamps come early | No gate; kernel timestamps (T6) always, validated by bpftrace (T7) | `Asleep` needs kernel timestamps, so the gate only chose an order |
| The TSC as the clock | `Instant` first, the TSC above a threshold | The TSC saves about 0.2 µs per request, measured after the TSC decision, in runs that are now diagnostic only |
| A `HeadOfLine` kind and a backward phase edge for 1xx responses | Flags, and excluded from the main class | The benchmark never pipelines or sends `Expect`; the backward edge was also wrong, since after a `100 Continue` the request body is still uploading |
| Measuring the overhead with the feature built in but switched off | Traced against not built in | That is the comparison that matters |
| A run-time cursor per request: (phase, kind) cells, passes with disabled, outside and active states, clamping, the waited-on side | Timestamps at ten marks; cells computed offline | Far less code for the same S1 breakdown. Loses the work/wait split inside a cell that spans several passes, which S1 doesn't have (§2.2) |
| Six outcomes and six flags per record | None; a record's marks show whether it is complete and in order | The benchmark produces only proxied requests, and the classification needed a decision at every way a request ends |
| An `unseen_bound` per request | Dropped | Kernel timestamps (T6) measure that interval |
| Zero-sized stand-ins for a build without the feature | The module and its hook sites are `#[cfg(feature = "latency-trace")]` | Less code, and nothing is compiled without the feature |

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
