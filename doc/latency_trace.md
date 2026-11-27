# Latency trace: a per-stage breakdown of request latency

**Status:** in progress. T1, the core module (`lib/src/latency/`), is
implemented and reviewed; nothing calls it yet. Written 2026-11-26 and revised
after four independent reviews (§10). It lives on the `pierre-l/sozu`
fork; whether to propose it upstream will be decided once it is complete.

This document is the design for a `latency-trace` build feature. The feature
breaks each request's time inside a Sōzu worker into cells that add up exactly
to the request's observed total. It exists to answer one question: **which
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
  by default. A build without it compiles none of it (§3 proves the types are
  zero-sized). The release builds (the Dockerfile, the RPM and Arch packages)
  select their features explicitly
  (`--no-default-features --features jemallocator,<provider>`) and don't name
  it. A `--all-features` build includes it, so the feature tables in
  `CLAUDE.md` and `doc/getting_started.md` get the same warning as `e2e-hooks`
  when it lands.
- **At run time.** A build with the feature records nothing until
  `SOZU_LATENCY_TRACE_DIR` names a dump directory (§4). Unset, no buffer is
  allocated and each hook costs one predictable branch.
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

### 2.1 One cursor per request

A worker is single-threaded, so a request's life inside it is one timeline.
Each request carries a cursor `(phase, kind, since)`. A transition closes the
current cell at `t` and opens the next one at the same `t`. The cells therefore
cover the request's observed lifetime with no gap and no overlap:

```text
Σ cells == end − origin
```

holds by construction. A cell is a (phase, kind) pair: the phase says *where*
in the request the time goes, the kind says *why* it passes.

**Retroactive ticks are clamped.** Some transitions are stamped with a time
from the past (the `epoll_wait` return that reported an event, a pass's exit, a
kernel receive timestamp), which can be older than the cursor's `since`:

- one session dispatched twice in the same turn, once for its frontend token
  and once for a backend token (see `Server::ready`);
- a pass that no epoll event of this turn started (`Server::resume_yielded_sessions`,
  or `Server::timeout` running `ready` because of `ProxySession::needs_ready_pass`);
- a keep-alive request read in the pass that finished the previous one;
- a kernel timestamp older than the transition that opened the current cell.

Every retroactive tick is clamped to `max(tick, since)`, and a new request's
origin to at least the previous trace's end on the connection. Clamps are
counted and flagged.

### 2.2 Phases

Declaration order is the request's order. Hooks mean **"at least this phase"**:
`advance_to(t, phase)` moves the cursor to `max(current, phase)`, so a hook that
fires again for an earlier phase (a connect retry, `ReplayOnFreshBackend`) is a
no-op. There is no backward edge.

| # | Phase | Ends when |
|---|---|---|
| 1 | `Receive` | the request headers are parsed |
| 2 | `Route` | a backend is chosen: routing, Basic auth, the IP gate, header edits (`Router::plan_connect`, `Router::plan_connect_resume`, `lib/src/protocol/mux/router.rs`; `Mux::consult_ip_gate`, `lib/src/protocol/mux/mod.rs`) |
| 3 | `Connect` | the backend connection is usable: decided in `Router::decide_after_gate` for a reused connection (S1's path, so this phase is zero), completed in the `BackendStatus::Connecting` writable arm of `Mux::ready_inner` for a fresh dial |
| 4 | `Send` | the request is fully written to the backend socket |
| 5 | `Upstream` | the first response byte is read from the backend |
| 6 | `ResponseHead` | the response headers are parsed |
| 7 | `Forward` | the last response byte is written to the client socket (on TLS, the last record flushed to the socket) |

**Where a trace starts.** A request's origin is the arrival of its first byte:
the `epoll_wait` return that reported the read, or with kernel timestamps (T6)
the kernel's receive timestamp. A pipelined request, which the keep-alive
recycle branch of `ConnectionH1::writable` (`lib/src/protocol/mux/h1.rs`)
parses from the leftover front buffer, starts at that branch's tick and is
flagged `pipelined`. That start hook is required even though pipelined
requests are excluded (§2.5): the same pass routes the request, and without it
the routing hooks would land on an idle trace.

**Where a trace ends.** A trace ends where it is *finished*, in
`Stream::generate_access_log` (`lib/src/protocol/mux/stream.rs`), which every
way a request ends reaches: normal completion, the timeouts of
`Mux::timeout_inner`, `Mux::close` through `Mux::log_and_recycle_open_streams`,
and every early `Close` or `Upgrade` return of `Mux::ready_inner`. On normal
completion that call comes right after the final response's last byte is
written: it sits after the 1xx and 101 handling of `ConnectionH1::writable`,
whose interim arms return from inside the response-completed block, so the
trace never ends on an interim response. Hence the invariant **one trace record
per access-log line**. `generate_access_log` also runs for streams that were
never traced; finishing an idle trace returns nothing, silently.

### 2.3 Kinds

| Kind | Meaning |
|---|---|
| `Work` | inside a pass of this session |
| `Busy` | the request could progress, but the worker runs something else: from the `epoll_wait` return to this session's dispatch, a session that yielded on the loop budget (`loop_budget_yielded`, `lib/src/protocol/mux/mod.rs`), and with kernel timestamps the time from arrival to the `epoll_wait` call |
| `Asleep` | the request could progress, but the worker is waking up: from a kernel receive timestamp taken while the worker sat in `epoll_wait` to that call's return. Only with kernel timestamps |
| `Client` | waiting on the client: more request bytes, or client backpressure |
| `Backend` | waiting on the backend: connect, backpressure, think time, more response bytes |

`Mux::response_waits_on_client` already tells `Client` from `Backend` on the
response path.

### 2.4 How kinds are applied

**The turn.** The event loop records each `epoll_wait` return
(`latency::record_epoll_return`, called by `Server::run` from T2). The state is
thread-local, because a worker is one thread and `ProxySession::ready` carries
no tick; e2e workers are threads of one process, so each has its own.

**The pass.** Each of the session's outer wrappers (`Mux::ready`,
`Mux::timeout`, `Mux::close` and `Mux::shutting_down`, the last of which drives
reads and writes through `Mux::drive_frontend_shutdown_io`) starts a `Pass`
from the session's `PassCounter` and stores it in the mux `Context` for the
hooks:

- `PassCounter::begin(side)` for a pass serving an `epoll_wait` event: the pass
  carries this turn's return and the previous one;
- `PassCounter::begin_unprompted(side)` for a timer, a resumed yield or a
  shutdown drive: no return, so the whole wait goes to `side`;
- `PassCounter::note_yield` records a loop-budget yield (the mux clears
  `loop_budget_yielded` right after the pass), so the next pass's waits are
  `Busy`.

The side is decided once per pass, by the wrapper, from the token it serves:
the frontend's is `Client`, a backend's is `Backend`. Its blind spot: a pass
woken by one side while a stream waits on the other charges that stream's wait
to the wrong side. Kept-alive H1 requests don't produce it, since only the side
being waited on sends; H2 (T10) may need the side per stream.

When the inner call returns, the wrapper calls `leave` on every trace of the
session (an H1 session has one stream; H2 can add a touched list later), then
stores `Pass::outside()` back, so a hook running between passes is caught.
That covers every early return of `Mux::ready_inner`.

**A trace** applies the pass when one of its hooks first runs in it (it is
*touched*):

1. The wait since the previous pass's exit is closed at this pass's
   `epoll_wait` return (or kernel timestamp, with T6) and charged to the
   pass's side, or to `Busy` after a yield.
2. `Busy` runs from there to the dispatch, then `Work` until `leave` closes it
   at the pass's exit.

Every tick goes through the clamp. A trace no hook touches keeps waiting.

### 2.5 Outcomes, flags and the unseen window

Every record carries one **outcome**: `Proxied` (a complete backend response
was delivered), `Answered` (Sōzu answered itself: 400, 404, 408, 503, …),
`ClientAborted`, `BackendFailed`, `Upgraded` (a 101) or `Shutdown`.

It also carries **flags**:

- `pipelined`, `interim` (a 1xx response came first), `retried` and
  `overlapped_body` (the response started while the request body was still
  uploading) mark paths whose time can land in unexpected cells;
- `clamped` and `saturated` (a cell exceeded its 4.29 s range, §4) record how
  the cells were computed.

The **main class** is `Proxied` with none of the first four flags. It is all
the benchmark should produce: its requests are GETs without a body or
`Expect` header, and oha waits for each response before sending the next
request on a connection. The analysis prints the flagged counts and fails an S1
step if `pipelined` or `interim` is non-zero, so the exclusion can't hide a
surprise.

**The unseen window.** Without kernel timestamps, the time a request's bytes
spend in the socket buffer before the `epoll_wait` return is outside the trace,
so the observed total is short. The trace bounds it: an event reported at
return N arrived after return N−1 and after the stream's previous activity on
that socket. Every read event that advances a request (its first bytes, the
backend's first response bytes) adds `return_N − max(return_{N−1}, previous
activity)` to the request's `unseen_bound`, outside the sum. Kernel timestamps
(T6) measure that interval on the read paths; `unseen_bound` stays, because it
also covers what they can't see (write edges, connect completions, timer passes,
TLS until T9), and because it checks them: a record's measured `Busy + Asleep`
on a read must never exceed it.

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
| `Recorder` | the trace's own bookkeeping, so its overhead is measured in band |
| `Other` | the rest: accept queue, timers, command channel, housekeeping |

Each activity keeps cumulative nanoseconds and a count. Each turn's non-idle
time goes into a fixed array of 64 power-of-two buckets. The dump also reads
the thread's CPU time (`CLOCK_THREAD_CPUTIME_ID`): wall time outside `Idle` is
not CPU time, and the difference shows preemption.

This explains `Busy` (what the worker did while a ready request waited) and
splits the 34–38 µs of CPU per request.

### 2.7 HAProxy's timer names

HAProxy's logs split a request into contiguous timers ("Timing events" in its
configuration manual; HAProxy 3.4.8 logs the differences between consecutive
milestones). The analysis also groups Sōzu's cells under those names, so the
benchmark's write-up can use one vocabulary:

| HAProxy | Sōzu |
|---|---|
| `Th` (accept and handshakes) | the connection trace (T8, T9) |
| `Ti` (idle before the request) | origin minus the previous record's end on the same session, offline |
| `TR` | `Receive` |
| `Tw` | `Route` |
| `Tc` | `Connect` |
| `Tr` | `Send + Upstream + ResponseHead` |
| `Td` | `Forward` |
| `Ta` | the total |

**This is naming only.** HAProxy stores each milestone truncated to whole
milliseconds from a fixed origin, so at S1's 0.2–1.3 ms totals its logged
timers are mostly 0. Sōzu's exact cells are not comparable to HAProxy's logged
`%T*` values, and no quantized view is computed. The cross-proxy comparisons
that do work at this scale are elsewhere:

- the bpftrace probe of T7, which runs unchanged against HAProxy and nginx and
  compares socket-buffer time across proxies;
- with `profiling.tasks on`, HAProxy's per-request CPU and scheduling-latency
  counters in nanoseconds, the counterparts of Sōzu's `Work` and `Busy` (fetch
  names to be checked against the 3.4 manual). HAProxy's microsecond dates
  (`request_date(us)`, `date(0,us)`) give a microsecond `Ta`.

Both need a diagnostic configuration: the benchmark's HAProxy config has no
`log` line today.

## 3. What the type system enforces

The types guarantee that the cells add up. They don't guarantee that each
interval lands in the right cell: attribution rests on about 20 hook sites, and
only tests (§6) guard it.

- **No stray durations.** `Tick` is a newtype holding nanoseconds since the
  worker started, read from `Instant` (§7 for the TSC). Only the clock creates
  one, and it has no public `Sub`.
- **No second open cell.** `RequestTrace` holds a single cursor (idle,
  working, or waiting between passes). Its cells are private, and `close_as`
  is their only writer. It is not generic: the connection trace (T8) may not
  need a cursor at all, and generalizing then is mechanical.
- **Every transition takes the `&Pass` it runs in.** A pass is one of three
  states. *Disabled*, on a worker that doesn't trace, makes every method
  return at once without reading the clock. *Active* is a real pass. *Outside*
  is what the wrappers store back between passes. A hook given an outside
  pass, a stale pass (older than the trace's last), or used on an idle trace
  is misplaced: it fails a `debug_assert!` and is ignored in release, so a
  misplaced hook can't charge a wait to `Work`.
- **Recording takes a finished trace.**
  `finish(&pass, now, outcome) -> Option<Completed>` is `#[must_use]` and the
  only way to get a `Completed`, which is not `Clone`. `RecordBuffer::push`
  takes it by value, so a trace is recorded at most once. `Completed`'s fields
  are read inside the module only. The buffer is a seam: a histogram sink
  could return later.
- **The cursor is independent** of the sink and the clock. The trace doesn't
  feed the access log (§8); this keeps that reversible.
- **Recycled slots.** The trace lives in a recycled `Stream` slot. Finishing
  resets it to idle but keeps the request's end, so the next request in the
  slot (kept alive or pipelined) can't start before it.
- **Phase order** comes from `#[derive(Ord)]`, and `advance_to` takes the
  maximum.
- **Invariants.** A private `check_invariants()` runs as the post-condition of
  every public entry point, early returns included, as `doc/testing.md`
  requires: Σ cells == `since − origin`, `since` not before `origin`, the
  origin not before the previous end, and the negative space (no time in a
  phase the trace hasn't reached, none in `Asleep` before T6, nothing in an
  idle trace).
- **The same API in both builds.** One test, compiled with and without the
  feature, calls every public item, so a signature that exists in only one
  build fails to compile.
- **Zero cost when off.** Without the feature, `Tick`, `Pass`, `PassCounter`,
  `RequestTrace`, `Completed` and `RecordBuffer` are zero-sized and the clock is
  never read:

  ```rust
  #[cfg(not(feature = "latency-trace"))]
  const _: () = {
      assert!(size_of::<RequestTrace>() == 0);
      assert!(align_of::<RequestTrace>() == 1);
  };
  ```

  The alignment check matters: a zero-length array of 8-byte words is
  zero-sized but 8-aligned, and would add padding to `Stream`.

The transition graph can't be checked at compile time: a stream's state lives
in the `Vec<Stream>` of the mux `Context` across passes, so the phase is a
runtime value.

## 4. Records, dumps and the analysis

**Each finished trace appends one fixed-size record** to a buffer allocated at
worker start. Everything else (percentiles, bands, exemplars) is computed
offline by `analyze.py`.

**The record** is made of `u32` words only, so Python's `array` module can split
it into columns at C speed:

| Words | Field |
|---|---|
| 2 | origin tick (nanoseconds since worker start, low and high halves) |
| 1 | `unseen_bound` |
| 1 | outcome and flags |
| 1 | session id |
| 4 | request id (the `Ulid` of `Context::next_request_id`, `lib/src/protocol/mux/mod.rs`) |
| 35 | the 7 × 5 cells, dense, in nanoseconds, saturating at 4.29 s (`saturated` flag) |

That is 44 words, 176 bytes. The request id is what the access log prints, so
in e2e tests every record can be matched to its log line. The benchmark runs
without access logs, so there the origin tick and the session id are the keys.

**The buffer.**

- Its capacity is a parameter, set with the directory
  (`SOZU_LATENCY_TRACE_CAPACITY`, in records). E2E workers are threads of the
  test process (`Worker::start_new_worker`, `e2e/src/sozu/worker.rs`), so each
  test sets a small capacity.
- A 70 s benchmark step at 30k req/s is 2.1M records, about 370 MB. Sōzu's
  resident memory in a traced run therefore goes from about 14 MB to several
  hundred.
- It is anonymous memory, prefaulted by writing every word at start
  (`RecordBuffer::try_with_capacity`): a zeroed allocation isn't faulted in,
  and since the allocation isn't page-aligned, one write per page could miss
  the last. The dump reports the worker's minor-fault count, which must stay
  flat over a step.
- `RecordBuffer::try_with_capacity` returns an error for a capacity that
  can't be allocated, so T3 can reject a bad environment value.
- When it is full, recording stops and drops are counted. The buffer also adds
  up the clamps of its records for the dump header, and writes its words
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
  record and drop counts, the clamp counts, the loop accounting, the fault and
  CPU-time readings, and one (tick, wall-clock) pair.
- **The benchmark dumps only at the end of a step.** A step is one 70 s oha
  run whose first 10 s are discarded, so a "clear after warm-up" would fire
  under load and write about 50 MB inside the measured window. The warm-up is
  cut offline by origin tick instead, as `analyze.py` already does for oha's
  rows.
- A dump of several hundred MB takes a fraction of a second on tmpfs, against
  a CLI timeout of 1 s by default (`ctl_command_timeout`), so `run.py` passes
  `--timeout`.

**The analysis** (`analyze.py`, standard library only, as today). A review run
on 1.8M records took about 23 s and 1.3 GB of memory. It computes:

- exact percentiles (p50, p90, p99, p99.9, p99.99, max) of every cell and of
  the aggregates `total`, `sozu_own = Work + Busy`, `os_wakeup = Asleep`,
  `waiting_on_peers = Client + Backend` and `unseen_bound`. `os_wakeup` has its
  own line in every view and is never folded into `sozu_own`;
- the breakdown per total-latency band (≤ p50, p50–p90, p90–p99, p99–p99.9,
  > p99.9): the per-cell means, which add up to each band's mean total, and the
  cell that dominated the most requests in each band;
- exemplars sampled per band, plus the slowest records overall;
- the counts per outcome and flag, the clamps, drops and saturations;
- the HAProxy-named groupings of §2.7, and `Ti`;
- a non-zero cell a phase shouldn't reach is reported as a finding, not
  prevented in code.

Sketch of its report:

```text
latency-trace  worker=0  class=proxied  records=1 800 000  window=60.0 s

aggregate                p50      p90      p99    p99.9      max
total                    …
sozu_own                 …
os_wakeup                …
waiting_on_peers         …
unseen_bound             …

band (total)       n      mean   receive/work  receive/asleep  upstream/busy  upstream/asleep  upstream/backend  …  dominant
≤ p50          900 000     …     ·%            ·%              ·%             ·%               ·%                    upstream/backend
p99–p99.9       16 200     …
```

## 5. Comparison with Melin's latency tracing

Melin (a separate project) traces latency with two features of its
`transport-core` and `server-runtime` crates: `latency-trace` for the
pipeline's stages and `tick-to-trade`, which implies it, for the full
decomposition. They are the starting point for this design.

| Melin | Gap | This design |
|---|---|---|
| Independent start→end pairs per stage | Stages can overlap or leave gaps; nothing checks that they add up | One cursor per request; the cells add up to the observed total by construction |
| One histogram per stage | Can't tell which stage makes the tail | Per-request records, so the tail can be decomposed in any way offline |
| `recv_ts` taken in user space, after the receive completes | Time before the receive is outside every stage | Kernel receive timestamps on the read paths (T6), and an explicit bound where none exists |
| No reset | Warm-up is mixed into the results | Records carry their origin, so the warm-up is cut offline |
| 1 ns–100 ms range; larger values saturate | Upstream times can be seconds | Cells up to 4.29 s, flagged when saturated |
| `SyncHistogram`, with an idle-path flush so quiet threads hand over their samples | Complexity a single-threaded worker doesn't need | A preallocated buffer per worker, dumped to a file |
| Zero-sized types when the feature is off | — | Kept, plus compile-time `size_of == 0` and `align_of == 1` checks |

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
  and `bin`, off by default): `Tick` from `Instant`, the turn state
  (`record_epoll_return`, `set_enabled`), `PassCounter` and `Pass`,
  `RequestTrace`, `Completed`, outcomes and flags, the record buffer. The
  feature
  tables in `CLAUDE.md` and `doc/getting_started.md` gain the feature, with
  the `--all-features` warning. It also adds a 20-line measurement of the cost
  per clock read (`Instant::now` and a raw `rdtsc`), run on the benchmark host,
  which §7's TSC rule needs. Tests:
  - property test: random transition sequences with arbitrary ticks,
    decreasing ones included, always add up to the total, never produce a
    negative cell, and count every clamp;
  - an earlier-phase `advance_to` is a no-op;
  - the zero-size and alignment checks in a build without the feature;
  - a full buffer stops recording and counts drops;
  - misplaced hooks (outside a pass, a stale pass, an idle trace) are caught;
  - the same public API in both builds.
- **T2, worker-loop accounting** in `Server::run` (`lib/src/server.rs`), which
  also calls `record_epoll_return`.
- **T3, switch and dump**: the environment variables (`set_enabled` at worker
  start), `sozu metrics clear`, the shutdown dump, the file format (§4).
- **T4, HTTP/1.1 request hooks**, enough for S1–S3:
  - request start: `ConnectionH1::readable` (`lib/src/protocol/mux/h1.rs`),
    and the keep-alive recycle branch of `ConnectionH1::writable`;
  - routed: `Router::plan_connect`, `Router::plan_connect_resume`,
    `Mux::consult_ip_gate`;
  - connected: `Router::decide_after_gate` and the
    `BackendStatus::Connecting` arm of `Mux::ready_inner`;
  - request sent, first response byte, response headers parsed:
    `ConnectionH1::writable` and `ConnectionH1::readable`;
  - flags: `note_retry` where `ReplayOnFreshBackend` and the connect retry
    relink the stream, `set_flag(PathFlag::Interim)` in the 1xx arms,
    `start_pipelined` in the recycle branch;
  - unseen windows: `note_unseen_read` on the reads that bring a request's
    first bytes and the backend's first response bytes;
  - finish: `Stream::generate_access_log`, after the 1xx and 101 handling;
  - pass state: the outer wrappers `Mux::ready`, `Mux::timeout`, `Mux::close`
    and `Mux::shutting_down`, with the side taken from the token served, and
    `PassCounter::note_yield` where the session yields on its loop budget.

  End-to-end tests: `sozu-e2e` gets an opt-in `latency-trace` feature that
  forwards to `sozu-lib`, so `cargo test --workspace` keeps compiling the
  zero-size path. Run locally: `cargo test -p sozu-e2e --features
  latency-trace`, plus clippy with the feature on. The tests read the dump and
  assert lower bounds and the exact sum:
  - a backend that sleeps 50 ms puts at least 50 ms in `Upstream/Backend`;
  - a request sent in two segments 30 ms apart puts at least 30 ms in
    `Receive/Client`;
  - a client that reads a large response slowly puts the wait in
    `Forward/Client`, and a backend that sends its body slowly puts it in
    `Forward/Backend`;
  - a pipelined request and a `100-continue` exchange are each flagged, with
    an exact sum;
  - a replayed request is flagged `retried`;
  - every outcome of §2.5 is produced once;
  - one record per access-log line, matched by request id, and Σ cells
    equals the total for every record.
- **T5, benchmark plumbing** (branch `bench/http-latency`), before kernel
  timestamps, so T6's own perturbation has a reference:
  - `run.py` runs traced steps separately from the published ones, sets the
    two environment variables, dumps at the end of each step with `--timeout`,
    and keeps the files;
  - `analyze.py` reads the dumps (§4), cuts the warm-up by origin tick, and
    draws the band breakdown as stacked bars per rate with every cell and
    kind (`Asleep` as its own segment once T6 exists);
  - validity checks: the cells add up to the total for every record; the
    minor-fault count stays flat; no drop; S1 has no `pipelined` or `interim`
    record; on means, `mean(client latency through Sōzu) −
    mean(baseline client latency)` against `mean(total − Upstream/Backend)`,
    with the residual reported as what the trace can't see;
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
  - Check per record: `Busy + Asleep` on a read never exceeds `unseen_bound`.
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
- **T10, HTTP/2**, with the benchmark's phase 2: stream hooks (each stream has
  its own trace; `Work` means "inside the session's pass", not CPU used by that
  stream alone) and the H2 preface in the connection trace.

## 7. Overhead, and the TSC

Estimates; T5 measures the real figure.

- About 12 clock reads per request, about 0.34 µs with `Instant::now`
  (28.2 ns per read, measured by a review on a Zen 3 desktop).
- One 176-byte record per request: a review microbenchmark measured 5–50 ns,
  against 170–570 ns for the 35 histogram records an earlier version of this
  design needed.
- About 6 clock reads per loop turn for the loop accounting.
- With T6: `recvmsg` and a control-message parse instead of `recv`, and one
  realtime read per turn.

That makes roughly 0.4–0.5 µs per request before T6, about 1–1.5 % of Sōzu's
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
- **The trace doesn't feed the access log.** The cursor is independent of the
  sink and the clock, so this can change later.
- **`Asleep` has its own line in every view**, apart from `sozu_own`. It
  appears once kernel timestamps exist (T6).
- **Raw per-request records, analysed offline** (§4).
- **`Instant` first; the TSC only above a measured threshold** (§7).
- **Paths the benchmark never exercises are flagged and excluded**, not
  attributed (§2.5).
- **S1–S3 first, then each piece before the scenario that needs it** (§6).

These reverse earlier decisions of this document, after the third review:

| Earlier decision | Now | Why |
|---|---|---|
| ~41 HDR histograms per worker, bands and exemplars kept in process, `u32` counts, V2 serialization | Raw records, analysed offline | 5–50 ns per request instead of 170–570 ns, no rebuild for new questions, exact percentiles, and no V2 decoder to write in Python |
| A quantized HAProxy view, compared on means | HAProxy's names only | HAProxy truncates to whole milliseconds, so at S1's scale its timers are mostly 0 |
| A queueing gate deciding whether kernel timestamps come early | No gate; kernel timestamps (T6) always, validated by bpftrace (T7) | `Asleep` needs kernel timestamps, so the gate only chose an order |
| The TSC as the clock | `Instant` first, the TSC above a threshold | The TSC saves about 0.2 µs per request, measured after the TSC decision, in runs that are now diagnostic only |
| A `HeadOfLine` kind and a backward phase edge for 1xx responses | Flags, and excluded from the main class | The benchmark never pipelines or sends `Expect`; the backward edge was also wrong, since after a `100 Continue` the request body is still uploading |
| Measuring the overhead with the feature built in but switched off | Traced against not built in | That is the comparison that matters |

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
