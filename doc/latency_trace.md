# Latency trace: a per-stage breakdown of request latency

**Status:** proposal, not implemented. Written 2026-11-26, revised the same day
after review and again after the open questions were decided (§10). It lives
on the `pierre-l/sozu` fork for now; whether to propose it upstream will be
decided once it is complete.

This document is the design for a `latency-trace` build feature. The feature
breaks each request's time inside a Sōzu worker into cells that add up exactly
to the request's observed total, and reports percentiles for each cell. It
exists to answer one question: **which stage does Sōzu's latency come from, at
the median and in the tail?**

The latency benchmark (branch `bench/http-latency`, scenario S1: HTTP/1.1
keep-alive, 64 connections, 1 KiB bodies, one worker) measures Sōzu from the
outside. It shows a p50 of 0.205 ms at 5k req/s against 0.066 ms for the
direct-to-backend baseline, and a knee near 30k req/s that matches Sōzu's
34–38 µs of CPU per request. Its findings attribute most of the added latency
to requests queueing on one busy core. That measurement can't say where inside
Sōzu the added time goes. This feature is meant to.

**Opt-in, twice.**

- **At build time.** The feature is a Cargo feature, `latency-trace`, in `lib`
  and `bin`, off by default. A build without it compiles none of it (§3 proves
  the types are zero-sized). The release builds (the Dockerfile, the RPM and
  Arch packages) select their features explicitly
  (`--no-default-features --features jemallocator,<provider>`) and don't name
  it. A `--all-features` build does include it, so the feature tables in
  `CLAUDE.md` and `doc/getting_started.md` get the same warning as
  `e2e-hooks` when the feature lands.
- **At run time.** A build with the feature records nothing until
  `SOZU_LATENCY_TRACE_DIR` names the directory to dump into (§6 T4). Unset,
  the recorder is never allocated and each hook costs one predictable branch.
  `Stream` still carries its `Trace` field, which is only zero-sized in a
  build without the feature.

A build with the feature and the switch on is a diagnostic mode. The
benchmark never publishes its numbers as the proxy's latency curve (§6 T8).

## 1. What exists today, and why it can't answer this

- **`SessionMetrics` (`lib/src/lib.rs`)** is stamped with `Instant::now()` at
  about 24 call sites in production mux code (`mark_request_start`,
  `backend_start`, `backend_connected`, `backend_headers_received`,
  `backend_stop`, `service_start`, `service_stop`). Its intervals overlap:
  `SessionMetrics::backend_response_time` runs from `backend_connected` to
  `backend_stop`, so it covers sending the request, the backend's think time
  and reading the response. The intervals also leave gaps, and nothing checks
  that they cover the request.
- **The `time!` macro (`lib/src/metrics/mod.rs`)** records milliseconds. S1
  totals are 0.2–2 ms, so millisecond resolution can't split them.
- **`epoll_time` and `event_loop_time`** describe the loop, not a request,
  also in milliseconds. `epoll_time` is recorded in `Server::run` and
  `event_loop_time` in `Server::reset_loop_time_and_get_timeout`
  (`lib/src/server.rs`).
- **Cross-worker percentiles.** The `Percentiles` message in
  `command/src/command.proto` carries values that are already quantiles, and
  `AggregatedMetrics::merge_metrics` (`command/src/proto/mod.rs`) can only
  combine them element-wise. Quantiles from several workers can't be merged
  into a correct quantile.

## 2. The model

### 2.1 One cursor per request

A worker is single-threaded, so a request's life inside it is one timeline.
The design gives the request exactly one current cell at every instant. Each
request carries a `Trace` cursor `(phase, kind, since)`. A transition closes
the current cell at `t` and opens the next cell at the same `t`. The cells
therefore cover the request's observed lifetime with no gap and no overlap,
and

```text
Σ cells == end − origin
```

holds by construction, not by convention.

A cell is a (phase, kind) pair. The phase says *where* in the request the time
is spent; the kind says *why* time passes.

**Retroactive ticks are clamped.** Several transitions are stamped with a time
from the past: the `epoll_wait` return that reported an event, a pass's exit,
a kernel receive timestamp. Such a tick can be older than the cursor's `since`:

- one session is dispatched twice in the same turn, once for its frontend token
  and once for a backend token (each sits in the slab, see `Server::ready`), so
  the second pass's `epoll_wait` return precedes the first pass's exit;
- a pass that no epoll event of this turn started: `Server::resume_yielded_sessions`,
  or `Server::timeout` running `ready` because of `ProxySession::needs_ready_pass`;
- a keep-alive request read in the pass that finished the previous one, whose
  origin would precede the previous trace's end;
- a kernel timestamp older than the transition that opened the current cell
  (the backend answered while Sōzu was still in the pass that sent the
  request).

Every retroactive tick is therefore clamped to `max(tick, since)`, and a new
request's origin to at least the previous trace's end on the same connection.
Each clamp is counted. Clamping keeps every cell non-negative; it moves the
clamped interval into the cell that was open, which is where it belongs in the
first three cases above.

### 2.2 Phases

Declaration order is the request's order.

| # | Phase | Ends when |
|---|---|---|
| 1 | `Receive` | the request headers are parsed (H1: kawa reaches the body or the end; H2: HEADERS and CONTINUATION decoded) |
| 2 | `Route` | a backend is chosen: routing, Basic auth, the IP gate, header edits. Spans `Router::plan_connect` and `Router::plan_connect_resume` (`lib/src/protocol/mux/router.rs`) and `Mux::consult_ip_gate` (`lib/src/protocol/mux/mod.rs`) |
| 3 | `Connect` | the backend connection is usable. A reused connection, S1's path, is decided in `Router::decide_after_gate` and this phase is zero. A fresh dial completes in the `BackendStatus::Connecting` writable arm of `Mux::ready_inner` |
| 4 | `Send` | the request is fully written to the backend socket |
| 5 | `Upstream` | the first byte of the *final* response is read from the backend |
| 6 | `ResponseHead` | the final response's headers are parsed |
| 7 | `Forward` | the last response byte is written to the client socket. On TLS, that is the last record flushed to the socket, not the plaintext accepted by rustls |

**Hooks mean "at least this phase".** `advance_to(t, phase)` moves the cursor
to `max(current, phase)`. A hook that fires again for an earlier phase is a
no-op, not an error. That is what connect retries and `ReplayOnFreshBackend`
do: they run the connect and send hooks again while the cursor is already
further on. Those paths call `note_retry()`, which increments a counter and
sets the `retried` flag; the time stays in the phase already reached.

**Interim responses have one sanctioned backward edge.** A 1xx response is
read and forwarded, then the back buffer is cleared and the final response
re-enters header parsing (the 100-Continue and interim arms of
`ConnectionH1::writable`, `lib/src/protocol/mux/h1.rs`; the doc comment on
`SessionMetrics::backend_headers_received` describes the same path). When that
happens, `interim_response(t)` moves the cursor from `ResponseHead` or
`Forward` back to `Upstream` and sets the `interim` flag, so the backend's
think time for the final response lands in `Upstream/Backend`, not in
`Forward`. It is the only backward edge; any other is a `debug_assert!`
failure.

**Where a trace starts.**

- The first request on a connection starts at the arrival of its first byte.
  Before kernel timestamps (T7) that is the `epoll_wait` return that reported
  the read; after, the kernel's receive timestamp.
- A pipelined request starts in the keep-alive recycle branch of
  `ConnectionH1::writable`, which parses the leftover bytes of the front
  buffer, not in `ConnectionH1::readable`. Its origin is the read that first
  left bytes beyond the previous request (`ConnectionH1` keeps that tick), and
  the interval up to the previous request's end is `Receive/HeadOfLine`.

**Where a trace ends.** The end is stamped when `Forward` completes. The trace
is *finished* (recorded) in `Stream::generate_access_log`
(`lib/src/protocol/mux/stream.rs`), which every way a request ends already
reaches:

- normal completion;
- the timeouts set by `Mux::timeout_inner` (408, 503, 504);
- `Mux::close`, through `Mux::log_and_recycle_open_streams`;
- every early `Close` or `Upgrade` return of `Mux::ready_inner`.

If no end was stamped (an abort), the end is the finishing tick. This gives a
testable invariant: **one trace record per access-log line.** The interval
between the end and the access log is not request latency; the worker-loop
accounting (§2.6) counts it.

### 2.3 Kinds

| Kind | Meaning |
|---|---|
| `Work` | inside a pass of this session |
| `Busy` | the request could progress, but the worker is running something else: from the `epoll_wait` return to this session's dispatch, a session that yielded on the loop budget (`loop_budget_yielded` in `lib/src/protocol/mux/mod.rs`), and with kernel timestamps the time from arrival to the `epoll_wait` call |
| `Asleep` | the request could progress, but the worker is still waking up: from a kernel receive timestamp taken while the worker sat in `epoll_wait` to that call's return (softirq, scheduler wake-up). Only with kernel timestamps |
| `Client` | waiting on the client: more request bytes, or client backpressure on the response |
| `Backend` | waiting on the backend: connect, backend backpressure on the request, think time, more response bytes |
| `HeadOfLine` | a pipelined request waiting for the previous request on its connection to finish |

`Client` and `Backend` replace a single `Peer` kind, because `Forward` and
`Send` can wait on either side. `Mux::response_waits_on_client` already tells
the two apart on the response path.

### 2.4 How kinds are applied

The session-level pass state lives in the mux `Context`:

- the current pass id;
- the `epoll_wait` return tick that started the pass (none for a timer pass);
- the previous pass's exit tick.

The exit tick is stamped by the outer wrappers (`Mux::ready`, `Mux::timeout`,
`Mux::close`) after the inner call returns, so every early return of
`Mux::ready_inner` is covered without a hook at each one.

A stream applies these lazily, when one of its hooks fires (it is *touched*):

1. If the stream was last touched in an earlier pass, close its open `Work`
   cell at that pass's exit tick.
2. Pick the wait kind from the stream's state, which has not changed while it
   waited:
   - `Busy` if the session yielded on the loop budget;
   - `HeadOfLine` for a pipelined request in `Receive`;
   - otherwise `Client` or `Backend`, depending on the side whose readiness the
     stream is waiting for.
3. Close that wait at this pass's `epoll_wait` return (or at the kernel
   timestamp, with T7).
4. Open `Busy` from there to the dispatch, then `Work`.

Every tick goes through the clamp of §2.1. A stream that no hook touches keeps
waiting, which is correct. On H2, touched means that a hook fired for that
stream. Being visited by `write_streams` while flow-blocked doesn't count.

### 2.5 Outcomes, flags and the unseen window

Every finished trace carries one **outcome**:

| Outcome | Meaning |
|---|---|
| `Proxied` | a complete backend response was delivered |
| `Answered` | Sōzu answered itself (400, 401, 404, 408, 413, 421, 429, 502, 503, 504, …); phases after `Route` are skipped |
| `ClientAborted` | the client closed, reset or sent RST_STREAM before the response was delivered |
| `BackendFailed` | the backend closed or broke the protocol after the response started |
| `Upgraded` | a 101; the trace ends when the 101 is written |
| `Shutdown` | the session was closed by a soft or hard stop, or an eviction, with the request in flight |

It also carries **flags**, independent of the outcome: `retried`,
`overlapped_body` (the response started while the request body was still
uploading), `interim`, `pipelined` and `clamped`. The *main class* is
`Proxied` with no flag other than `clamped`. It is the class the S1 benchmark
produces. The recorder's shape follows from this (§4).

**The unseen window.** Before kernel timestamps, the time a request's bytes
spent in the socket buffer before the `epoll_wait` return is not inside the
trace at all, so the observed total is short. Under load that is exactly the
queueing the benchmark points at. The trace can still bound it. An event
reported at return N arrived after return N−1, and after the stream's previous
activity on that socket. Every read event that advances a request (its first
request bytes, the backend's first response bytes) therefore adds
`return_N − max(return_{N−1}, previous activity)` to the request's
`unseen_bound`, recorded in its own histogram, outside the sum. It is an upper
bound on what kernel timestamps would add, and it is free: T6 uses it to
decide whether T7 is needed early. T7 replaces it, on the read paths, with
measured `Busy` and `Asleep` cells.

What T7 can't see either: write edges, connect completions and timer-driven
passes have no kernel timestamp, so the `Busy` share of a `Client` wait for
backpressure, or of a `Backend` wait for a connect, stays unseen and is bounded
the same way.

### 2.6 The worker-loop accounting

The worker thread's wall time is split by a separate type, `LoopAccounting`,
which shares `Tick` with the request trace but not its structure:

- its activities recur every turn;
- they nest (an access-log write inside `Dispatch`);
- it has no kinds and never finishes.

| Activity | Covers |
|---|---|
| `Idle` | blocked in `epoll_wait` |
| `Dispatch` | sessions' passes |
| `Accept` | the accept queue (`Server::create_sessions`) |
| `Timers` | the timer wheel |
| `AccessLog` | rendering and writing access-log records |
| `Metrics` | gauges and the metrics flush |
| `Command` | the command channel |
| `Housekeeping` | zombie check, health checkers, UDP health poll |
| `Recorder` | the latency trace's own bookkeeping, so its overhead is measured in band |

The current activity is a thread-local stack; nesting uses an RAII guard whose
`Drop` restores the outer activity. It has to be thread-local because the
access log is rendered deep inside the mux, far from `Server`. It records
cumulative nanoseconds and a count per activity, plus a histogram of each
turn's non-idle time.

It is useful for two reasons:

- It explains `Busy`: what the worker was doing while a ready request waited.
- Wall time outside `Idle`, divided by the request count, approximates the
  CPU per request, and the split shows where the 34–38 µs go. Wall time is not
  CPU time: the dump also reads the thread's CPU time
  (`CLOCK_THREAD_CPUTIME_ID`) so the two can be compared, which shows
  preemption.

### 2.7 Mapping to HAProxy's timers

HAProxy's logs split each request into timers ("Timing events" in its
configuration manual). HAProxy 3.4.8 stamps one milestone per boundary and
logs the differences between consecutive milestones (the `%T*` cases of its
`src/log.c`), so the timers are contiguous and add up to `Ta`. Each one maps
onto a run of Sōzu's phases:

| HAProxy | HAProxy's milestones | Sōzu |
|---|---|---|
| `Th` | accept to the end of the handshakes (TLS) | the connection trace (T9, T10) |
| `Ti` | idle time before the request, on a kept-alive connection | `idle_before`: the origin minus the previous trace's end on the connection, outside the sum |
| `TR` | first request byte to the end of the request headers | `Receive` |
| `Tw` | request headers to a server being assigned (`t_queue`) | `Route` |
| `Tc` | server assigned to the connection established (`t_connect`) | `Connect` |
| `Tr` | connection established to the complete response headers (`t_data`) | `Send + Upstream + ResponseHead` |
| `Td` | response headers to the end of the transfer | `Forward` |
| `Ta` | first request byte to the last response byte | the total |

The manual writes `Td = Ta − (TR + Tw + Tc + Tr)`, but that is a consequence
of the timers being contiguous, not a remainder. Time between the request
headers and the connect lands in `Tw` or `Tc`, never in `Td`.

**Quantized like HAProxy.** HAProxy refreshes its clock once per loop turn,
right after `epoll_wait` returns, and stores each milestone in whole
milliseconds. In S1 it will therefore log `TR`, `Tw` and `Tc` as 0 and almost
everything in `Tr`. A sum of Sōzu's exact cells would show non-zero `TR` and
`Td` for the same behaviour, so the two aren't comparable. The HAProxy view is
built differently:

- each boundary is read from the `epoll_wait` return tick of the pass in which
  it happened (the `Pass` carries it), as HAProxy's clock would read it;
- the origin is the user-space one, never the kernel timestamp of T7, which
  HAProxy doesn't see;
- only means are compared. The per-band cell sums of §4 already give them, so
  the view costs no histogram beyond `idle_before`.

**What HAProxy can log finer.** The timers themselves are milliseconds only,
in the `%T*` log aliases and in every `*.timer.*` sample fetch. Two finer
sources exist, both for a diagnostic run only, because logging adds cost to
HAProxy:

- microsecond dates: `accept_date(us)`, `request_date(us)` and `date(0,us)`.
  A microsecond `Ta` is `date(0,us) − request_date(us)`, and other milestones
  can be captured with `set-var`;
- with `profiling.tasks on`, per-request nanosecond counters of CPU time
  (`cpu_ns_tot`, with `cpu_calls`) and of scheduling latency (`lat_ns_tot`).
  These are the real counterparts of Sōzu's `Work` and `Busy`, and the best
  cross-proxy comparison of Sōzu's own share.

The benchmark's `configs/haproxy.cfg` has no `log` line today, so all of this
needs a separate diagnostic configuration.

## 3. What the type system enforces

The types guarantee that the cells add up. They don't guarantee that each
interval lands in the right cell: attribution rests on about 20 hook sites,
and only tests (§6) guard it.

- **No stray durations.** `Tick` is a newtype that only the loop clock can
  create, and it has no public `Sub`. Durations can't be computed outside the
  module. The loop clock reads the CPU's timestamp counter (TSC), with a
  fallback to `Instant` (§6 T1). Each reading is converted to nanoseconds
  once, when the `Tick` is made, with a monotone integer multiply-shift, so a
  `Tick` holds nanoseconds and differences of ticks telescope exactly:
  Σ cells == `end − origin` holds in nanoseconds, with no rounding. Converting
  each cell's delta separately, as floating-point converters do, would break
  that sum.
- **No second open cell.** `Trace<P: PhaseSet>` holds a single cursor field.
  Its cells are private and change only through `advance_to`, `set_kind`,
  `note_retry` and `interim_response`.
- **Mutations need a pass.** Every mutation takes a `&Pass`, which only the
  outer wrappers of §2.4 create and which carries the pass's ticks. That makes
  "a transition outside any pass" and "a stale tick" unrepresentable, and it
  is where the lazy touch of §2.4 happens. Hooks reach it through the mux
  `Context`; reaching it with no pass active is a `debug_assert!` failure.
- **Recording takes a finished trace.** `finish(t) -> Completed<P>` is the
  only way to get a `Completed<P>`, and the recorder accepts nothing else, so
  an unfinished trace can't be recorded and a request trace can't be fed to a
  connection recorder. `Completed` is `#[must_use]`.
- **Recycled slots are explicit.** The trace lives in a recycled `Stream`
  slot, so finishing is `mem::replace` with an idle trace, and an idle state
  exists at run time. A hook on an idle trace is a `debug_assert!` failure in
  test and debug builds. A debug-build generation counter, checked by each
  hook, catches a late hook landing on the next request's trace. A debug
  `Drop` check catches a trace dropped unfinished.
- **Phase order.** The order comes from `#[derive(Ord)]` on the phase enum;
  `advance_to` takes the maximum, and `interim_response` is the only backward
  edge.
- **Invariants.** A private `check_invariants()` runs as the post-condition of
  every public entry point, as `doc/testing.md` requires for state machines:
  Σ cells == `end − origin`, exactly one open cell, `since` not before
  `origin`, no cell outside the phase's reachable kinds.
- **Cell storage.** `PhaseSet` has an associated `type Cells` and a
  `const ZERO: Self::Cells`, not `Default`, because `Default` for arrays stops
  at 32 elements. A const assert ties the length of `Cells` to the number of
  phases times the number of kinds, so a mismatch fails to compile instead of
  panicking on a network path. This avoids the unstable `generic_const_exprs`
  that `[u64; P::COUNT]` would need.
- **Zero cost when off.** Without the feature, `Tick`, `Pass` and `Trace` are
  zero-sized types and the clock is never read:

  ```rust
  #[cfg(not(feature = "latency-trace"))]
  const _: () = {
      assert!(size_of::<Trace<HttpPhase>>() == 0);
      assert!(align_of::<Trace<HttpPhase>>() == 1);
  };
  ```

  The alignment check matters: `[u64; 0]` is zero-sized but 8-aligned, and
  would add padding to `Stream`.

What it can't enforce: the transition graph at compile time. A stream's state
lives in the `Vec<Stream>` of the mux `Context` across event-loop passes, so
the current phase is a runtime value and typestate doesn't apply.

## 4. Percentiles and the report

Percentiles of the cells don't add up: the p99 of the total is not the sum of
the cells' p99s. The recorder keeps the following per worker.

**For the main class:**

1. **One HDR histogram per reachable cell**, in nanoseconds, from 1 ns to
   60 s, 3 significant digits, with `u32` counts. Each phase allocates only the kinds it can
   reach (about 28 cells, not 7 × 6 = 42). Every request records every
   reachable cell, zeros included, so all histograms share one count.
   `hdrhistogram` is already a dependency of `lib/`
   (`histogram_to_percentiles`, `lib/src/metrics/local_drain.rs`).
2. **Histograms of per-request aggregates.** These answer the headline
   question directly:
   - `total`;
   - `sozu_own = Work + Busy`;
   - `os_wakeup = Asleep`, shown on its own line in every view of the
     breakdown (the aggregates, the cells, the bands, the benchmark's charts)
     and never folded into `sozu_own`. It is zero until kernel timestamps
     (T7) exist; before that, the wake-up is inside `unseen_bound`;
   - `waiting_on_peers = Client + Backend`;
   - `head_of_line`;
   - `unseen_bound`;
   - `idle_before`.
3. **An additive breakdown per total-latency band.** Buckets of the total
   each keep `count`, `Σ total`, `Σ cell[i]`, for each cell how many requests
   it dominated, and the sums of the quantized HAProxy timers of §2.7. At
   report time the buckets are grouped into bands of the total: ≤ p50,
   p50–p90, p90–p99, p99–p99.9 and > p99.9. The cells add up
   exactly, so the per-cell means in each band add up to that band's mean
   total. The dominant-cell counts show whether a band is one mechanism or a
   mixture, which a mean hides. Band edges fall on bucket edges, and the
   report prints the edges it used.
4. **Exemplars**: 8 full traces sampled per band, plus the 16 slowest overall.
   Each carries the request id the access log prints
   (`Context::next_request_id`, `lib/src/protocol/mux/mod.rs`), so it can be
   matched to its log line. Sampling per band matters: with 64 connections,
   the 64 slowest requests are likely one stall.

**For the other classes:** the count, a `total` histogram and per-cell sums,
which are enough for means.

**Also:** the clamp counters, the requests still in flight at the dump
(censored), and those discarded at a reset because their origin preceded it
(they carry warm-up time).

**Memory.** About 41 histograms per worker: the 28 cells and 7 aggregates of
the main class, the 5 other classes' `total`, and the loop's per-turn
histogram. One histogram at that range and precision is about 110 KB with
`u32` counts, so the recorder is about 4.5 MB per worker. `u32` counts lose
nothing: a 60 s step at 30k req/s records 1.8M requests, far below a bucket's
limit, and hdrhistogram saturates instead of wrapping. The recorder is only
allocated when `SOZU_LATENCY_TRACE_DIR` is set, so a build with the feature
and the switch off pays none of it. Deployments run a handful of workers in
most cases, and the benchmark runs one. Whether 3 significant digits costs
latency through cache footprint is not measured; T8 can compare it with 2.

Sketch of the text report:

```text
latency-trace  worker=0  class=proxied  requests=1 800 000  window=60.0 s

aggregate                p50      p90      p99    p99.9      max
total                    …
sozu_own                 …
os_wakeup                …
waiting_on_peers         …
unseen_bound             …

cell                     p50      p90      p99    p99.9      max
receive/work             …
receive/asleep           …
upstream/busy            …
upstream/asleep          …
upstream/backend         …
forward/work             …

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
| Independent start→end pairs per stage, named after their two ends (e.g. "journal-wait" and "SPSC wakeup") | Stages can overlap or leave gaps; nothing checks that they add up | One cursor per request; the cells add up to the observed total by construction |
| One histogram per stage | Can't tell which stage makes the tail | Aggregate histograms, an additive breakdown per total-latency band, exemplars per band |
| `recv_ts` taken in user space, after the receive completes | Time before the reader's receive is outside every stage | Kernel receive timestamps on the read paths (T7), and an explicit bound where none exists |
| Timestamps from `Instant::elapsed` | — | The TSC on Linux x86_64, with an `Instant` fallback (T1) |
| No reset | Warm-up is mixed into the results | Reset on `sozu metrics clear`, called after the benchmark's warm-up |
| 1 ns–100 ms range; larger values saturate | Upstream times can be seconds | 1 ns–60 s |
| `SyncHistogram`, with an idle-path flush so quiet threads hand over their samples | Complexity a single-threaded worker doesn't need | A plain `Histogram` per worker, dumped to a file per worker |
| Zero-sized types when the feature is off | — | Kept, plus compile-time `size_of == 0` and `align_of == 1` checks |

## 6. Milestones

These are the trace's milestones, named `T0`–`T11` so they don't collide with
the numbered milestones of the benchmark's `PLAN.md`. Each is one pull request
on the fork, except T6, which produces a findings note. S1–S3 are carried end
to end first (T0–T8). Each later piece lands just before the benchmark
scenario that needs it.

| Milestone | Needed by |
|---|---|
| T0–T8 | S1, S2, S3 (HTTP/1.1, kept-alive) |
| T9, connection trace | S4 (no keep-alive) |
| T10, TLS | S5, S6 (HTTPS) |
| T11, HTTP/2 | the benchmark's phase 2 |

The fork has no CI runs (`pierre-l/sozu`'s workflows target the upstream
`sozu-general` runners), so every check named below is run locally before a
milestone is pushed.

- **T0, this document.** Agree on the phases, kinds, outcomes and attribution
  rules before any code. The kind set sizes `Cells`, so it is settled here.
- **T1, clock source: a hand-rolled TSC reader.** It lands inside the module
  T2 creates, as its first commit, with its own tests.
  - **Scope.** The TSC path is compiled only for
    `cfg(all(target_os = "linux", target_arch = "x86_64"))`. Every other
    target, aarch64 included, uses `Instant`: on arm64 the vDSO already reads
    the same counter, its tick can be coarse, and some chips trap the read.
  - **Gate, at worker start, when the switch is on.** CPUID reports an
    invariant TSC (`constant_tsc` and `nonstop_tsc`), and
    `/sys/devices/system/clocksource/clocksource0/current_clocksource` reads
    `tsc`. Otherwise the kernel judged the TSC unreliable, and the reader uses
    `Instant`.
  - **The read.** `core::arch::x86_64::_rdtsc` is `unsafe` on Rust 1.95, so the
    reader is one `unsafe` block with an invariant comment (the gate proved the
    instruction exists and the counter is invariant) and a test, as the
    repository requires for `unsafe` in hot paths. No fence around it: a few
    tens of cycles of reordering are noise at microsecond intervals.
  - **Calibration.** Bracketed pairs (TSC, `CLOCK_MONOTONIC`, TSC), keeping the
    narrowest bracket, taken twice about 10 ms apart. Bracketing also covers
    the benchmark, whose worker starts on the OS CPUs and is pinned
    afterwards. The result is a multiply-shift factor, applied once per
    reading (§3), so ticks are nanoseconds and differences telescope.
  - **Checks at each dump.** Read `current_clocksource` again (the kernel's
    watchdog can demote the TSC mid-run), and take a fresh pair. The dump is
    flagged if the clock source changed or the measured ratio differs from the
    calibrated one by more than 1e-4 (100 ns over 1 ms).
  - **Measured on the benchmark host,** with a rule. The cost per read of
    `Instant::now` and of the TSC reader. On a Zen 3 desktop (a 5800X3D, the
    EPYC's family) a review measured 28.2 ns against 11.1 ns. If the TSC
    saves less than 5 ns per read on the benchmark host, the TSC path is
    dropped and `Instant` is used everywhere.
  - **Tests use `Instant`.** The e2e lower-bound assertions (T5) then don't
    depend on calibration error.
  - **Why not a crate.** None meets the requirements above:

    | Crate | Uses the TSC when | Falls back to | Problem |
    |---|---|---|---|
    | `quanta` | CPUID reports an invariant TSC; no clock-source check | `CLOCK_MONOTONIC` | needs our own clock-source gate, after which it saves about 40 lines and adds `raw-cpuid` |
    | `minstant` | the available clock sources include `tsc`; no CPUID | `SystemTime::now()` | wall-clock fallback; calibrates for at least 20 ms before `main` in every process |
    | `fastant` | CPUID reports invariant **or** the clock source is `tsc` | `SystemTime::now()` | the same, and keeps the TSC after the kernel demoted it |

    The pre-`main` calibration of `minstant` and `fastant` would run in every
    `sozu` process (master, CLI, upgrade), whatever the switch says.
  - **Kernel receive timestamps (T7)** stay in the realtime domain: the delay
    is computed against a realtime read at the `epoll_wait` return, in
    nanoseconds, then subtracted from that return's `Tick`, which is also in
    nanoseconds.
- **T2, core module** (`lib/src/latency/`, feature `latency-trace` in `lib`
  and `bin`, off by default): `Tick`, `Pass`, `Trace`, `PhaseSet`, `Kind`,
  `Completed`, outcomes and flags, and the recorder (histograms, aggregates,
  bands with the quantized HAProxy sums, exemplars). No hooks yet. `Trace`
  (the cursor and its cells) depends on neither the recorder nor the TSC
  reader: it takes ticks from any clock and hands a `Completed` to whoever
  asks. The trace doesn't feed the access log (§8), and this keeps that
  reversible: feeding it later would be the cursor alone with an `Instant`
  clock, an addition rather than a redesign. The feature
  tables in `CLAUDE.md` and `doc/getting_started.md` gain the feature, with
  the `--all-features` warning. Tests:
  - property test: random sequences of transitions with arbitrary ticks,
    *decreasing ones included*, always add up to the total, never produce a
    negative cell, and count every clamp;
  - property test: converted ticks are monotone, and their differences add up
    exactly;
  - an earlier-phase `advance_to` is a no-op; `interim_response` is the only
    backward edge, and any other trips the `debug_assert!`;
  - the zero-size and alignment checks in a build without the feature;
  - band means add up to the band's mean total;
  - the HAProxy timers add up to the quantized total.
- **T3, worker-loop accounting** in `Server::run` (`lib/src/server.rs`). The
  `Idle` interval is bounded by the clock read
  `Server::reset_loop_time_and_get_timeout` already makes before `epoll_wait`
  and the existing `after_epoll` read after it. It is cheap, and it shows right
  away where the CPU per request goes.
- **T4, switch, dump and reset.** No new command, protobuf message or
  configuration key:
  - `SOZU_LATENCY_TRACE_DIR` is read once, in `begin_worker_process`
    (`bin/src/worker.rs`), and the directory is passed into `Server`. `lib`
    never reads the environment. That is what makes e2e tests work: their
    workers are threads of the test process (`Worker::start_new_worker`,
    `e2e/src/sozu/worker.rs`), and `set_var` is `unsafe` in edition 2024 and
    process-wide, so each test passes its own temporary directory instead;
  - workers inherit the variable: `fork_main_into_worker` and
    `fork_main_into_new_main` (`bin/src/upgrade.rs`) exec without clearing the
    environment. A hot upgrade keeps the old master's environment, so
    changing the switch takes a master restart;
  - a worker built with the feature handles `sozu metrics clear`
    (`MetricsConfiguration::Clear`, which `LocalDrain::configure` already
    handles in `lib/src/metrics/local_drain.rs`) by writing its recorder to a
    file, then resetting it;
  - a worker also writes the file when it shuts down;
  - the file is `latency-<pid>-<worker id>-<sequence>.json`, with a sequence
    number per worker that each dump increments, written under a temporary
    name and renamed. One proxy start serves several benchmark steps, so dumps
    must never overwrite each other;
  - the file is JSON with the histograms in hdrhistogram's V2 format, one file
    per worker and dump; a Python reader in the benchmark merges workers (S1
    runs one);
  - writing a few MB blocks the worker once per call, between benchmark steps.

  Doing this before the hooks gives T5's tests a way to read the recorder. It
  keeps `sozu-command-lib`'s public API and the master unchanged.
  `hdrhistogram` is a dependency of `lib/` only, which is where the dump
  happens.
- **T5, HTTP/1.1 request hooks**, enough for S1–S3:
  - request start: `ConnectionH1::readable` (`lib/src/protocol/mux/h1.rs`),
    and the keep-alive recycle branch of `ConnectionH1::writable` for
    pipelined requests;
  - routed: `Router::plan_connect`, `Router::plan_connect_resume`,
    `Mux::consult_ip_gate`;
  - connected: `Router::decide_after_gate` (reuse) and the
    `BackendStatus::Connecting` arm of `Mux::ready_inner` (fresh dial);
  - request sent, first final-response byte, response headers parsed,
    response forwarded: `ConnectionH1::writable` and
    `ConnectionH1::readable`, with `interim_response` in the 1xx arms;
  - retries: `note_retry` where `ReplayOnFreshBackend` and the connect retry
    relink the stream;
  - finish: `Stream::generate_access_log`;
  - pass state: the outer wrappers `Mux::ready`, `Mux::timeout` and
    `Mux::close`.

  End-to-end tests: `sozu-e2e` gets an opt-in `latency-trace` feature that
  forwards to `sozu-lib`, so a plain `cargo test --workspace` keeps compiling
  the zero-size path. Run locally: `cargo test -p sozu-e2e --features
  latency-trace`, plus clippy with the feature on. The tests use the
  `Instant` clock, read the T4 dump, and assert lower bounds and the exact
  sum, not approximate values:
  - a backend that sleeps 50 ms puts at least 50 ms in `Upstream/Backend`;
  - a request sent in two segments 30 ms apart puts at least 30 ms in
    `Receive/Client`;
  - a client that reads a large response slowly puts the wait in
    `Forward/Client`, and a backend that sends its body slowly puts it in
    `Forward/Backend`;
  - a `100-continue` exchange is flagged `interim`, and the final response's
    think time is in `Upstream`;
  - a replayed request is flagged `retried`;
  - every outcome of §2.5 is produced once;
  - one trace record per access-log line, and Σ cells equals the total for
    every exemplar.
- **T6, the queueing gate.** It decides whether kernel timestamps (T7) come
  before the benchmark integration (T8). It blocks nothing before it. It runs
  at fixed rates below the knee (5k, 10k and 20k req/s), with 3 repetitions,
  because near the knee latency is not monotonic (Sōzu's p50 is 1.11 ms at 25k
  and 0.82 ms at 28k in the S1 findings) and any added CPU moves the knee. It
  compares means, never percentiles.

  The quantity that matters is what T7 would add: the time from data being
  queued to the `epoll_wait` return that reports it. The time from that return
  to Sōzu's read is already in the trace (`Busy`, then `Work`). The share is

  ```text
  mean(unseen per request) / (mean(client latency through Sōzu) − mean(baseline client latency))
  ```

  - **Step 1, free.** Compute the share from T5's `unseen_bound`, which is an
    upper bound. If it is below 20 % at every rate, T7 moves after T8, and
    step 2 is not needed.
  - **Step 2, a bpftrace probe**, only if step 1's bound is 20 % or more. It
    measures the interval itself:
    - **Data queued:** `tracepoint:sock:sk_data_ready` (inside
      `sock_def_readable`, stable since kernel 6.3), or `fentry` on
      `sock_def_readable`. Keep the first unread arrival per socket. Never
      filter this probe by pid: on loopback the receive path runs inside the
      sender's `sendmsg`, so it fires in oha's or the backend's context.
    - **The worker's wait:** `fentry` and `fexit` on `do_epoll_wait`, filtered
      by Sōzu's tgid. The entry gives the `epoll_wait` call's start, which the
      `Busy`/`Asleep` split needs (arrived before the call: `Busy`; during it:
      `Asleep`). Not `syscalls:sys_exit_epoll_wait`: a syscall tracepoint
      slows every syscall on the host, and a musl build (the Alpine image)
      calls `epoll_pwait`.
    - **Sōzu's read:** `tcp_recvmsg` entry, filtered by Sōzu's tgid; it deletes
      the socket's pending arrival.
    - **Filters, direction-aware.** On loopback both ends of every connection
      are local. Sōzu's frontend sockets match on their local port
      (`skc_num`, host order) equal to the listener's port; its backend
      sockets match on their remote port (`skc_dport`, network order) equal
      to the backend's port. Both ports change per proxy start (`run.py`
      allocates them), so they are script parameters. Listening sockets and
      non-TCP sockets are excluded: `sock_def_readable` also serves the
      listener (once per new connection), unix and UDP sockets.
    - **Perturbation, with a criterion.** Each rate runs with and without the
      probe. The run is valid if the client's p50 and p99 stay within the
      benchmark's repetition spread (10 %) and Sōzu's CPU per request within
      3 %.
    - **Decision.** If the measured share is 20 % or more at any rate, T7 comes
      before T8. Otherwise T7 moves after T8.
  - **Load shape.** The share depends on how bursty the load is, which the S1
    findings' method review questions (oha's 1 ms bursts). T6 runs after that
    review is settled, or on both load shapes.
  - **Not the same interval as T7.** T7's kernel timestamp is taken earlier in
    the receive path and reports the last coalesced segment. The two agree
    for single-segment messages, within a few microseconds; step 2's result is
    an independent check of T7's numbers, not an identical one.
  - **A bonus.** The probe needs no change to run against HAProxy and nginx,
    which gives a microsecond-level comparison of socket-buffer time across
    proxies that §2.7 cannot.
- **T7, kernel receive timestamps on plain sockets.** Before or after T8,
  depending on T6.
  - `SO_TIMESTAMPING` with `SOF_TIMESTAMPING_RX_SOFTWARE |
    SOF_TIMESTAMPING_SOFTWARE`: the receive flag alone produces no control
    message (`SO_TIMESTAMPNS` also works).
  - Set on the listener, which accepted sockets inherit, and on each backend
    socket.
  - Read through `recvmsg`: `plain_socket_read` (`lib/src/socket.rs`) is
    generic over `R: Read`, so it needs a `recvmsg` adapter that captures the
    control message. Linux only.
  - The timestamps are `CLOCK_REALTIME`. The delay is computed against a
    realtime read taken at the `epoll_wait` return (one extra vDSO read per
    turn). It is clamped to be non-negative and no larger than the interval
    since the previous return, to survive a clock step. Clamps are counted.
  - The kernel reports the timestamp of the last segment coalesced into the
    data read, not the first. A review test on kernel 7.0 loopback read 100
    bytes of the first of two segments and got the second segment's
    timestamp, 50 ms later. Consequences:
    - for a request spread over several segments, the origin is an upper
      bound on the first byte's arrival; S1's requests are one segment each;
    - for S3's large responses, read over several segments, the `Busy` share
      measured on backend reads is a lower bound.
  - Comparing each timestamp with the `epoll_wait` call's entry splits the
    wait into `Busy` (it arrived while the worker was running) and `Asleep`
    (it arrived while the worker slept).
  - Not yet verified: the cost of enabling receive timestamping, which turns
    it on for the host's whole network stack, and whether data queued before
    the `setsockopt` is stamped (the listener route avoids the question for
    frontends).
- **T8, benchmark integration** (branch `bench/http-latency`), for S1–S3:
  - **Traced runs are diagnostic runs.** Like HAProxy's timer logging (§2.7),
    a Sōzu build with the feature and the switch on runs in separate steps,
    never in the steps that produce the published latency curves. Those come
    from a build without the feature;
  - in those diagnostic steps, `run.py` sets `SOZU_LATENCY_TRACE_DIR` and
    calls `sozu metrics clear` after the warm-up (discarding that dump) and
    again at the end of each step (keeping it);
  - `analyze.py` draws the band breakdown as stacked bars per rate, with
    every cell, `Connect` included, and kinds not collapsed (`Asleep` is its
    own segment, apart from `Work` and `Busy`), plus the quantized HAProxy
    view. If T6 puts T7 after T8, the first charts have no `Asleep` segment,
    and the charts are redrawn once T7 lands;
  - validity check, on means because percentiles don't subtract:
    `mean(client latency through Sōzu) − mean(baseline client latency)`
    against `mean(total − Upstream/Backend)`. The residual is what the trace
    can't see (the client–proxy network and kernel path, the remaining unseen
    windows) and is reported, not hidden;
  - overhead: S1 with the feature built in but switched off, switched on, and
    not built in, at three rates, comparing the client's latency and Sōzu's
    CPU per request, next to the `Recorder` activity's in-band figure;
  - precision: one diagnostic step with 2 significant digits instead of 3, to
    see whether the histograms' cache footprint shows up in the overhead.
- **T9, the connection trace**, before S4: a `Trace<ConnPhase>` for accept
  (including the accept-queue wait `accept_queue.wait_time` already
  measures), the TCP handshake as far as the kernel lets user space see it, and
  the first request's start. It provides HAProxy's `Th` for plain
  connections. A first request byte can arrive before `accept()` returns: with
  T7, the interval from its kernel timestamp to the accept belongs to the
  connection trace, and the request's origin is clamped to the accept.
- **T10, TLS**, before S5 and S6: kernel timestamps on the TLS read path
  (`rustls_socket_read`, `lib/src/socket.rs`), the handshake in the connection
  trace next to `TlsHandshake::record_handshake_duration_ms`
  (`lib/src/protocol/rustls.rs`), and `Forward` ending when the last record is
  flushed to the socket.
- **T11, HTTP/2**, with the benchmark's phase 2: stream hooks (each stream has
  its own trace; `Work` means "inside the session's pass", not CPU used by
  that stream alone) and the H2 preface in the connection trace. Then possibly
  the TCP pipe.

## 7. Overhead

These are estimates; T8 replaces them with measurements.

- About 12 clock reads per request: about 0.15 µs with the TSC reader
  (11.1 ns per read plus the conversion), against about 0.34 µs with
  `Instant::now` (28.2 ns), from the review's measurements on a Zen 3 desktop.
- About 8 reads per loop turn for the worker-loop accounting.
- About 35 histogram records per request (28 cells and 7 aggregates), plus the
  band update (with the quantized HAProxy sums) and the exemplar sampling.

That makes roughly 0.5–0.8 µs per request at low rates, about 2 % of Sōzu's
34–38 µs per request in S1. Two things are left out:

- T7's costs: `recvmsg` and a control-message parse instead of `recv`, and one
  realtime read per turn;
- cache misses. The estimate assumes the histograms stay hot, and 4.5 MB of
  them may not, which is one reason T8 measures instead of trusting this.

Loop-turn costs are shared by more requests per turn as the rate rises. The
`Recorder` activity (§2.6) measures the bookkeeping in band. If the cost is too
high, boundaries that coincide with a pass boundary can reuse the pass's tick.
A build with the feature but no `SOZU_LATENCY_TRACE_DIR` costs one branch per
hook.

## 8. Decisions

- **Opt-in twice**: the `latency-trace` Cargo feature, off by default, and
  `SOZU_LATENCY_TRACE_DIR` at run time, read once per worker (the
  introduction, T4).
- **Traced runs are diagnostic.** The benchmark never publishes them as the
  proxy's latency curve (T8).
- **Fork-only for now.** Upstreaming (CODEOWNERS review, the CLA, the
  changelog) is decided at the end.
- **The clock is a hand-rolled TSC reader** on Linux x86_64, behind a CPUID
  and clock-source gate, with `Instant` everywhere else, in tests, and if the
  TSC saves less than 5 ns per read (T1).
- **Aligned with HAProxy's timers**, quantized as HAProxy's clock is and
  compared on means (§2.7).
- **The queueing gate** decides whether kernel timestamps come before the
  benchmark: first the free `unseen_bound`, then a bpftrace probe only if that
  bound is large (T6). It blocks nothing before it.
- **S1–S3 first, then each piece before the scenario that needs it** (§6).
- **Histograms keep 3 significant digits, with `u32` counts** (§4).
- **Export is a per-worker file** written on `sozu metrics clear` and at
  shutdown (T4), merged by the benchmark's Python. There is no new command,
  protobuf message or master-side merge.
- **The trace doesn't feed the access log.** The access log's
  `request_time`, `service_time` and `response_time` keep coming from
  `SessionMetrics`. The decision is easy to revisit: T2 keeps the cursor
  separate from the recorder and the clock, so feeding the log later would be
  an addition.
- **`Asleep` has its own line in the breakdown**, apart from `sozu_own`
  (`Work + Busy`), in every view (§4, T8). `sozu_own` is what changes to
  Sōzu's code can reduce; `os_wakeup` is what host tuning, or a busy-polling
  mode, can reduce. It appears once kernel timestamps exist (T7).

## 9. Open questions

None at the moment.

## 10. Revision history

- **2026-11-26, first draft.**
- **2026-11-26, revised after an independent review.**
  - Retroactive ticks are clamped and counted (§2.1).
  - Hooks mean "at least this phase", with `note_retry` and one sanctioned
    backward edge for 1xx responses (§2.2).
  - Traces finish in `Stream::generate_access_log`, so every termination path
    is covered, and pass state is stamped by the outer wrappers (§2.2, §2.4).
  - `Peer` is split into `Client` and `Backend`; `Busy`, `Asleep` and
    `HeadOfLine` are added (§2.3).
  - Outcomes, flags and the unseen window are defined (§2.5).
  - The worker loop has its own `LoopAccounting` type (§2.6).
  - Added: the `Pass` token, the recycled-slot checks, `const ZERO` instead of
    `Default`, and the alignment check (§3).
  - Added: aggregate histograms, dominant-cell counts and per-band exemplars
    (§4).
  - Corrected: the "connected" and routing hook sites, the kernel-timestamp
    flags, the last-segment caveat, the validity check, the overhead estimate,
    the Melin comparison and the §1 counts.
  - The milestones are reordered (dump before hooks, kernel timestamps before
    the benchmark), and the export goes through a file instead of new
    protobuf messages.
- **2026-11-26, open questions decided.**
  - Opt-in twice: the Cargo feature and a run-time environment variable.
  - A view aligned with HAProxy's timers.
  - The TSC as the clock source, with its own milestone.
  - A bpftrace queueing check as a gate.
  - Milestones renumbered M0–M11 and mapped to the benchmark's scenarios.
  - Fork-only status, and the memory note on worker counts.
- **2026-11-26, revised after a second independent review.**
  - Milestones renamed `T0`–`T11`, to avoid colliding with `PLAN.md`'s, and
    reordered: the clock (T1) first, the queueing gate (T6) after the H1
    hooks, blocking nothing before it.
  - The HAProxy mapping is corrected (`Tw = Route`, `Td = Forward`: HAProxy's
    timers are contiguous, not a remainder), quantized to HAProxy's per-turn
    clock and compared on means; its microsecond dates and nanosecond
    profiling counters are noted (§2.7).
  - The gate measures what T7 would add, on means, at fixed rates below the
    knee, with a perturbation criterion; the free `unseen_bound` goes first;
    the probe's points and direction-aware filters are corrected (T6).
  - The clock is a hand-rolled TSC reader, after a comparison of `quanta`,
    `minstant` and `fastant` (T1). Ticks are converted to nanoseconds once per
    reading, so the exact sum survives the conversion (§3).
  - The switch is read once per worker and passed into `Server`, which makes
    e2e tests work; dump files are named per pid, worker and sequence, and
    written then renamed (T4).
  - Traced benchmark runs are diagnostic runs (the introduction, T8).
  - Histograms use `u32` counts (§4); the overhead estimate uses measured
    clock costs and states what it leaves out (§7).
  - Smaller corrections: the release-build wording, the feature tables'
    location, the fork's lack of CI, the S3 and pre-accept caveats.
- **2026-11-26, the last two open questions decided.**
  - The trace doesn't feed the access log; T2 keeps the cursor separate
    from the recorder and the clock so that can change later (§8, T2).
  - `Asleep` is shown on its own in every view of the breakdown (§4, §8, T8).
