# Latency trace: a per-stage breakdown of request latency

**Status:** proposal, not implemented. Written 2026-11-26.

This document is the design for a `latency-trace` build feature. The feature
breaks each request's time inside a Sōzu worker into stages that add up exactly
to the request's total, and reports percentiles for each stage. It exists to
answer one question: **which stage does Sōzu's latency come from, at the
median and in the tail?**

The latency benchmark (branch `bench/http-latency`, scenario S1: HTTP/1.1
keep-alive, 64 connections, 1 KiB bodies) measures Sōzu from the outside. It
shows a p50 of 0.205 ms at 5k req/s against 0.066 ms for the direct-to-backend
baseline, and a knee near 30k req/s that matches Sōzu's 34–38 µs of CPU per
request. That measurement can't say where inside Sōzu the added time goes.
This feature is meant to.

## 1. What exists today, and why it can't answer this

- **`SessionMetrics` (`lib/src/lib.rs`)** stamps `Instant::now()` at about 40
  call sites across the mux (`mark_request_start`, `backend_start`,
  `backend_connected`, `backend_headers_received`, `backend_stop`,
  `service_start`, `service_stop`). Its intervals overlap:
  `SessionMetrics::backend_response_time` runs from `backend_connected` to
  `backend_stop`, so it covers sending the request, the backend's think time
  and reading the response. The intervals also leave gaps, and nothing checks
  that they cover the request.
- **The `time!` macro (`lib/src/metrics/mod.rs`)** records milliseconds. S1
  totals are 0.2–2 ms, so millisecond resolution can't split them.
- **`epoll_time` and `event_loop_time`** (recorded in `Server::run`,
  `lib/src/server.rs`) describe the loop, not a request, also in milliseconds.
- **Cross-worker percentiles.** The `Percentiles` message in
  `command/src/command.proto` carries values that are already quantiles, and
  quantiles from several workers can't be merged into a correct quantile.

## 2. The model

### 2.1 One cursor per request

A worker is single-threaded, so a request's life inside it is one timeline.
The design gives the request exactly one current stage at every instant. Each
request carries a `Trace` cursor `(phase, kind, since)`. A transition closes
the current cell at `now` and opens the next cell at the same `now`. The cells
therefore cover the request's lifetime with no gap and no overlap, and

```text
Σ cells == end − origin
```

holds by construction, not by convention.

A cell is a (phase, kind) pair. The phase says *where* in the request the time
is spent; the kind says *why* time passes.

### 2.2 Phases

Declaration order is the request's order. The phase only moves forward.

| # | Phase | Ends when |
|---|---|---|
| 1 | `Receive` | the request headers are parsed (H1: kawa reaches the body or the end; H2: HEADERS and CONTINUATION decoded) |
| 2 | `Route` | a backend is chosen: routing, Basic auth, the IP gate, header edits (`Router::plan_connect`, `lib/src/protocol/mux/router.rs`) |
| 3 | `Connect` | the backend connection is usable (zero on a reused keep-alive connection) |
| 4 | `Send` | the request is fully written to the backend socket |
| 5 | `Upstream` | the first response byte is read from the backend |
| 6 | `ResponseHead` | the response headers are parsed |
| 7 | `Forward` | the last response byte is accepted by the client socket |

The request's origin is the arrival of its first byte. In the first version
that is the `epoll_wait` return that reported it; with kernel timestamps
(§6, M6) it is the kernel's receive timestamp.

The trace ends when the last response byte is written, before
`Stream::generate_access_log` (`lib/src/protocol/mux/stream.rs`). The access
log is CPU cost, and it delays other sessions, but the client doesn't wait for
it. The worker-loop split (§2.5) accounts for it.

### 2.3 Kinds

| Kind | Meaning |
|---|---|
| `Work` | inside this session's `ready` pass |
| `Queued` | the data is ready but the worker is busy elsewhere: from the `epoll_wait` return (or the kernel receive timestamp) to the moment this session is dispatched |
| `Peer` | waiting on the network: the backend's think time, a connect, client backpressure |

A pass applies the kinds lazily, and only to the streams it touches. When a
pass first touches a stream, the stream's open `Peer` interval is closed at the
`epoll_wait` return, a `Queued` interval runs to the session's dispatch, and
`Work` starts. When the pass ends, every stream it touched goes back to `Peer`.
A stream the pass did not touch keeps waiting, which is correct.

**Known bias before kernel timestamps.** Without them, the time a response
sits in the backend socket buffer while the loop is busy is counted as `Peer`
(the backend's fault) instead of `Queued` (Sōzu's). That error is largest at
high load, which is the regime the benchmark cares about. §6 (M6) removes it.

### 2.4 Where real concurrency exists

The partition is per request. Concurrency that really exists is handled by
these rules, not hidden:

| Situation | Rule |
|---|---|
| The response starts while the request body is still uploading | The phase follows the furthest milestone reached (it jumps to `Upstream` or later). The trace sets an `overlapped_body` flag. |
| H2 streams sharing one pass and one `writev` | Each stream has its own complete trace. `Work` means "inside the session's pass", not CPU time used by that stream alone. Overlap across streams is real concurrency, not a measurement artifact. |
| Connect retries, `ReplayOnFreshBackend` | The time stays in the phase already reached, and a `retries` counter is incremented. The phase never moves back. |
| Accept, TLS handshake, H2 preface | These belong to the connection, not to a request. They go in a separate `Trace<ConnPhase>`. |
| A pipelined H1 request waiting behind the previous one | That wait is `Receive/Queued`. |
| An answer Sōzu generates itself (400, 404, 503) | Recorded under its outcome, outside the proxied-request histograms. |

### 2.5 The worker-loop split

A second `Trace<LoopActivity>` covers the worker thread's wall time:

| Activity | Covers |
|---|---|
| `Idle` | blocked in `epoll_wait` |
| `Dispatch` | sessions' `ready` passes |
| `Accept` | the accept queue (`create_sessions`) |
| `Timers` | the timer wheel |
| `AccessLog` | rendering and writing access-log records |
| `Metrics` | gauges and the metrics flush |
| `Command` | the command channel |
| `Housekeeping` | zombie check, health checkers, UDP health poll |

It is useful for two reasons:

- It explains `Queued`: what the loop was doing while a ready request waited.
- `1 − Idle` share, divided by the request count, is the CPU per request, and
  the split shows where those 34–38 µs go.

`AccessLog` runs inside `Dispatch`. Nested activities use an RAII guard whose
`Drop` restores the outer activity, so a nested push can't be left unmatched.

## 3. What the type system enforces

- **No stray durations.** `Tick` is a newtype that only the loop clock can
  create, and it has no public `Sub`. Durations can't be computed outside the
  module.
- **No second open stage.** `Trace<P: PhaseSet>` holds a single cursor field.
  Its cells are private and change only through `advance(now, phase)` and
  `set_kind(now, kind)`. A second open stage can't be written.
- **Nothing after completion.** `finish(self) -> Completed<P>` consumes the
  trace. The recorder accepts only `Completed<P>`, so an unfinished trace can't
  be recorded, and a `Trace<HttpPhase>` can't be fed to the loop's recorder.
- **Phase order.** The order comes from `#[derive(Ord)]` on the phase enum. A
  backward `advance` is a `debug_assert!` failure in test and debug builds; in
  release it is ignored and counted.
- **Invariants.** A private `check_invariants()` (Σ cells == `end − origin`,
  exactly one open cell, `since` not before `origin`) runs as the post-condition
  of every public entry point, as `doc/testing.md` requires for state machines.
- **Zero cost when off.** Without the feature, `Tick` and `Trace` are
  zero-sized types and the clock is never read. A compile-time check keeps it
  that way:

  ```rust
  #[cfg(not(feature = "latency-trace"))]
  const _: () = assert!(size_of::<Trace<HttpPhase>>() == 0);
  ```

What it can't enforce: the transition graph at compile time. A stream's state
lives in the `Vec<Stream>` of the mux `Context` across event-loop passes, so
the current phase is a runtime value and typestate doesn't apply. Monotonic
order is the runtime check that replaces it.

One implementation note: cells sized `[u64; P::COUNT]` would need the unstable
`generic_const_exprs`. An associated `type Cells: Default + AsMut<[u64]>` on
`PhaseSet` avoids it.

## 4. Percentiles and the report

Percentiles of the stages don't add up: the p99 of the total is not the sum of
the stages' p99s. The recorder keeps three things per worker so the report can
still say what the tail is made of.

1. **One HDR histogram per cell, plus one for the total**, in nanoseconds,
   from 1 ns to 60 s, 3 significant digits. Every request records every cell,
   zeros included, so all histograms share one count. Reported: p50, p90, p99,
   p99.9, p99.99 and max. `hdrhistogram` is already a dependency of `lib/`
   (`histogram_to_percentiles`, `lib/src/metrics/local_drain.rs`).
2. **An additive breakdown per total-latency band.** Buckets of the *total*
   latency each keep `count`, `Σ total` and `Σ cell[i]`. At report time the
   buckets are grouped into bands of the total: ≤ p50, p50–p90, p90–p99,
   p99–p99.9 and > p99.9. Because the cells add up exactly, the per-cell means
   in each band add up to that band's mean total. This answers "what is the
   p99 made of". Band edges fall on bucket edges, and the report prints the
   edges it actually used.
3. **Exemplars**: the 64 slowest full traces, each with the request id the
   access log already prints (`Context::next_request_id`,
   `lib/src/protocol/mux/mod.rs`), so a slow trace can be matched to its log
   line.

An optional fourth: a sampled raw dump (1 in N full traces, in a ring
preallocated at startup) for offline analysis.

**Merging workers.** Workers send their histograms serialized with
hdrhistogram's V2 format, and the master merges them, so percentiles across
workers are correct. Band accumulators and exemplars merge by element-wise sum
and by keeping the top 64.

Sketch of the text report:

```text
latency-trace  worker=all  requests=1 800 000  window=60.0 s

cell                    p50      p90      p99    p99.9      max
receive/work            …
receive/queued          …
upstream/peer           …
forward/work            …
total                   …

band (total)       n      mean   receive  route  send  upstream  resp  forward
≤ p50          900 000     …     ·%       ·%     ·%    ·%        ·%    ·%
p99–p99.9       16 200     …
```

## 5. Comparison with Melin's `latency-trace`

Melin (a separate project) has a `latency-trace` feature in its
`transport-core` crate. It is the starting point for this design.

| Melin | Gap | This design |
|---|---|---|
| Independent start→end pairs per stage, named after their two ends (e.g. "journal-wait" and "SPSC wakeup") | Stages can overlap or leave gaps; nothing checks that they add up | One cursor per request; the cells add up to the total by construction |
| One histogram per stage | Can't tell which stage makes the tail | Additive breakdown per total-latency band, plus exemplars |
| `recv_ts` taken in user space, after `recv` | Time spent in the socket buffer while the loop is busy is invisible, and that is the main cost under load | Kernel receive timestamps (M6) |
| No reset | Warm-up is mixed into the results | `sozu latency reset`, called after the benchmark's warm-up |
| 1 ns–100 ms range; larger values saturate | Upstream times can be seconds | 1 ns–60 s |
| `SyncHistogram`, with an idle-path flush so quiet threads hand over their samples | Complexity a single-threaded worker doesn't need | A plain `Histogram` per worker; the master merges serialized histograms |
| Zero-sized types when the feature is off | — | Kept, plus the compile-time `size_of == 0` check |

## 6. Milestones

Each milestone is one pull request.

- **M0, this document.** Agree on the phases, kinds and attribution rules
  before any code.
- **M1, core module** (`lib/src/latency/`, feature `latency-trace` in `lib`
  and `bin`, off by default): `Tick`, `Trace`, `PhaseSet`, `Kind`, `Completed`,
  the recorder (histograms, bands, exemplars). No hooks yet. Tests:
  - property test: random transition sequences with non-decreasing ticks
    always add up to the total and never produce a negative cell;
  - a backward `advance` trips the `debug_assert!`;
  - the zero-size check in a build without the feature;
  - band shares add up to 100 % within each band.
- **M2, worker-loop split** in `Server::run` (`lib/src/server.rs`), stamped at
  the existing `after_epoll` read. It is cheap and shows right away where the
  CPU per request goes.
- **M3, HTTP/1.1 request hooks**, enough for S1. Most sit next to the existing
  `SessionMetrics` stamps:
  - `ConnectionH1::readable` (`lib/src/protocol/mux/h1.rs`): request start,
    request headers parsed, first response byte, response headers parsed;
  - `Router::plan_connect` (`lib/src/protocol/mux/router.rs`): routed;
  - `Mux::dial_backend` and `Mux::attach_dialed`
    (`lib/src/protocol/mux/mod.rs`): connect start and connected;
  - `ConnectionH1::writable` (`lib/src/protocol/mux/h1.rs`): request fully
    sent, response fully forwarded;
  - pass entry and exit in `Mux::ready_inner` (`lib/src/protocol/mux/mod.rs`),
    applied lazily to the streams the pass touches.

  The `epoll_wait` return reaches the mux through a thread-local tick set by
  `Server::run`, so the `ProxySession::ready` signature doesn't change.
  End-to-end tests (`e2e/`, built with the feature) check attribution, not
  only plumbing:
  - a backend that sleeps 50 ms puts about 50 ms in `Upstream/Peer`;
  - a request sent in two segments 30 ms apart puts about 30 ms in
    `Receive/Peer`;
  - a client that reads a large response slowly puts the time in
    `Forward/Peer`;
  - for every request, Σ cells equals the total.
- **M4, control and export.**
  - New request and response messages in `command/src/command.proto` and a
    `sozu latency reset` / `sozu latency dump [--json]` command.
  - Workers send serialized histograms; the master merges them, next to
    `AggregatedMetrics::merge_metrics` (`command/src/proto/mod.rs`).
  - The report is also printed when a worker shuts down.
  - A worker built without the feature answers "not compiled in".
- **M5, benchmark integration** (branch `bench/http-latency`):
  - `run.py` resets the trace after the warm-up and dumps it at the end of
    each step;
  - `analyze.py` draws the band breakdown as stacked bars per rate;
  - validity checks: the cells add up to the total; Sōzu's total is
    consistent with the client's p50 minus the baseline's p50;
  - overhead: S1 with the feature on and off at three rates, comparing the
    client's latency and Sōzu's CPU per request.
- **M6, kernel receive timestamps.** `SO_TIMESTAMPING` with
  `SOF_TIMESTAMPING_RX_SOFTWARE` on frontend and backend sockets (one
  `setsockopt` per connection), read through `recvmsg` in `plain_socket_read`
  (`lib/src/socket.rs`), then on the TLS read path (`rustls_socket_read`). This
  splits `Queued` from `Peer` on both sockets. Caveats:
  - software timestamps are `CLOCK_REALTIME`, so the delay is computed against
    a realtime read taken at the `epoll_wait` return, not against `Instant`;
  - on TCP the kernel reports the timestamp of the last segment read, which is
    exact for single-segment requests such as S1's;
  - enabling timestamps on any socket turns on receive timestamping for the
    whole host's network stack (a small cost, bench builds only).
- **M7, the rest.** H2 stream hooks, the connection trace (accept, TLS
  handshake next to `TlsHandshake::record_handshake_duration_ms`
  in `lib/src/protocol/rustls.rs`, H2 preface), then possibly the TCP pipe.

## 7. Overhead

An estimate, to be replaced by M5's measurement: about 12 clock reads per
request (about 20 ns each through the vDSO) and about 22 histogram records
(one per cell plus the total). That is roughly 0.3–0.5 µs per request, about
1 % of Sōzu's 34–38 µs of CPU per request in S1. If that turns out higher,
boundaries that coincide with a pass boundary can reuse the pass's clock
snapshot (`Context::now`) instead of reading the clock again.

## 8. Open questions

1. **M6 before M5?** Without kernel timestamps, `Queued` is understated at
   exactly the load levels the benchmark sweeps.
2. **Bench-only, or the source of the access log's timings?** Once the trace
   exists, the access log's `service_time`, `response_time` and
   `request_time` could be derived from it so the two can't drift. That would
   make the trace a production feature, with its overhead always paid.
3. **Export channel.** The command channel (proposed, it fits `run.py`) or a
   file written on a signal?
